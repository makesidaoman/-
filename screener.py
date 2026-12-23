"""A股收盘筛选器；仅筛选，不交易。Python 3.10+。"""
import argparse, json, os, re, time, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import pandas as pd
import requests

# Bound each HTTP request, including AKShare calls that omit a timeout.
_original_request = requests.sessions.Session.request
def bounded_request(self, method, url, **kwargs):
    t = kwargs.get('timeout')
    if t is None: kwargs['timeout'] = (6, 12)
    elif isinstance(t, (int, float)): kwargs['timeout'] = (min(6,t),min(12,t))
    elif isinstance(t, tuple): kwargs['timeout'] = (min(6,t[0]) if t[0] is not None else 6, min(12,t[1]) if t[1] is not None else 12)
    return _original_request(self, method, url, **kwargs)
requests.sessions.Session.request = bounded_request

CST = timezone(timedelta(hours=8))
ROOT = Path(__file__).resolve().parent
OUT = ROOT / 'results'
class Unready(Exception): pass

def now(): return datetime.now(CST)
def date_str(): return now().strftime('%Y%m%d')
def risk(name): return bool(re.match(r'^(?:\*?ST|S\*?ST|退市)', str(name).strip().upper()))
def number(x):
    v = Decimal(str(x))
    if not v.is_finite(): raise ValueError('非有限数值')
    return v

def qualify(prices, low, high):
    if len(prices) < 250: raise Unready('日线不足250根')
    p = [number(x) for x in prices[-250:]]
    a,b,c = [sum(p[-n:])/Decimal(n) for n in (60,120,250)]
    return a>b>c and number(low)<=a<=number(high), (a,b,c)

def pct_ok(x): return Decimal('4')<=number(x)<=Decimal('5')

def config():
    p=ROOT/'config.json'
    c=json.loads(p.read_text(encoding='utf-8-sig')) if p.exists() else {}
    if os.getenv('BARK_KEY'): c['BARK_KEY']=os.environ['BARK_KEY']
    return c

class Client:
    def __init__(self,delay=0.8):
        import akshare as ak
        self.ak=ak; self.delay=max(0.5,float(delay)); self.last=0; self.lock=threading.Lock()
    def call(self,names,**kwargs):
        for name in names:
            fn=getattr(self.ak,name,None)
            if callable(fn):
                with self.lock:
                    time.sleep(max(0,self.delay-(time.monotonic()-self.last)))
                    self.last=time.monotonic()
                return fn(**kwargs)
        raise Unready('AKShare接口不存在：'+','.join(names))

def code6(v):
    s=str(v).strip().lower()
    m=re.fullmatch(r'(?:sh|sz|bj)?(\d{6})',s)
    return m.group(1) if m else s.zfill(6) if s.isdigit() else ''
def market(code):
    if code.startswith(('600','601','603','605','688')):return 'sh'
    if code.startswith(('000','001','002','003','300','301')):return 'sz'
    if code.startswith(('43','44','83','87','88','92')):return 'bj'
    return ''
def calendar(api,d):
    x=api.call(['calendar_trade_date_hist_sina','tool_trade_date_hist_sina'])
    dates=set(pd.to_datetime(x['trade_date'],errors='raise').dt.strftime('%Y%m%d'))
    if not dates or d>max(dates):raise Unready('交易日历未覆盖今日')
    api.previous_session=max((x for x in dates if x<d),default='')
    api.sessions=dates
    return d in dates

def universe(api):
    x=api.call(['stock_info_a_code_name']).copy()
    x=x.rename(columns={'代码':'code','名称':'name'})
    x['code']=x.code.map(code6); x=x[x.code.map(market).ne('')]
    if x.code.duplicated().any():raise Unready('股票名录有重复代码')
    if len(x)<3000 or any(not x.code.map(market).eq(m).any() for m in ('sh','sz','bj')):raise Unready('股票名录覆盖异常')
    return x.set_index('code').name.to_dict()

def spot_normalize(x):
    x=x.rename(columns={'symbol':'code','trade':'close','pricechange':'change','changepercent':'pct','volume':'vol','代码':'code','名称':'name','最新价':'close','涨跌幅':'pct','最高':'high','最低':'low','成交量':'vol','涨跌幅(%)':'pct'}).copy()
    x['code']=x.code.map(code6); x=x[x.code.map(market).ne('')]
    print('快照字段：'+','.join(map(str,x.columns)),flush=True)
    if x.code.duplicated().any():raise Unready('快照重复代码')
    for col in ('close','pct','high','low','vol'):
        x[col]=pd.to_numeric(x[col],errors='coerce')
    return x.set_index('code')

def valid_quote(r):
    return all(pd.notna(r[k]) for k in ('close','pct','high','low','vol')) and r.vol>0 and 0<r.low<=r.close<=r.high

def normalized_hist(x,d):
    x=x.rename(columns={'日期':'date','收盘':'close','最高':'high','最低':'low','成交量':'volume','涨跌幅':'pct','涨跌幅(%)':'pct'}).copy()
    if 'volume' not in x and 'amount' in x: x=x.rename(columns={'amount':'volume'})
    if x.columns.duplicated().any():raise Unready('日线字段重复')
    x['date']=pd.to_datetime(x.date,errors='raise').dt.strftime('%Y%m%d')
    if x.date.duplicated().any():raise Unready('日线重复日期')
    for k in ('close','high','low','volume'):x[k]=pd.to_numeric(x[k],errors='coerce')
    x=x[(x.date<=d)&(x.volume>0)].sort_values('date')
    if x.empty:raise Unready('没有有效历史日线')
    if x[['close','low','high']].isna().any().any():raise Unready('日线价格缺失')
    return x

def histories(api,code,d,start,adjust,source):
    kw=dict(start_date=start,end_date=d,adjust=adjust)
    if source=='em':
        return normalized_hist(api.call(['stock_zh_a_hist_em','stock_zh_a_hist'],symbol=code,period='daily',**kw),d)
    if source=='sina':
        return normalized_hist(api.call(['stock_zh_a_hist_sina','stock_zh_a_daily'],symbol=market(code)+code,**kw),d)
    return normalized_hist(api.call(['stock_zh_a_hist_tx'],symbol=market(code)+code,**kw),d)

def same_prices(a,b):
    return all(number(a[k])==number(b[k]) for k in ('close','low','high'))

def parse_tx_quotes(text,d,requested):
    rows=[]
    for m in re.finditer(r'v_([a-z]{2}\d{6})="([^"]*)"',text):
        symbol=m.group(1); f=m.group(2).split('~')
        if symbol not in requested or len(f)<35 or f[2]!=symbol[2:]:continue
        stamp=f[30]
        if not re.fullmatch(r'\d{14}',stamp) or stamp[:8]!=d or stamp[8:12]<'1500':continue
        try:
            r=dict(code=f[2],name=f[1],close=number(f[3]),prev=number(f[4]),vol=number(f[6]),pct=number(f[32]),high=number(f[33]),low=number(f[34]),stamp=stamp)
            if r['prev']<=0 or r['vol']<=0 or not (0<r['low']<=r['close']<=r['high']):continue
            calc=((r['close']/r['prev']-1)*100).quantize(Decimal('.01'),rounding=ROUND_HALF_UP)
            if abs(calc-r['pct'])>Decimal('.01'):continue
            rows.append(r)
        except (ValueError,ArithmeticError):continue
    return rows

def dated_quotes(codes,d):
    symbols=[market(code)+code for code in sorted(codes)]
    chunks=[symbols[i:i+80] for i in range(0,len(symbols),80)]
    result=[];errors=[]
    for i,chunk in enumerate(chunks,1):
        try:
            resp=requests.get('https://qt.gtimg.cn/q='+','.join(chunk),headers={'Referer':'https://finance.qq.com/','User-Agent':'Mozilla/5.0'},timeout=(6,10))
            if resp.status_code==429 or resp.status_code==403:
                errors.append('腾讯详细行情限流或拒绝访问，停止该接口');break
            resp.raise_for_status()
            result.extend(parse_tx_quotes(resp.content.decode('gb18030',errors='replace'),d,set(chunk)))
        except Exception as e:
            errors.append(f'腾讯详细行情第{i}批：{type(e).__name__}: {e}')
            if len(errors)>=3:break
        if i%10==0:print(f'带日期收盘行情：{i}/{len(chunks)}批，{len(result)}只',flush=True)
        time.sleep(.35)
    if not result:raise Unready('腾讯带日期行情未取得；'+'；'.join(errors[:3]))
    x=pd.DataFrame(result)
    if x.code.duplicated().any():raise Unready('腾讯详细行情有重复代码')
    return x.set_index('code'),errors

def checked_history(raw,q,r,d,previous):
    # The quote must already be dated and independently parsed, with verified percentage.
    rr=raw.iloc[-1];qq=q.iloc[-1]
    if rr.date==d and not same_prices(rr,r):raise Unready('今日不复权日线与收盘快照不同')
    if qq.date==d:
        if not same_prices(qq,r):raise Unready('前复权今日价格与收盘快照不同')
        common=raw[raw.date<d].date.tail(249).tolist()
        if common!=q[q.date<d].date.tail(249).tolist():raise Unready('前复权和原始日线交易日期不同')
        if len(common)<249 or common[-1]!=previous:raise Unready('历史有效日线不足或上一交易日缺失')
        return qualify(q.close.tolist(),r.low,r.high), 'dated-kline'
    # Only append when prior session and anchor agree; ex-rights or basis ambiguity means skip.
    rawprev=raw[raw.date<d]
    if rawprev.empty or rr.date not in (d,previous) or qq.date!=previous:raise Unready('历史日线未覆盖上一交易日')
    if rawprev.iloc[-1].date!=previous:raise Unready('原始历史未覆盖上一交易日')
    if not same_prices(rawprev.iloc[-1],qq) or number(qq.close)!=number(r.prev):raise Unready('昨收基准变化，可能除权除息，禁止拼接')
    if len(q)<249 or list(rawprev.date.tail(249))!=list(q.date.tail(249)):raise Unready('有效历史不足或复权日线日期不一致')
    return qualify(q.close.tolist()+[r.close],r.low,r.high), 'close-append'

def verify_candidate(api,code,d,start,r,agreement=False):
    errors=[]
    for source in ('tx','sina'):
        try:
            raw=histories(api,code,d,start,'',source)
            q=histories(api,code,d,start,'qfq',source)
            (hit,mas),mode=checked_history(raw,q,r,d,api.previous_session)
            return hit,mas,number(r.pct),source+'/'+mode
        except Exception as e:errors.append(f'{source}: {type(e).__name__}: {e}')
    raise Unready('；'.join(errors))

def scan(api,d,c):
    print(f'[{now().isoformat()}] 核验交易日历',flush=True)
    if not calendar(api,d):return {'status':'holiday','date':d}
    print('开始读取股票名录',flush=True)
    errors=[]; names={}; universe_ok=False
    # Do not request the known rate-limited Eastmoney endpoints. Discover tickers via Sina/Tencent.
    snapshots={}
    sources=[('sina',['stock_zh_a_spot_sina','stock_zh_a_spot']),('tx',['stock_zh_a_spot_tx'])]
    def get_list(source,fns):
        print(f'开始 {source} 股票名录',flush=True)
        x=api.call(fns).rename(columns={'代码':'code','名称':'name','symbol':'code'}).copy()
        x['code']=x.code.map(code6);x=x[x.code.map(market).ne('')]
        if len(x)<1000 or x.code.duplicated().any():raise Unready('股票名录覆盖或重复异常')
        return x.set_index('code').name.to_dict()
    with ThreadPoolExecutor(max_workers=2) as pool:
        tasks={pool.submit(get_list,source,fns):source for source,fns in sources}
        for task in as_completed(tasks):
            source=tasks[task]
            try:
                snapshots[source]=task.result()
                print(f'{source}股票名录 {len(snapshots[source])}只',flush=True)
            except Exception as e:errors.append(f'{source}名录：{type(e).__name__}: {e}')
    if not snapshots:raise Unready('；'.join(errors))
    codes=set().union(*(set(x) for x in snapshots.values()))
    # Two agreeing listings are not an official universe verification.
    print(f'股票名录并集 {len(codes)}只；开始获取带日期的收盘快照',flush=True)
    dated,quote_errors=dated_quotes(codes,d);errors.extend(quote_errors)
    missing=[];unverified={};candidates={};covered=0;st=0;inactive=0;disagreements=[]
    for code in sorted(codes):
        ns=[x[code] for x in snapshots.values() if code in x]
        if code in dated.index:ns.append(str(dated.loc[code]['name']))
        if any(risk(n) for n in ns):st+=1;continue
        if code not in dated.index:missing.append(code);continue
        r=dated.loc[code];covered+=1
        if pct_ok(r.pct):candidates[code]=(r,True,str(r['name']))
    print(f'带日期行情核验：{covered}只，待核验候选 {len(candidates)}只',flush=True)
    start=(datetime.strptime(d,'%Y%m%d')-timedelta(days=1095)).strftime('%Y%m%d')
    rows=[];checked=0
    print(f'待核验候选: {len(candidates)}',flush=True)
    pending=set(candidates)
    def report():
        rows.sort(key=lambda r:-r['涨幅%'])
        unresolved={**{k:'尚未完成核验' for k in sorted(pending)},**unverified}
        status='partial' if missing or unresolved or not universe_ok or disagreements or len(snapshots)<2 else 'provisional'
        return dict(status=status,date=d,source='腾讯逐股带日期收盘快照 + AKShare 日线；股票名录 '+','.join(snapshots),eligible=len(codes)-st,excluded_st=st,suspended=0,covered=covered,missing=missing,candidates=len(candidates),checked=checked,unverified=unresolved,matches=rows,source_errors=errors,disagreements=disagreements,universe_ok=universe_ok,inactive_unconfirmed=inactive,suspension_details={},excluded_short_history={},exclusion_evidence={},scan_finished=False)
    save(report())
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks={pool.submit(verify_candidate,api,code,d,start,r,agree):code for code,(r,agree,name) in candidates.items()}
        for i,task in enumerate(as_completed(tasks),1):
            code=tasks[task];r,agree,name=candidates[code];pending.remove(code)
            try:
                hit,mas,pct,source=task.result();checked+=1
                if hit and pct_ok(pct):rows.append({'代码':code+'.'+market(code).upper(),'名称':name,'涨幅%':float(pct),'收盘':float(r.close),'最低':float(r.low),'最高':float(r.high),'MA60':str(mas[0]),'MA120':str(mas[1]),'MA250':str(mas[2]),'均线来源':source})
            except Exception as e:
                unverified[code]=str(e)
                if len(unverified)<=5:print(f'{code}核验失败：{e}',flush=True)
            if i%5==0 or i==len(tasks):
                print(f'候选核验进度 {i}/{len(tasks)}，符合 {len(rows)}，失败 {len(unverified)}',flush=True)
                save(report())
    # Listing dates and dated suspension notices are evidence, not assumed from missing quotes.
    excluded_new={}; suspended={}; evidence={}
    # Verified exchange/company announcements can resolve a known IPO date when a live endpoint fails.
    # Dates come from public disclosure; never infer from a short returned series.
    known = ROOT / 'verified_listings.json'
    if known.exists():
        for code, item in json.loads(known.read_text(encoding='utf-8')).items():
            listing=item['date']
            if code in unverified and min(api.sessions)<=listing<=d and sum(listing<=day<=d for day in api.sessions)<250:
                excluded_new[code]=listing; evidence[code]=item['source']; del unverified[code]
    # General fallback: exchange listing dates; never infer IPO date solely from first returned K-line.
    if unverified:
        todo=set(unverified)
        specs=[]
        if any(market(k)=='sh' for k in todo):
            specs.extend([(['stock_info_sh_name_code'],{'symbol':'主板A股'}),(['stock_info_sh_name_code'],{'symbol':'科创板'})])
        if any(market(k)=='sz' for k in todo):
            specs.append((['stock_info_sz_name_code'],{'symbol':'A股列表'}))
        if any(market(k)=='bj' for k in todo):
            specs.append((['stock_info_bj_name_code'],{}))
        for fns,kw in specs:
            try:
                try: info=api.call(fns,**kw)
                except (requests.exceptions.ConnectionError, requests.exceptions.Timeout):
                    time.sleep(1.5)
                    info=api.call(fns,**kw)
                cc=next((k for k in ('证券代码','A股代码','股票代码','代码','code') if k in info),None)
                dc=next((k for k in ('上市日期','A股上市日期','list_date') if k in info),None)
                if not cc or not dc:continue
                for _,r in info.iterrows():
                    code=code6(r[cc])
                    if code not in unverified:continue
                    dt=pd.to_datetime(r[dc],errors='coerce')
                    if pd.isna(dt):continue
                    listing=dt.strftime('%Y%m%d')
                    if min(api.sessions)<=listing<=d and sum(listing<=x<=d for x in api.sessions)<250:
                        excluded_new[code]=listing;evidence[code]=fns[0];del unverified[code]
            except Exception as e:errors.append('上市日期核验：'+str(e))
    if missing:
        try:
            info=api.call(['stock_tfp_em'],date=d)
            cc=next((k for k in ('代码','股票代码','证券代码') if k in info),None)
            if cc and all(k in info for k in ('停牌时间','复牌时间')):
                for _,r in info.iterrows():
                    code=code6(r[cc])
                    if code not in missing:continue
                    a=pd.to_datetime(r['停牌时间'],errors='coerce')
                    b=pd.to_datetime(r['复牌时间'],errors='coerce')
                    # Only explicit dated full-session suspension; ambiguous dates remain unknown.
                    if not pd.isna(a) and a.strftime('%Y%m%d')<=d and not pd.isna(b) and b.strftime('%Y%m%d')>d:
                        suspended[code]=str(a);evidence[code]='stock_tfp_em';missing.remove(code)
        except Exception as e:errors.append('停牌核验：'+str(e))
    result=report()
    result.update(suspended=len(suspended),suspension_details=suspended,excluded_short_history=excluded_new,exclusion_evidence=evidence,scan_finished=True)
    if not result['missing'] and not result['unverified']:
        result['status']='provisional' # independent official universe still unverified
    print(f'已确认停牌 {len(suspended)}；上市历史不足 {len(excluded_new)}；其余未核验 {len(missing)+len(unverified)}',flush=True)
    return result

def save(r):
    OUT.mkdir(exist_ok=True)
    p=OUT/f"{r['date']}.json"
    tmp=p.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    tmp.replace(p)
    if 'matches' in r:
        columns=['代码','名称','涨幅%','收盘','最低','最高','MA60','MA120','MA250','均线来源']
        csv=OUT/f"{r['date']}.csv"
        tmp_csv=csv.with_suffix('.csv.tmp')
        pd.DataFrame(r['matches'],columns=columns).to_csv(tmp_csv,index=False,encoding='utf-8-sig')
        tmp_csv.replace(csv)
    return p

def notify(c,title,body):
    print(title+'\n'+body,flush=True)
    if not c.get('BARK_KEY'):return
    if os.getenv('GITHUB_EVENT_NAME')=='schedule':
        target=now().replace(hour=15,minute=10,second=0,microsecond=0)
        wait=(target-now()).total_seconds()
        if wait>0:time.sleep(wait)
    r=requests.post(c.get('BARK_SERVER','https://api.day.app').rstrip('/')+'/push',json={'device_key':c['BARK_KEY'],'title':title,'body':body,'group':'A股收盘选股'},timeout=15)
    if not r.ok or r.json().get('code')!=200:raise RuntimeError('Bark推送失败，请查看本地报告和网络设置')

def send_report(c,r):
    p=save(r); s=r['status'];d=r['date']
    # Preserve exact, machine-readable daily report in Actions logs as well.
    # Keep the artifact authoritative; this also works when zip download is unavailable.
    print('ASHARE_REPORT_JSON='+json.dumps(r,ensure_ascii=False,separators=(',',':')),flush=True)
    if s=='holiday':return
    if s=='failed':notify(c,f'{d} A股筛选失败',r['error']);return
    names={'complete':'完整核验','partial':'部分结果，不代表完整名单','provisional':'已获取名录内候选已处理，全市场名录尚未独立核实'}
    header=f"{names[s]}｜{r['source']}\n扫描 {r['covered']}/{r['eligible']-r['suspended']}；候选 {r['candidates']}；已核验 {r['checked']}；未核验行情 {len(r['missing'])}、候选均线 {len(r['unverified'])}；已确认符合 {len(r['matches'])} 只。"
    header+=f"\n已确认停牌 {r.get('suspended',0)}；上市历史不足 {len(r.get('excluded_short_history',{}))}。"
    if s=='complete' and not r['matches']:header+='\n完整核验后无符合股票。'
    lines=[f"{a['代码']} {a['名称']} +{a['涨幅%']:.4g}% | 收 {a['收盘']} 高 {a['最高']} 低 {a['最低']} | MA {float(a['MA60']):.4f}/{float(a['MA120']):.4f}/{float(a['MA250']):.4f}" for a in r['matches']]
    groups=[lines[i:i+8] for i in range(0,len(lines),8)] or [[]]
    for i,g in enumerate(groups,1):notify(c,f'{d} A股选股 {i}/{len(groups)}',header+'\n'+'\n'.join(g))
    print('完整报告：',p,flush=True)

def run(c,once=False):
    d=date_str();n=now()
    print(f'启动：{n.isoformat()}，单轮模式={once}',flush=True)
    if n.weekday()>=5:return
    if (n.hour,n.minute)<(15,0):raise SystemExit('北京时间尚未收盘')
    deadline=n.replace(hour=17,minute=10,second=0,microsecond=0)
    try:api=Client(c.get('REQUEST_DELAY',0.8))
    except Exception as e:
        send_report(c,{'status':'failed','date':d,'error':f'AKShare加载失败：{e}'});return 1
    last=None; last_sent=None
    while True:
        try:
            r=scan(api,d,c)
            if r['status']=='holiday':save(r);return 0
            last=r;save(r)
            if r['status']=='provisional':send_report(c,r);return 0
            if r['matches'] and last_sent is None:
                send_report(c,r);last_sent=r
        except Exception as e:
            print('扫描异常：',type(e).__name__,str(e),flush=True)
            if last is None:last={'status':'failed','date':d,'error':f'{type(e).__name__}: {e}'}
        if once or now()>=deadline or date_str()!=d:
            if last!=last_sent:send_report(c,last)
            return 1 if last['status']=='failed' or (last.get('candidates',0)>0 and last.get('checked',0)==0) else 0
        time.sleep(min(300,max(1,(deadline-now()).total_seconds())))

def main():
    p=argparse.ArgumentParser();p.add_argument('--once',action='store_true');p.add_argument('--test-push',action='store_true');a=p.parse_args();c=config()
    if a.test_push:notify(c,'A股选股测试','手机推送配置测试');return 0
    return run(c,a.once)
if __name__=='__main__':raise SystemExit(main())
