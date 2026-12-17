"""A股收盘筛选器；仅筛选，不交易。Python 3.10+。"""
import argparse, json, os, re, time, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from decimal import Decimal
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
    x['date']=pd.to_datetime(x.date,errors='raise').dt.strftime('%Y%m%d')
    if x.date.duplicated().any():raise Unready('日线重复日期')
    for k in ('close','high','low','volume'):x[k]=pd.to_numeric(x[k],errors='coerce')
    x=x[(x.date<=d)&(x.volume>0)].sort_values('date')
    if x.empty or x.iloc[-1].date!=d:raise Unready('今日有效日K尚未发布')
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

def verify_candidate(api,code,d,start,r,agreement=False):
    errors=[]
    for source in ('em','sina','tx'):
        try:
            raw=histories(api,code,d,start,'',source); last=raw.iloc[-1]
            if not same_prices(last,r):raise Unready('快照和当日不复权日线价格不同')
            if 'pct' in raw.columns and pd.notna(last['pct']):
                pct=number(last['pct'])
                if pct!=number(r.pct):raise Unready('快照与日线涨幅不同')
            elif agreement:pct=number(r.pct)
            else:raise Unready('备用日线无涨幅字段，缺乏双快照验证')
            q=histories(api,code,d,start,'qfq',source)
            if not same_prices(q.iloc[-1],last):raise Unready('前复权今日价格与原价不一致')
            if len(q)<250:raise Unready('有效日线不足250根，无法计算MA250')
            if list(q.date.tail(250))!=list(raw.date.tail(250)):raise Unready('复权与原始日线日期不一致')
            hit,mas=qualify(q.close.tolist(),q.iloc[-1].low,q.iloc[-1].high)
            return hit,mas,pct,source
        except Exception as e:errors.append(f'{source}: {type(e).__name__}: {e}')
    raise Unready('；'.join(errors))

def scan(api,d,c):
    print(f'[{now().isoformat()}] 核验交易日历',flush=True)
    if not calendar(api,d):return {'status':'holiday','date':d}
    print('开始读取股票名录',flush=True)
    errors=[]; names={}; universe_ok=True
    try:names=universe(api)
    except Exception as e:universe_ok=False;errors.append('股票名录：'+str(e))
    snapshots={}
    sources=[('em',['stock_zh_a_spot_em']),('sina',['stock_zh_a_spot_sina','stock_zh_a_spot']),('tx',['stock_zh_a_spot_tx'])]
    def get_spot(source,fns):
        print(f'开始 {source} 快照',flush=True)
        x=spot_normalize(api.call(fns))
        if len(x)<1000:raise Unready('快照行数过少')
        return x
    with ThreadPoolExecutor(max_workers=3) as pool:
        tasks={pool.submit(get_spot,source,fns):source for source,fns in sources}
        for task in as_completed(tasks):
            source=tasks[task]
            try:
                x=task.result(); snapshots[source]=x
                print(f'{source}快照: {len(x)}条',flush=True)
            except Exception as e:errors.append(f'{source}快照：{type(e).__name__}: {e}');print(errors[-1],flush=True)
    snapshots={s:snapshots[s] for s,_ in sources if s in snapshots}
    if not snapshots:raise Unready('；'.join(errors))
    codes=set(names).union(*(set(x.index) for x in snapshots.values()))
    missing=[];unverified={};candidates={};covered=0;st=0;inactive=0;disagreements=[]
    for code in sorted(codes):
        quotes=[(s,x.loc[code]) for s,x in snapshots.items() if code in x.index]
        ns=[str(r['name']) for s,r in quotes if pd.notna(r['name'])]+([str(names[code])] if code in names else [])
        if any(risk(n) for n in ns):st+=1;continue
        if not ns:missing.append(code);continue
        valid=[(s,r) for s,r in quotes if valid_quote(r)]
        if not valid:
            missing.append(code);inactive+=1;continue
        covered+=1
        elig=[(s,r) for s,r in valid if pct_ok(r.pct)]
        if not elig:continue
        s,r=elig[0]
        agree=sum(same_prices(r,a) and number(r.pct)==number(a.pct) for _,a in valid)>=2
        if len(valid)>1 and not all(same_prices(r,a) and number(r.pct)==number(a.pct) for _,a in valid):disagreements.append(code)
        candidates[code]=(r,agree,ns[0])
    start=(datetime.strptime(d,'%Y%m%d')-timedelta(days=1095)).strftime('%Y%m%d')
    rows=[];checked=0
    print(f'待核验候选: {len(candidates)}',flush=True)
    pending=set(candidates)
    def report():
        rows.sort(key=lambda r:-r['涨幅%'])
        unresolved={**{k:'尚未完成核验' for k in sorted(pending)},**unverified}
        status='partial' if missing or unresolved or not universe_ok or disagreements or len(snapshots)<2 else 'provisional'
        return dict(status=status,date=d,source='AKShare '+','.join(snapshots)+'（快照逐股日期未提供）',eligible=len(codes)-st,excluded_st=st,suspended=0,covered=covered,missing=missing,candidates=len(candidates),checked=checked,unverified=unresolved,matches=rows,source_errors=errors,disagreements=disagreements,universe_ok=universe_ok,inactive_unconfirmed=inactive)
    save(report())
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks={pool.submit(verify_candidate,api,code,d,start,r,agree):code for code,(r,agree,name) in candidates.items()}
        for i,task in enumerate(as_completed(tasks),1):
            code=tasks[task];r,agree,name=candidates[code];pending.remove(code)
            try:
                hit,mas,pct,source=task.result();checked+=1
                if hit and pct_ok(pct):rows.append({'代码':code+'.'+market(code).upper(),'名称':name,'涨幅%':float(pct),'收盘':float(r.close),'最低':float(r.low),'最高':float(r.high),'MA60':str(mas[0]),'MA120':str(mas[1]),'MA250':str(mas[2]),'均线来源':source})
            except Exception as e:unverified[code]=str(e)
            if i%5==0 or i==len(tasks):
                print(f'候选核验进度 {i}/{len(tasks)}，符合 {len(rows)}，失败 {len(unverified)}',flush=True)
                save(report())
    return report()

def save(r):
    OUT.mkdir(exist_ok=True)
    p=OUT/f"{r['date']}.json";p.write_text(json.dumps(r,ensure_ascii=False,indent=2),encoding='utf-8')
    if 'matches' in r:
        columns=['代码','名称','涨幅%','收盘','最低','最高','MA60','MA120','MA250','均线来源']
        pd.DataFrame(r['matches'],columns=columns).to_csv(OUT/f"{r['date']}.csv",index=False,encoding='utf-8-sig')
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
    if s=='holiday':return
    if s=='failed':notify(c,f'{d} A股筛选失败',r['error']);return
    names={'complete':'完整核验','partial':'部分结果，不代表完整名单','provisional':'候选日线已核验，快照日期/全市场完整性未证实'}
    header=f"{names[s]}｜{r['source']}\n扫描 {r['covered']}/{r['eligible']-r['suspended']}；候选 {r['candidates']}；已核验 {r['checked']}；未核验行情 {len(r['missing'])}、候选均线 {len(r['unverified'])}；已确认符合 {len(r['matches'])} 只。"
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
            if r['status']=='holiday':return 0
            last=r;save(r)
            if r['status']=='provisional':send_report(c,r);return 0
            if r['matches'] and last_sent is None:
                send_report(c,r);last_sent=r
        except Exception as e:
            print('扫描异常：',type(e).__name__,str(e),flush=True)
            if last is None:last={'status':'failed','date':d,'error':f'{type(e).__name__}: {e}'}
        if once or now()>=deadline or date_str()!=d:
            if last!=last_sent:send_report(c,last)
            return 1 if last['status']=='failed' else 0
        time.sleep(min(300,max(1,(deadline-now()).total_seconds())))

def main():
    p=argparse.ArgumentParser();p.add_argument('--once',action='store_true');p.add_argument('--test-push',action='store_true');a=p.parse_args();c=config()
    if a.test_push:notify(c,'A股选股测试','手机推送配置测试');return 0
    return run(c,a.once)
if __name__=='__main__':raise SystemExit(main())
