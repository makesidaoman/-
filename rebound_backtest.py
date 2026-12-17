"""Historical oversold event study, not an executable trading backtest."""
import sys, json, re, math
from pathlib import Path
import numpy as np
import pandas as pd
import duckdb

OUT=Path("rebound_results");OUT.mkdir(exist_ok=True)
START=pd.Timestamp("2015-01-01")
H=(5,10,20,40,60)
BANDS=[("30-40",.30,.40),("40-50",.40,.50),("50-60",.50,.60),
       ("60-70",.60,.70),("70-80",.70,.80),("80+",.80,np.inf),("60+",.60,np.inf)]
def ident(s):return '"'+s.replace('"','""')+'"'
def qtable(key):return ".".join(ident(s) for s in key)
def colkey(s):return re.sub(r'[^a-z0-9]','',s.lower())
def choose(cols,aliases):
    d={colkey(c):c for c in cols}
    return next((d[colkey(a)] for a in aliases if colkey(a) in d),None)
def spec(cols):
    return {
        "code":choose(cols,["code","stock_code","ts_code","symbol","ticker","security_code","security_id","instrument_id"]),
        "date":choose(cols,["trade_date","date","trading_date","bar_date","dt"]),
        "close":choose(cols,["close","close_price","raw_close"]),
        "preclose":choose(cols,["preclose","pre_close","prev_close","previous_close","pre_close_price","prev_close_price"]),
        "adj":choose(cols,["close_qfq","qfq_close","close_hfq","hfq_close","adj_close","adjusted_close"]),
        "volume":choose(cols,["volume","vol","trade_volume","成交量"]),
        "st":choose(cols,["is_st","isst","st_flag","is_special_treatment"]),
        "suspend":choose(cols,["is_suspended","is_suspend","suspended","suspend_flag","is_halted"]),
        "trade":choose(cols,["tradestatus","trade_status","is_trading"]),
    }
def stock_code(value):
    s=str(value).lower().strip()
    m=re.fullmatch(r'(sh|sz)[._-]?(\d{6})',s)
    if not m:
        x=re.fullmatch(r'(\d{6})[._-]?(sh|sz|sse|szse)',s)
        if x:m=(("sh" if x[2] in ("sh","sse") else "sz"),x[1])
    if m:
        ex,n=(m[1],m[2]) if hasattr(m,"group") else m
    elif re.fullmatch(r'\d{1,6}',s):
        n=s.zfill(6);ex="sh" if n.startswith(("60","68")) else "sz"
    else:return None
    if (ex=="sh" and n.startswith(("600","601","603","605","688","689"))) or (ex=="sz" and n.startswith(("000","001","002","003","300","301"))):
        return ex+"."+n
    return None
def truth(s):
    return str(s).strip().lower() in ("1","1.0","true","t","yes","y")
def date_expr(c):
    x=ident(c)
    return "coalesce(try_cast("+x+" as date),cast(try_strptime(cast("+x+" as varchar),'%Y%m%d') as date))"
def numeric(c):
    return "try_cast("+ident(c)+" as double)" if c else "NULL::DOUBLE"
def strval(c):
    return "cast("+ident(c)+" as varchar)" if c else "NULL::VARCHAR"
def safe(v):
    return None if pd.isna(v) or not np.isfinite(v) else round(float(v),6)

def research(path):
    con=duckdb.connect(path,read_only=True)
    con.execute("SET memory_limit='3GB'")
    con.execute("SET threads=2")
    info=con.execute("select table_schema, table_name, column_name from information_schema.columns order by table_schema,table_name,ordinal_position").fetchall()
    tables={}
    for a,b,c in info:tables.setdefault((a,b),[]).append(c)
    print("SCHEMA "+json.dumps({'.'.join(k):v for k,v in tables.items()},ensure_ascii=False),flush=True)
    (OUT/"schema.json").write_text(json.dumps({'.'.join(k):v for k,v in tables.items()},ensure_ascii=False,indent=2))
    options=[]
    for key,cols in tables.items():
        p=spec(cols)
        name=key[1].lower()
        if any(z in name for z in ("index","etf","fund","minute","weekly","monthly","factor","benchmark")):continue
        if all(p[k] for k in ("code","date","close","volume")) and (p["preclose"] or p["adj"]):
            n=con.execute("select count(*) from "+qtable(key)).fetchone()[0]
            options.append((n,key,p))
    if not options:raise RuntimeError("No documented daily stock price table with adjusted close or previous-close reference; inspect schema artifact.")
    n,key,p=max(options,key=lambda a:a[0])
    table=qtable(key);dc=date_expr(p["date"]);cc=ident(p["code"])
    print("SOURCE_TABLE",key,n,p,flush=True)
    dates=con.execute("select distinct "+dc+" as d from "+table+" where "+dc+" >= DATE '2014-01-01' order by d").fetchall()
    cal=pd.DatetimeIndex([d[0] for d in dates if d[0] is not None])
    if len(cal)<2500 or cal[-1]<pd.Timestamp("2026-09-24"):raise RuntimeError("Snapshot date range unexpected")
    # bars.security_id is a surrogate key: resolve via the snapshot security master.
    if key!=("main","bars"):raise RuntimeError("Expected the documented snapshot bars table")
    master=con.execute("select security_id,baostock_code,list_date,delist_date from security_master").fetchall()
    codes=[(r[0],stock_code(r[1])) for r in master if stock_code(r[1])]
    if not 4000<=len(codes)<=6500 or len({v for v,_ in codes})!=len(codes):raise RuntimeError("Stock universe ambiguous: "+str(len(codes)))
    code_map=dict(codes);codes=list(code_map)
    delisted={r[0]:str(r[3])[:10] for r in master if r[3] is not None}
    print("SECURITY_MASTER",len(codes),"delist-date records",sum(k in delisted for k in codes),flush=True)
    # A separate status table is used only when a full dated ST field and unique keys exist.
    sttable=None; stspec=None
    if not p["st"]:
        for k,cols in tables.items():
            if k==key:continue
            sp=spec(cols)
            if sp["code"] and sp["date"] and sp["st"] and "st" in k[1].lower():
                sttable,stspec=k,sp;break
    print("COVERAGE",len(codes),str(cal[0].date()),str(cal[-1].date()),"ST source",p["st"] or sttable,flush=True)
    select=", ".join([cc+" as rawcode",dc+" as date",numeric(p["close"])+" as close",
        numeric(p["preclose"])+" as preclose",numeric(p["adj"])+" as adj",
        numeric(p["volume"])+" as volume",strval(p["st"])+" as st",
        strval(p["suspend"])+" as suspended",strval(p["trade"])+" as trade"])
    events=[];bad=[];stocks_used=0;stocks_no_signal=0
    for offset in range(0,len(codes),150):
        batch=codes[offset:offset+150]
        marks=",".join("?" for _ in batch)
        df=con.execute("select "+select+" from "+table+" where "+cc+" in ("+marks+") and "+dc+" >= DATE '2014-01-01' order by "+cc+",date",batch).fetchdf()
        if sttable:
            sp=stspec
            st=con.execute("select "+ident(sp["code"])+" as rawcode,"+date_expr(sp["date"])+" as date,"+strval(sp["st"])+" as st_new from "+qtable(sttable)+" where "+ident(sp["code"])+" in ("+marks+")",batch).fetchdf()
            if st.duplicated(["rawcode","date"]).any():raise RuntimeError("Duplicate historical ST keys")
            df=df.merge(st,on=["rawcode","date"],how="left")
            df["st"]=df["st_new"]
        for raw,g in df.groupby("rawcode",sort=False):
            code=code_map[raw];g=g.sort_values("date")
            if g.date.duplicated().any():
                bad.append([code,"duplicate dates"]);continue
            if len(g)<41:continue
            idx=cal.get_indexer(pd.DatetimeIndex(g.date))
            if (idx<0).any():bad.append([code,"calendar mismatch"]);continue
            close=g.close.to_numpy(float);prev=g.preclose.to_numpy(float);adj=g.adj.to_numpy(float)
            vol=g.volume.to_numpy(float)
            paused=np.array([truth(x) for x in g.suspended]) if p["suspend"] else np.zeros(len(g),bool)
            if p["trade"]:paused|=g.trade.astype(str).str.lower().isin(["0","0.0","false","suspended","停牌"]).to_numpy()
            traded=(vol>0)&~paused&np.isfinite(close)&(close>0)
            if p["adj"]:
                ret=np.full(len(g),np.nan);valid=(adj[1:]>0)&(adj[:-1]>0)&np.isfinite(adj[1:])&np.isfinite(adj[:-1])
                ret[1:][valid]=np.log(adj[1:][valid]/adj[:-1][valid])
            else:
                ret=np.full(len(g),np.nan)
                ok=(close>0)&(prev>0)&np.isfinite(close)&np.isfinite(prev)
                ret[ok]=np.log(close[ok]/prev[ok])
            # Require actual observations or explicit suspension throughout each measured interval.
            ret[paused&~np.isfinite(ret)]=0.0
            valid=np.isfinite(ret)&(traded|paused)
            # Retain first observed close as an anchor, but never count unknown returns.
            level=np.full(len(cal),np.nan);observed=np.zeros(len(cal),bool);trade=np.zeros(len(cal),bool)
            rawlev=np.cumsum(np.where(valid,ret,0.0))
            level[idx]=rawlev;observed[idx]=valid;trade[idx]=traded
            anchor=np.zeros(len(cal),bool);anchor[idx]=np.isfinite(close)&(close>0)&(traded|paused)
            stflags=np.full(len(cal),"unknown",dtype=object)
            for k,flag in zip(idx,g.st):
                if pd.notna(flag) and str(flag).strip().lower() in ("0","0.0","false","f","no","1","1.0","true","t","yes"):
                    stflags[k]="ST" if truth(flag) else "non-ST"
            prefix=np.r_[0,np.cumsum(~observed)]
            drop=np.full(len(cal),np.nan)
            t=np.arange(40,len(cal));good=anchor[t-40]&trade[t]&((prefix[t+1]-prefix[t-39])==0)
            t=t[good];drop[t]=1-np.exp(level[t]-level[t-40])
            stocks_used+=1;before=len(events)
            for group,lo,hi in BANDS:
                inband=np.isfinite(drop)&(drop>=lo-1e-12)&(drop<hi-1e-12)
                crossings=np.flatnonzero(inband & ~np.r_[False,inband[:-1]])
                last=-1000
                for i in crossings:
                    if cal[i]<START or i-last<60:continue
                    last=i
                    e={"group":group,"code":code,"date":str(cal[i].date()),"year":int(cal[i].year),"drop":safe(drop[i]),"st":stflags[i],"delist_date":delisted.get(raw)}
                    for h in H:
                        end=i+h
                        e[f"mature{h}"]=end<len(cal)
                        e[f"ret{h}"]=None;e[f"max{h}"]=None;e[f"min{h}"]=None;e[f"dd{h}"]=None
                        if end>=len(cal):e[f"status{h}"]="right_censored";continue
                        if prefix[end+1]-prefix[i+1]>0 or not trade[end]:
                            e[f"status{h}"]="delisted_within_horizon" if delisted.get(raw) and delisted[raw]<=str(cal[end].date()) else "missing_or_not_traded";continue
                        path=np.exp(level[i:end+1]-level[i])
                        if not np.isfinite(path).all():e[f"status{h}"]="missing_or_not_traded";continue
                        e[f"ret{h}"]=safe(path[-1]-1)
                        e[f"max{h}"]=safe(np.max(path[1:])-1)
                        e[f"min{h}"]=safe(np.min(path[1:])-1)
                        e[f"dd{h}"]=safe(np.min(path/np.maximum.accumulate(path)-1))
                        e[f"status{h}"]="observed"
                    events.append(e)
            stocks_no_signal+=len(events)==before
        print(f"PROGRESS {min(offset+len(batch),len(codes))}/{len(codes)} stocks; {len(events)} band-events",flush=True)
    if not events:raise RuntimeError("No events; check price schema and coverage")
    ev=pd.DataFrame(events)
    ev.to_csv(OUT/"events.csv",index=False)
    def stats(g,h):
        v=g[f"ret{h}"].dropna()
        mature=int(g[f"mature{h}"].sum());n=len(v);win=int((v>0).sum())
        unknown=mature-n
        maxr=g[f"max{h}"].dropna()
        return dict(events=len(g),mature=mature,observed=n,missing=unknown,right_censored=len(g)-mature,delisted_within_horizon=int((g[f"status{h}"]=="delisted_within_horizon").sum()),
                    win_rate=safe(win/n) if n else None,win_lower=safe(win/mature) if mature else None,
                    win_upper=safe((win+unknown)/mature) if mature else None,
                    mean=safe(v.mean()),median=safe(v.median()),close_ge10=safe((v>=.10).mean()) if n else None,
                    close_ge20=safe((v>=.20).mean()) if n else None,
                    max_close_ge10=safe((maxr>=.10).mean()) if n else None,max_close_ge20=safe((maxr>=.20).mean()) if n else None,
                    loss_ge20=safe((g.loc[v.index,f"min{h}"]<=-.20).mean()) if n else None,
                    median_max_rebound=safe(maxr.median()),median_max_drawdown=safe(g[f"dd{h}"].median()))
    rows=[]
    for band,_,_ in BANDS:
        base=ev[ev.group==band]
        for subgroup in ("all","non-ST","ST","unknown"):
            g=base if subgroup=="all" else base[base.st==subgroup]
            if g.empty:continue
            for h in H:rows.append(dict(group=band,st=subgroup,horizon=h,**stats(g,h)))
    years=[]
    for y,g in ev[ev.group=="60+"].groupby("year"):
        years.append(dict(year=int(y),**stats(g,20)))
    pd.DataFrame(rows).to_csv(OUT/"summary.csv",index=False)
    pd.DataFrame(years).to_csv(OUT/"annual.csv",index=False)
    meta=dict(source="noblechang/a-share-data FREE_DATA_v0 (third-party snapshot)",table=".".join(key),source_rows=max(options,key=lambda a:a[0])[0],
              stock_universe=len(codes),stocks_processed=stocks_used,bad_stocks=bad,no_signal_stocks=stocks_no_signal,
              start=str(START.date()),last_session=str(cal[-1].date()),price_method="adjusted close ratio" if p["adj"] else "daily close/previous reference close chained returns; exchange reference adjustment, not independently verified qfq",
              historical_st=bool(p["st"] or sttable),scope="Shanghai/Shenzhen only; provider includes delisted, completeness not independently verified",
              event_definition="40 market sessions close-to-close drop; first entrance into each band with 60-session same-stock same-band cooldown; different bands overlap",
              outcome="signal close to future close; rebound is maximum subsequent close, not intraday; non-executable descriptive study",
              caveats="missing/suspended endpoint outcomes excluded from observed rates but shown separately and bounded; not a tradable strategy; no transaction costs; repeated events and market clusters are not independent")
    result={"meta":meta,"summary":rows,"annual":years}
    (OUT/"report.json").write_text(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False))
    print("META "+json.dumps(meta,ensure_ascii=False),flush=True)
    print("RESULT_60_PLUS "+json.dumps([x for x in rows if x["group"]=="60+"],ensure_ascii=False),flush=True)
    print("RESULT_COMPARISON "+json.dumps([x for x in rows if x["st"]=="all" and x["horizon"]==20],ensure_ascii=False),flush=True)
    print("RESULT_ANNUAL "+json.dumps(years,ensure_ascii=False),flush=True)
if __name__=="__main__":research(sys.argv[1])
