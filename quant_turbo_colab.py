# Colab V2.3 Turbo mobile launcher: same data source and file layout.
import sys, subprocess, time, csv, re, shutil, tempfile, uuid
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from importlib.metadata import version, PackageNotFoundError

print("V2.3 Turbo 手机直启版：正在启动……", flush=True)
for name, spec in [("akshare", "akshare==1.20.81"), ("pyarrow", "pyarrow")]:
    try:
        installed = version(name)
    except PackageNotFoundError:
        installed = None
    if installed is None or (name == "akshare" and installed != "1.20.81"):
        if name in sys.modules:
            raise RuntimeError("依赖版本不同，请重启运行环境")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", spec])
import akshare as ak
import pandas as pd
import numpy as np
from google.colab import drive
DB = Path("/content/drive/MyDrive/AI_Quant")
stockfile = DB / "股票代码库" / "全市场股票.parquet"
if not stockfile.is_file():
    print("正在连接 Google Drive……", flush=True)
    drive.mount("/content/drive")
if not stockfile.is_file():
    raise FileNotFoundError("未找到原有股票代码库")
HIST, LOG = DB / "历史日线", DB / "下载日志"
HIST.mkdir(exist_ok=True, parents=True)
LOG.mkdir(exist_ok=True, parents=True)
START, END = "20160101", "20261217"
stocks = pd.read_parquet(stockfile)
stocks["代码"] = stocks["代码"].astype(str)
if stocks.empty or stocks["代码"].duplicated().any() or not stocks["代码"].str.fullmatch(r"(sh|sz|bj)\d{6}").all():
    raise ValueError("股票代码库异常")
def existing():
    return {p.stem for p in HIST.glob("*.parquet")}
initial = int(stocks["代码"].isin(existing()).sum())
pending = stocks[~stocks["代码"].isin(existing())].copy()
pending["_order"] = pending.groupby("市场").cumcount()
target = list(pending.sort_values(["_order", "市场"])[["代码","名称"]].itertuples(index=False, name=None))
total = len(stocks)
def now():
    return datetime.now(ZoneInfo("Asia/Shanghai"))
log = LOG / ("Turbo_mobile_" + now().strftime("%Y%m%d_%H%M%S_%f") + ".csv")
with log.open("x", encoding="utf-8-sig", newline="") as f:
    csv.writer(f).writerow(["时间","代码","名称","状态","K线总数","有效K线","异常K线","最新日期","说明"])
def record(code, name, state, n="", valid="", bad="", latest="", note=""):
    with log.open("a", encoding="utf-8", newline="") as f:
        csv.writer(f).writerow([now().isoformat(),code,name,state,n,valid,bad,latest,note])
def fetch(code):
    h = ak.stock_zh_a_hist_sina(symbol=code,start_date=START,end_date=END,adjust="")
    if h is None or h.empty:
        raise ValueError("接口返回空行情")
    return h
def limited(e):
    s = (type(e).__name__+" "+str(e)).lower()
    status = getattr(getattr(e,"response",None),"status_code",None)
    return status in (403,429) or "限流" in s or "ratelimit" in s or "rate limit" in s or "too many requests" in s or bool(re.search(r"\b(403|429)\b",s))
def validate(h):
    if not {"date","open","high","low","close","volume"}.issubset(h.columns):
        raise ValueError("行情字段缺失")
    h = h.copy()
    h["date"] = pd.to_datetime(h["date"], errors="coerce")
    h = h.sort_values("date").reset_index(drop=True)
    if h["date"].isna().any() or h["date"].duplicated().any() or h["date"].min()<pd.Timestamp(START) or h["date"].max()>pd.Timestamp(END):
        raise ValueError("日期异常")
    p = h[["open","high","low","close"]].apply(pd.to_numeric,errors="coerce")
    v = pd.to_numeric(h["volume"],errors="coerce")
    vp = np.isfinite(p).all(axis=1) & (p>0).all(axis=1) & (p["high"]>=p[["open","low","close"]].max(axis=1)) & (p["low"]<=p[["open","high","close"]].min(axis=1))
    vv = np.isfinite(v) & (v>=0)
    h["price_valid"] = vp
    h["trade_valid"] = vp & vv & (v>0)
    h["quality_status"] = np.select([~vp,~vv,v==0],["价格异常","成交量异常","无成交待核验"],default="正常")
    return h
def save(code,h,folder):
    dest = HIST / (code+".parquet")
    if dest.exists():
        return False
    local = folder / (code+".parquet")
    temp = HIST / ("."+code+"."+uuid.uuid4().hex+".tmp")
    try:
        h.to_parquet(local,index=False,compression="snappy")
        if not pd.read_parquet(local).equals(h):
            raise IOError("本地校验失败")
        shutil.copyfile(local,temp)
        if temp.stat().st_size != local.stat().st_size:
            raise IOError("网盘写入大小异常")
        if dest.exists():
            return False
        temp.rename(dest)
        return True
    finally:
        local.unlink(missing_ok=True)
        temp.unlink(missing_ok=True)

print(f"已保留 {initial}/{total} 只，待下载 {len(target)} 只。旧文件完整性审计留待后续。",flush=True)
print("日志：",log,flush=True)
workers, interval = 3, 1.0
stable = consecutive = success = errors = skipped = processed = 0
stop = ""
started = time.monotonic()
next_start = started
def progress(code,state):
    speed = success/max(time.monotonic()-started,0.1)*60
    saved = initial+success+skipped
    print(f"{code} {state} | {saved}/{total} ({saved/total:.2%}) | 新增 {success} | 失败 {errors} | {speed:.1f}只/分钟 | {workers}线程/{interval:.1f}秒",flush=True)
try:
    with tempfile.TemporaryDirectory() as d, ThreadPoolExecutor(max_workers=5) as pool:
        folder = Path(d)
        for offset in range(0,len(target),300):
            batch = target[offset:offset+300]
            cursor = 0
            active = {}
            print(f"开始第 {offset//300+1} 批，共 {len(batch)} 只",flush=True)
            while active or (cursor<len(batch) and not stop):
                done = [f for f in active if f.done()]
                done.sort(key=lambda f: not (f.exception() is not None and limited(f.exception())))
                for f in done:
                    code,name = active.pop(f)
                    processed += 1
                    state = "完成"
                    try:
                        raw = f.result()
                    except Exception as e:
                        errors += 1
                        consecutive += 1
                        stable = 0
                        workers = max(1,workers-1)
                        interval = min(10,interval*2)
                        next_start = max(next_start,time.monotonic()+interval)
                        state = "接口异常"
                        record(code,name,state,note=str(e))
                        if limited(e):
                            stop = "限流或访问拒绝"
                        elif consecutive>=2:
                            stop = stop or "连续接口异常"
                    else:
                        consecutive = 0
                        stable += 1
                        if stable>=30 and not stop:
                            workers = min(5,workers+1)
                            interval = max(1,interval*0.8)
                            stable = 0
                        try:
                            h = validate(raw)
                        except Exception as e:
                            errors += 1
                            state = "数据检查失败"
                            record(code,name,state,note=str(e))
                        else:
                            try:
                                written = save(code,h,folder)
                            except Exception as e:
                                errors += 1
                                state = "存储失败"
                                stop = stop or "网盘存储异常"
                                record(code,name,state,note=str(e))
                            else:
                                if written:
                                    success += 1
                                    valid = int(h["trade_valid"].sum())
                                    bad = len(h)-valid
                                    latest = h["date"].max().date().isoformat()
                                    note = "最新日期待核验" if h["date"].max()<pd.Timestamp(END) else ""
                                    if valid==0:
                                        note += " 无有效K线"
                                    state = "保存成功" if not bad else "保存成功（存在异常K线）"
                                    record(code,name,state,len(h),valid,bad,latest,note)
                                else:
                                    skipped += 1
                                    state = "跳过已有文件"
                                    record(code,name,state)
                    progress(code,state)
                if stop:
                    if active:
                        wait(active,return_when=FIRST_COMPLETED)
                    continue
                delay = max(0,next_start-time.monotonic())
                if cursor<len(batch) and len(active)<workers and delay==0:
                    code,name = batch[cursor]
                    cursor += 1
                    if (HIST/(code+".parquet")).exists():
                        skipped += 1
                        processed += 1
                        record(code,name,"跳过已有文件")
                        progress(code,"跳过")
                        continue
                    active[pool.submit(fetch,code)] = (code,name)
                    next_start = time.monotonic()+interval
                elif active:
                    timeout = delay if cursor<len(batch) and len(active)<workers else None
                    wait(active,timeout=timeout,return_when=FIRST_COMPLETED)
                elif cursor<len(batch):
                    time.sleep(delay)
            if stop:
                break
            if offset+300<len(target):
                print("批次结束，休息30秒",flush=True)
                time.sleep(30)
except KeyboardInterrupt:
    stop = "手动停止"
finally:
    count = int(stocks["代码"].isin(existing()).sum())
    print(f"结束：{stop or '本轮处理完毕'} | 累计 {count}/{total} | 新增 {success} | 失败 {errors} | 剩余 {total-count}",flush=True)
    print("下次运行同一代码继续。日志：",log,flush=True)
