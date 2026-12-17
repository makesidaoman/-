"""Manual, resumable historical-data backfill for a private Drive folder.
Run only with an authorized rclone remote called quant, rooted at AI_Quant.
No quote data or credentials are written to the Git repository.
"""
import csv
import os
import re
import subprocess
import tempfile
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import akshare as ak
import numpy as np
import pandas as pd

ROOT = "quant:"
HIST = ROOT + "历史日线/"
LOG = ROOT + "下载日志/"
STOCKS = ROOT + "股票代码库/全市场股票.parquet"
START, END = "20160101", "20261217"
MAX = int(os.environ.get("MAX_STOCKS", "1200"))
if not 1 <= MAX <= 1500:
    raise ValueError("MAX_STOCKS must be between 1 and 1500")
INTERVAL, BATCH, REST = 3, 300, 120

def rclone(*args):
    result = subprocess.run(
        ["rclone", *args, "--retries", "2", "--low-level-retries", "2"],
        capture_output=True, text=True, timeout=180, check=False,
    )
    if result.returncode:
        raise RuntimeError("Drive operation failed: " + args[0])
    return result.stdout

def validate(h):
    required = {"date", "open", "high", "low", "close", "volume"}
    if h is None or h.empty or not required.issubset(h.columns):
        raise ValueError("empty data or missing fields")
    h = h.copy()
    h["date"] = pd.to_datetime(h["date"], errors="coerce")
    h = h.sort_values("date").reset_index(drop=True)
    if (h["date"].isna().any() or h["date"].duplicated().any()
        or h["date"].min() < pd.Timestamp(START)
        or h["date"].max() > pd.Timestamp(END)):
        raise ValueError("invalid or duplicated dates")
    p = h[["open", "high", "low", "close"]].apply(pd.to_numeric, errors="coerce")
    v = pd.to_numeric(h["volume"], errors="coerce")
    valid_price = (
        np.isfinite(p).all(axis=1) & (p > 0).all(axis=1)
        & (p["high"] >= p[["open", "close", "low"]].max(axis=1))
        & (p["low"] <= p[["open", "close", "high"]].min(axis=1))
    )
    valid_volume = np.isfinite(v) & (v >= 0)
    h["price_valid"] = valid_price
    h["trade_valid"] = valid_price & valid_volume & (v > 0)
    h["quality_status"] = np.select(
        [~valid_price, ~valid_volume, v == 0],
        ["价格异常", "成交量异常", "无成交待核验"], default="正常")
    return h

def rate_limit(e):
    s = (type(e).__name__ + " " + str(e)).lower()
    return ("限流" in s or "ratelimit" in s or "rate limit" in s
            or "too many requests" in s or bool(re.search(r"\b429\b", s)))

def main():
    started = time.monotonic()
    deadline = started + 4.75 * 3600
    stamp = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d_%H%M%S_%f")
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        stock_file = tmp / "stocks.parquet"
        rclone("copyto", STOCKS, str(stock_file))
        stocks = pd.read_parquet(stock_file)
        stocks["代码"] = stocks["代码"].astype(str)
        if (stocks.empty or stocks["代码"].duplicated().any()
            or not stocks["代码"].str.fullmatch(r"(sh|sz|bj)\d{6}").all()):
            raise ValueError("invalid stock universe")
        existing = {Path(f).stem for f in rclone(
            "lsf", HIST, "--files-only", "--max-depth", "1").splitlines()
            if f.endswith(".parquet")}
        initial = int(stocks["代码"].isin(existing).sum())
        pending = stocks[~stocks["代码"].isin(existing)].copy()
        pending["order"] = pending.groupby("市场").cumcount()
        pending = pending.sort_values(["order", "市场"]).head(MAX)
        log = tmp / "log.csv"
        remote_log = LOG + f"后台下载_{stamp}.csv"
        cols = ["时间", "代码", "名称", "状态", "K线总数", "有效K线", "异常K线", "最新日期", "说明"]
        with log.open("w", encoding="utf-8-sig", newline="") as f:
            csv.writer(f).writerow(cols)
        def record(code, name, status, n="", valid="", bad="", last="", note=""):
            with log.open("a", encoding="utf-8", newline="") as f:
                csv.writer(f).writerow([datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
                    code, name, status, n, valid, bad, last, note])
            rclone("copyto", str(log), remote_log, "--ignore-times")

        # Verify the destination is writable before making any quote requests.
        rclone("copyto", str(log), remote_log, "--ignore-times")
        print(f"Existing={initial}/{len(stocks)}; this run={len(pending)}", flush=True)
        success = errors = consecutive = processed = 0
        reason = "batch finished"
        for _, row in pending.iterrows():
            if time.monotonic() >= deadline:
                reason = "time budget reached"
                break
            code, name = row["代码"], row["名称"]
            processed += 1
            try:
                raw = ak.stock_zh_a_hist_sina(symbol=code, start_date=START,
                                             end_date=END, adjust="")
                consecutive = 0
            except Exception as e:
                errors += 1
                consecutive += 1
                record(code, name, "接口请求失败", note=type(e).__name__)
                if rate_limit(e) or consecutive >= 2:
                    reason = "rate limit or consecutive failures"
                    break
            else:
                try:
                    h = validate(raw)
                except Exception as e:
                    errors += 1
                    record(code, name, "质量检查失败", note=type(e).__name__)
                else:
                    f = tmp / (code + ".parquet")
                    h.to_parquet(f, index=False, compression="snappy")
                    if not pd.read_parquet(f).equals(h):
                        raise ValueError("local parquet verification failed")
                    # Never replace a different existing remote file.
                    rclone("copyto", str(f), HIST + f.name, "--immutable")
                    f.unlink()
                    valid = int(h["trade_valid"].sum())
                    bad = len(h) - valid
                    last = h["date"].max().date().isoformat()
                    note = "日期待核验" if h["date"].max() < pd.Timestamp(END) else ""
                    if valid == 0:
                        note += " 无有效K线"
                    record(code, name, "存在异常" if bad else "正常",
                           len(h), valid, bad, last, note)
                    success += 1
            elapsed = max(time.monotonic() - started, 1)
            speed = processed / elapsed * 60
            if processed % 10 == 0 or processed == len(pending):
                print(f"Processed={processed}/{len(pending)}; saved={initial+success}/{len(stocks)}; "
                      f"errors={errors}; speed={speed:.1f}/min", flush=True)
            if processed < len(pending):
                time.sleep(INTERVAL)
                if processed % BATCH == 0:
                    time.sleep(REST)
        print(f"Stop={reason}; new={success}; errors={errors}; remaining={len(stocks)-initial-success}", flush=True)
        if reason == "rate limit or consecutive failures":
            raise SystemExit(2)

if __name__ == "__main__":
    main()
