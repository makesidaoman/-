"""Check the closing scan before allowing it to suppress the backup runs."""
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

CST = timezone(timedelta(hours=8))


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def validate(report, day):
    require(report["date"] == day, "stale report")
    require(report["status"] in ("partial", "provisional", "complete"), "scan did not finish")
    for key in ("covered", "eligible", "excluded_st", "suspended", "checked", "candidates"):
        require(type(report[key]) is int and report[key] >= 0, "invalid counter: " + key)
    missing = set(report["missing"])
    suspended = set(report["suspension_details"])
    short = set(report["excluded_short_history"])
    unresolved = set(report["unverified"])
    covered = report["covered"]
    eligible = report["eligible"]
    candidates = report["candidates"]
    checked = report["checked"]
    require(len(missing) == len(report["missing"]), "duplicate missing quotes")
    require(len(suspended) == report["suspended"], "inconsistent suspension count")
    require(covered + len(missing) + len(suspended) == eligible, "inconsistent quote coverage")
    require(checked + len(short) + len(unresolved) == candidates <= covered, "inconsistent candidate coverage")
    excluded = missing | suspended | short | unresolved
    require(len(excluded) == sum(map(len, (missing, suspended, short, unresolved))), "overlapping exclusions")
    seen = set()
    for row in report["matches"]:
        code = row["代码"].split(".")[0]
        require(code not in seen and code not in excluded, "duplicate or excluded match")
        seen.add(code)
        pct, low, close, high, fast, mid, slow = (
            Decimal(str(row[k])) for k in ("涨幅%", "最低", "收盘", "最高", "MA60", "MA120", "MA250")
        )
        require(4 <= pct <= 5 and 0 < low <= close <= high and
                low <= fast <= high and fast > mid > slow, "invalid match: " + code)
    require(len(seen) <= checked, "more matches than verified candidates")
    # A coverage alarm requests a retry. It never changes the stock filters.
    require(eligible + report["excluded_st"] >= 3000 and covered > 0, "abnormally small universe")
    require(100 * covered >= 98 * (eligible - len(suspended)), "excessive quote loss")
    require(not unresolved, "unresolved candidate histories; retain partial artifact and retry")
    print(f"Validated {day}: {covered} quotes, {checked} checked, {len(seen)} matches, "
          f"{len(missing)} missing quotes pending external verification. Status: {report['status']}")


def main():
    now = datetime.now(CST)
    day = now.strftime("%Y%m%d")
    require(now.hour >= 15, "not after close")
    path = Path("results") / (day + ".json")
    if not path.exists():
        if now.weekday() >= 5:
            print("Weekend, no report expected")
            return
        import screener
        if not screener.calendar(screener.Client(), day):
            print("Exchange holiday confirmed, no report expected")
            return
        raise FileNotFoundError("Trading day has no report: " + day)
    validate(json.loads(path.read_text(encoding="utf-8")), day)


if __name__ == "__main__":
    main()
