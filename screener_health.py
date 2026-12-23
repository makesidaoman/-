"""Check the closing scan before allowing it to suppress the backup runs."""
import argparse, json, re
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
    require(covered > 0, "no verified quotes")
    quality = ("ready" if report.get("scan_finished") is True
               and eligible + report["excluded_st"] >= 3000
               and 100 * covered >= 98 * (eligible - len(suspended))
               and not unresolved else "partial")
    print(f"Validated {day}: {covered} quotes, {checked} checked, {len(seen)} matches, "
          f"{len(missing)} missing quotes pending external verification. Status: {report['status']}, quality: {quality}")
    return quality


def rank(envelope):
    r = envelope["report"]
    return (envelope["quality"] == "ready", r["covered"] + r["suspended"],
            r["checked"] + len(r["excluded_short_history"]), r.get("scan_finished") is True,
            -len(r["unverified"]), -len(r["missing"]))


def publish(day, source, destination, run_id, attempt):
    require(bool(re.fullmatch(r"\d{8}", day)), "invalid date")
    require(run_id.isdigit() and attempt.isdigit(), "invalid run metadata")
    path = Path(source) / (day + ".json")
    if not path.exists():
        raise FileNotFoundError("No dated report: " + day)
    report = json.loads(path.read_text(encoding="utf-8"))
    require(report.get("date") == day, "stale report")
    if report.get("status") == "holiday":
        quality = "holiday"
    else:
        quality = validate(report, day)
    envelope = {"date": day, "quality": quality, "run_id": run_id,
                "run_attempt": attempt, "published_at": datetime.now(CST).isoformat(),
                "report": report}
    dest = Path(destination) / (day + ".json")
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        prior = json.loads(dest.read_text(encoding="utf-8"))
        require(prior["date"] == day, "invalid existing report date")
        if prior["quality"] != "holiday" and (quality == "holiday" or rank(prior) > rank(envelope)):
            print("Preserved more complete report from", prior["run_id"])
            return
        if prior["quality"] == quality and prior["report"] == report:
            print("Report unchanged")
            return
    tmp = dest.with_suffix(".tmp")
    tmp.write_text(json.dumps(envelope, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(dest)
    print("Published", day, quality, run_id)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", required=True)
    parser.add_argument("--source", default="results")
    parser.add_argument("--destination", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--attempt", default="1")
    a=parser.parse_args()
    publish(a.day, a.source, a.destination, a.run_id, a.attempt)


if __name__ == "__main__":
    main()
