"""WB Catalog CLI: authorized data ingestion and price observations."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import decimal
import json
import math
import os
from email.utils import parsedate_to_datetime
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from urllib.parse import urlencode, urlsplit

API = "https://mpstats.io/api/wb/get/category"
MAX_FILE = 32 * 1024 * 1024
FIELDS = ("sku", "name", "brand", "seller", "price_rub", "price_date", "region", "source", "observed_at", "url")


class CatalogError(Exception):
    pass


class ProxyError(CatalogError):
    """The configured proxy failed before a usable response arrived."""


def utc_now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")


def date_value(value):
    try:
        return dt.date.fromisoformat(str(value)).isoformat()
    except ValueError:
        raise CatalogError("Date must use YYYY-MM-DD") from None


def money(value):
    if isinstance(value, bool) or value is None:
        raise CatalogError("Missing or invalid RUB price")
    try:
        s = re.sub(r"[\s₽]", "", str(value)).replace(",", ".")
        d = decimal.Decimal(s)
        if not d.is_finite() or not 0 <= d <= 100_000_000:
            raise ValueError()
        return int((d * 100).quantize(decimal.Decimal("1"), rounding=decimal.ROUND_HALF_UP))
    except (ValueError, decimal.InvalidOperation):
        raise CatalogError("Invalid RUB price") from None


def money_arg(value):
    try:
        return money(value)
    except CatalogError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def name_value(value):
    if isinstance(value, dict):
        value = value.get("name")
    return str(value or "").strip()[:500]


def normalize(row, source, price_date, region):
    if not isinstance(row, dict):
        raise CatalogError("Expected object")
    raw_id = row.get("sku", row.get("id", row.get("nmID")))
    if not isinstance(raw_id, (int, str)) or not str(raw_id).isdigit() or not 0 < int(raw_id) < 2**63:
        raise CatalogError("Invalid SKU")
    sku = int(raw_id)
    name = name_value(row.get("name", row.get("title")))
    if not name:
        raise CatalogError("Missing product name")
    price = row.get("final_price") if source == "mpstats" else row.get("price_rub")
    return (sku, name, name_value(row.get("brand")), name_value(row.get("seller")),
            money(price), date_value(price_date), region, source, utc_now(),
            f"https://www.wildberries.ru/catalog/{sku}/detail.aspx")


def connect(path):
    db = sqlite3.connect(path, timeout=60)
    db.row_factory = sqlite3.Row
    db.executescript("""
      create table if not exists observations(
        sku integer not null, name text not null, brand text not null, seller text not null,
        price_kopecks integer not null check(price_kopecks >= 0),
        price_date text not null, region text not null, source text not null,
        observed_at text not null, url text not null,
        unique(sku, source, price_date, region, price_kopecks)
      );
      create index if not exists observation_lookup on observations(sku, price_date, observed_at);
      create table if not exists provider_guard(provider text primary key, next_at real not null);
    """)
    return db


def ingest(db, rows, source, date, region, seen=None):
    seen = set() if seen is None else seen
    count, errors = 0, []
    for i, row in enumerate(rows, 1):
        try:
            item = normalize(row, source, date, region)
            if item[0] in seen:
                continue
            seen.add(item[0])
            cursor = db.execute("insert or ignore into observations values(?,?,?,?,?,?,?,?,?,?)", item)
            count += cursor.rowcount
        except CatalogError as exc:
            errors.append({"row": i, "message": str(exc)})
    db.commit()
    return count, errors


def read_rows(path):
    if path.stat().st_size > MAX_FILE:
        raise CatalogError("Input file exceeds 32 MiB")
    if path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as stream:
            sample = stream.read(4096)
            stream.seek(0)
            dialect = csv.Sniffer().sniff(sample, delimiters=",;\t")
            return list(csv.DictReader(stream, dialect=dialect))
    with path.open(encoding="utf-8-sig") as stream:
        return extract_rows(json.load(stream))


def extract_rows(payload):
    rows = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        raise CatalogError("Unsupported response schema: expected array or data array")
    return rows


def proxy_list(path):
    if not path:
        return [None]
    p = Path(path)
    if os.name == "posix" and p.stat().st_mode & 0o077:
        raise CatalogError("Proxy file must be private: chmod 600")
    values = []
    for line in p.read_text(encoding="utf-8").splitlines():
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        try:
            u = urlsplit(value)
            if u.scheme not in ("http", "https", "socks5", "socks5h") or not u.hostname or not u.port or u.path not in ("", "/") or u.query or u.fragment:
                raise ValueError()
        except ValueError:
            raise CatalogError("Invalid proxy URL (credentials omitted)") from None
        values.append(value)
    if not 1 <= len(values) <= 100:
        raise CatalogError("Proxy list needs 1–100 entries")
    return list(dict.fromkeys(values))


def quote(value):
    if any(ord(c) < 32 or ord(c) > 126 for c in value):
        raise CatalogError("Credential or URL contains unsupported characters; percent-encode it")
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def request_category(token, category, d1, d2, start, end, proxy, timeout=45):
    # Credentials are sent to curl over stdin, never in argv, stdout or exceptions.
    url = API + "?" + urlencode({"d1": d1, "d2": d2, "path": category})
    body = json.dumps({"startRow": start, "endRow": end, "filterModel": {},
                       "sortModel": [{"colId": "revenue", "sort": "desc"}]}, separators=(",", ":"))
    config = "\n".join(("url = " + quote(url), "header = " + quote("X-Mpstats-TOKEN: " + token),
                       "header = " + quote("Content-Type: application/json"),
                       "data = " + quote(body), "proxy = " + quote(proxy or ""), 'noproxy = ""' if proxy else 'noproxy = "*"')) + "\n"
    try:
        res = subprocess.run(["curl", "--disable", "--config", "-", "--silent", "--show-error",
                              "--proto", "=https", "--max-time", str(timeout), "--max-filesize", str(MAX_FILE),
                              "--write-out", "\n%{http_code}\n%{http_connect}\n%header{retry-after}"],
                             input=config.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             timeout=timeout+5, check=False)
    except subprocess.TimeoutExpired:
        if proxy:
            raise ProxyError("Proxy timeout") from None
        raise CatalogError("Transport timeout") from None
    except OSError:
        raise CatalogError("Transport error or curl unavailable") from None
    # curl reports a rejected HTTPS tunnel separately from the API response.
    if proxy and res.returncode in (5, 7, 28, 52, 55, 56, 97):
        raise ProxyError("Proxy connection failed")
    if res.returncode:
        raise CatalogError("Transport error (credentials omitted)")
    try:
        raw, code, tunnel, retry = res.stdout.rsplit(b"\n", 3)
        status = int(code)
        connect_status = int(tunnel)
    except (ValueError, TypeError):
        raise CatalogError("Invalid transport response") from None
    if proxy and (connect_status >= 400 or status == 407):
        raise ProxyError("Proxy rejected connection")
    try:
        payload = json.loads(raw) if status == 200 else None
    except (ValueError, UnicodeError):
        raise CatalogError("Provider returned invalid JSON") from None
    return status, retry.decode("ascii", errors="ignore"), payload


def retry_seconds(value, fallback):
    value = value.strip()
    if value.isdecimal() and len(value) <= 10:
        return int(value)
    try:
        until = parsedate_to_datetime(value)
        if until.tzinfo is not None:
            return max(0, until.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError, OSError):
        pass
    return fallback


def guarded_request(db, delay, call):
    # The shared database serializes requests across all configured transport routes.
    db.execute("begin immediate")
    try:
        row = db.execute("select next_at from provider_guard where provider='mpstats'").fetchone()
        remaining = row[0] - time.time() if row else 0
        if remaining > delay + 1:
            raise CatalogError("Provider cooldown active; retry later")
        if remaining > 0:
            time.sleep(remaining)
        try:
            status, retry, payload = call()
        except ProxyError:
            # Record the interval even when the route failed.
            status, retry, payload = 0, "", None
        pause = delay
        if status == 429:
            pause = max(delay, retry_seconds(retry, 600))
        elif status == 202:
            pause = max(delay, retry_seconds(retry, 60))
        db.execute("insert into provider_guard values('mpstats',?) on conflict(provider) do update set next_at=excluded.next_at", (time.time()+pause,))
        db.commit()
        return status, payload, pause
    except Exception:
        db.rollback()
        raise


def fetch(db, args, request=request_category):
    token = os.environ.get("MPSTATS_TOKEN", "").strip()
    if not token:
        raise CatalogError("Set MPSTATS_TOKEN in your private environment")
    d1, d2 = date_value(args.start), date_value(args.end)
    if d1 > d2 or d2 > dt.date.today().isoformat():
        raise CatalogError("Invalid report date range")
    if not 1 <= args.pages <= 50 or not 1 <= args.page_size <= 100 or not math.isfinite(args.delay) or not 2 <= args.delay <= 3600:
        raise CatalogError("pages 1–50, page-size 1–100, delay 2–3600 seconds")
    proxies = proxy_list(args.proxy_file)
    seen, errors = set(), []
    count, pages, stop = 0, 0, "completed"
    route = 0
    for page in range(args.pages):
        try:
            start = page * args.page_size
            for attempt in range(len(proxies)):
                proxy = proxies[route]
                route = (route + 1) % len(proxies)
                status, payload, pause = guarded_request(db, args.delay, lambda: request(
                    token, args.category, d1, d2, start, start + args.page_size, proxy))
                if status not in (0, 429) or attempt + 1 == len(proxies):
                    break
                if status == 429:
                    # Wait outside the SQLite transaction, then recheck the shared guard.
                    time.sleep(pause)
            if status != 200:
                stop = "provider_error" if status else "error"
                message = f"HTTP {status}" if status else "Proxy connection failed"
                errors.append({"page": page+1, "message": message, "attempts": attempt+1})
                break
            rows = extract_rows(payload)
            if not rows:
                stop = "empty"
                break
            before = len(seen)
            n, errs = ingest(db, rows, "mpstats", d2, args.region, seen)
            count += n
            pages += 1
            errors.extend({"page": page+1, **item} for item in errs)
            if len(seen) == before:
                stop = "repeated_or_invalid"
                break
            if len(rows) < args.page_size:
                stop = "end"
                break
        except CatalogError as exc:
            stop = "error"
            errors.append({"page": page+1, "message": str(exc)})
            break
    return {"stored": count, "pages": pages, "stop_reason": stop, "errors": errors}


def search(db, query="", minimum=None, maximum=None, history=False, sku=None):
    rows = db.execute("select * from observations order by price_date desc, observed_at desc").fetchall()
    result, seen = [], set()
    for row in rows:
        key = (row["sku"], row["source"], row["region"])
        if not history and key in seen:
            continue
        seen.add(key)
        if sku and row["sku"] != sku:
            continue
        if query.casefold() not in " ".join(str(row[k]) for k in ("sku", "name", "brand", "seller")).casefold():
            continue
        if minimum is not None and row["price_kopecks"] < minimum:
            continue
        if maximum is not None and row["price_kopecks"] > maximum:
            continue
        item = dict(row)
        cents = item.pop("price_kopecks")
        item["price_rub"] = f"{cents // 100}.{cents % 100:02d}"
        result.append(item)
    return result


def output(rows, fmt, file):
    if fmt == "json":
        text = json.dumps(rows, ensure_ascii=False, indent=2)
        if file:
            Path(file).write_text(text+"\n", encoding="utf-8")
        else:
            print(text)
    else:
        handle = open(file, "w", encoding="utf-8-sig", newline="") if file else sys.stdout
        try:
            writer = csv.DictWriter(handle, fieldnames=FIELDS)
            writer.writeheader()
            for item in rows:
                writer.writerow({k: "'" + v if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r") else v for k,v in item.items()})
        finally:
            if file:
                handle.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description="Authorized WB catalog and competitor price history")
    parser.add_argument("--db", default="catalog.sqlite3")
    commands = parser.add_subparsers(dest="command", required=True)
    imp = commands.add_parser("import", help="Import your authorized JSON/CSV export")
    imp.add_argument("file", type=Path)
    imp.add_argument("--date", required=True)
    imp.add_argument("--region", default="unspecified")
    f = commands.add_parser("fetch", help="MPSTATS category report (requires API entitlement)")
    f.add_argument("--category", required=True)
    f.add_argument("--start", required=True)
    f.add_argument("--end", required=True)
    f.add_argument("--region", default="provider-unspecified")
    f.add_argument("--pages", type=int, default=1)
    f.add_argument("--page-size", type=int, default=100)
    f.add_argument("--delay", type=float, default=3)
    f.add_argument("--proxy-file", default=os.environ.get("WB_PROXY_FILE"))
    for name in ("search", "history"):
        p = commands.add_parser(name)
        p.add_argument("query", nargs="?", default="")
        p.add_argument("--sku", type=int)
        p.add_argument("--min-price", type=money_arg)
        p.add_argument("--max-price", type=money_arg)
        p.add_argument("--format", choices=("json","csv"), default="json")
        p.add_argument("--output")
    a = parser.parse_args(argv)
    try:
        with connect(a.db) as db:
            if a.command == "import":
                n, errors = ingest(db, read_rows(a.file), "import", date_value(a.date), a.region)
                report = {"stored": n, "errors": errors}
            elif a.command == "fetch":
                report = fetch(db, a)
            else:
                output(search(db, a.query, a.min_price, a.max_price, a.command=="history", a.sku), a.format, a.output)
                return 0
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return int(bool(report["errors"]))
    except (CatalogError, OSError, sqlite3.Error, ValueError, csv.Error):
        # Do not expose paths, credentials, or raw provider responses.
        error = sys.exc_info()[1]
        print(str(error) if isinstance(error, CatalogError) else "Input or database error", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
