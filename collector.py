#!/usr/bin/env python3
"""RAJ MODS WinGo 30S Lifetime Data Collector"""

import csv
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

API_BASE = os.getenv(
    "WINGO_API_URL",
    "https://sky-predictor-1012593186417.asia-southeast1.run.app/api/wingo-history-30s-1000",
)

DB_PATH = Path(os.getenv("DB_PATH", "data/wingo30s.sqlite3"))
CSV_PATH = Path(os.getenv("CSV_PATH", "data/wingo30s_all.csv"))

MAX_PAGES = int(os.getenv("MAX_PAGES_PER_RUN", "100"))
EMPTY_PAGE_STOP = int(os.getenv("EMPTY_PAGE_STOP", "3"))
TIMEOUT = int(os.getenv("HTTP_TIMEOUT", "20"))

# Browser-like headers: some lottery gateways reject bare GitHub Actions requests.
# The Referer is the 91appt WinGo page used for this collector.
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Linux; Android 12; Mobile) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Mobile Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-IN,en;q=0.9",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Referer": "https://91appt.com/",
    "Origin": "https://91appt.com",
}


def find_list(obj):
    if isinstance(obj, list):
        return obj

    if isinstance(obj, dict):
        for key in ("list", "records", "items", "history", "data"):
            value = obj.get(key)

            if isinstance(value, list):
                return value

            if isinstance(value, dict):
                found = find_list(value)
                if found is not None:
                    return found

        for key in ("result", "response"):
            if key in obj:
                found = find_list(obj[key])
                if found is not None:
                    return found

    return None


def first_value(row, keys):
    for key in keys:
        value = row.get(key)

        if value is not None and str(value).strip():
            return str(value).strip()

    return None


def normalize_row(row):
    if not isinstance(row, dict):
        return None

    period = first_value(row, (
        "issueNumber", "issue_no", "issueNo",
        "period", "issue", "drawIssue",
        "lotteryNo", "expect", "期号"
    ))

    number_text = first_value(row, (
        "number", "winningNumber", "winNumber",
        "result", "openNumber", "open_num",
        "lotteryResult", "开奖号码"
    ))

    if not period or number_text is None:
        return None

    digits = [c for c in number_text if c.isdigit()]

    if not digits:
        return None

    number = int(digits[-1])

    if not 0 <= number <= 9:
        return None

    raw_time = first_value(row, (
        "openTime", "drawTime", "time",
        "createdAt", "date", "timestamp"
    ))

    return {
        "period": period,
        "number": number,
        "size": "BIG" if number >= 5 else "SMALL",
        "raw_time": raw_time or "",
        "raw_json": json.dumps(
            row, ensure_ascii=False, separators=(",", ":")
        ),
    }


def get_page(session, page_no):
    params = {
        "pageNo": page_no,
        "ts": int(time.time() * 1000)
    }

    response = session.get(
        API_BASE,
        params=params,
        headers=HEADERS,
        timeout=TIMEOUT
    )

    if response.status_code == 403:
        body = (response.text or "")[:500].replace("\\n", " ")
        raise RuntimeError(
            "API blocked this GitHub Actions request (HTTP 403). "
            "This is source-server access protection, not a GitHub workflow "
            f"permission issue. Response preview: {body}"
        )

    response.raise_for_status()

    try:
        payload = response.json()
    except ValueError as exc:
        raise RuntimeError(
            f"API returned non-JSON on page {page_no}"
        ) from exc

    rows = find_list(payload)

    if rows is None:
        raise RuntimeError(
            "Could not find result list in API response."
        )

    actual_page = None

    if isinstance(payload, dict):
        parents = [payload]

        if isinstance(payload.get("data"), dict):
            parents.append(payload["data"])

        for parent in parents:
            if parent.get("pageNo") is not None:
                actual_page = str(parent["pageNo"])
                break

    return payload, rows, actual_page, response.url


def init_db(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS results (
            period TEXT PRIMARY KEY,
            number INTEGER NOT NULL,
            size TEXT NOT NULL,
            raw_time TEXT NOT NULL DEFAULT '',
            first_seen_utc TEXT NOT NULL,
            raw_json TEXT NOT NULL
        )
    """)

    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_results_period
        ON results(period)
    """)

    conn.commit()


def export_csv(conn):
    CSV_PATH.parent.mkdir(parents=True, exist_ok=True)

    rows = conn.execute("""
        SELECT period, number, size, raw_time, first_seen_utc
        FROM results
        ORDER BY period ASC
    """).fetchall()

    temp = CSV_PATH.with_suffix(CSV_PATH.suffix + ".tmp")

    with temp.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)

        writer.writerow([
            "period",
            "number",
            "size",
            "source_time",
            "first_seen_utc"
        ])

        writer.writerows(rows)

    temp.replace(CSV_PATH)

    return len(rows)


def main():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    session = requests.Session()

    added_total = 0
    duplicate_total = 0
    empty_pages = 0
    seen_page_signatures = set()
    pages_fetched = 0

    try:
        for page_no in range(1, MAX_PAGES + 1):

            payload, rows, actual_page, request_url = get_page(
                session, page_no
            )

            pages_fetched += 1

            normalized = [
                normalize_row(row) for row in rows
            ]

            normalized = [
                item for item in normalized if item is not None
            ]

            signature = tuple(sorted(
                item["period"] for item in normalized
            ))

            if signature and signature in seen_page_signatures:
                print(
                    f"Page {page_no}: repeated page content."
                )

                empty_pages += 1

                if empty_pages >= EMPTY_PAGE_STOP:
                    break

                continue

            if signature:
                seen_page_signatures.add(signature)

            page_added = 0

            now = datetime.now(timezone.utc).isoformat()

            for item in normalized:

                cur = conn.execute("""
                    INSERT OR IGNORE INTO results
                    (
                        period,
                        number,
                        size,
                        raw_time,
                        first_seen_utc,
                        raw_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    item["period"],
                    item["number"],
                    item["size"],
                    item["raw_time"],
                    now,
                    item["raw_json"]
                ))

                if cur.rowcount == 1:
                    page_added += 1
                else:
                    duplicate_total += 1

            conn.commit()

            added_total += page_added

            print(
                f"Page requested={page_no}, "
                f"API pageNo={actual_page or 'unknown'}, "
                f"rows={len(normalized)}, "
                f"new={page_added}, "
                f"url={request_url}"
            )

            if page_added == 0:
                empty_pages += 1
            else:
                empty_pages = 0

            if empty_pages >= EMPTY_PAGE_STOP:
                print(
                    "Stopping: consecutive pages had no new records."
                )
                break

            time.sleep(0.35)

    except requests.RequestException as exc:
        print(f"Network/API error: {exc}", file=sys.stderr)
        raise
    except RuntimeError as exc:
        print(f"Collector stopped: {exc}", file=sys.stderr)
        raise

    finally:
        total = export_csv(conn)
        conn.close()

    print(
        f"COMPLETE: pages={pages_fetched}, "
        f"newly_added={added_total}, "
        f"duplicates_skipped={duplicate_total}, "
        f"lifetime_total={total}"
    )


if __name__ == "__main__":
    main()
