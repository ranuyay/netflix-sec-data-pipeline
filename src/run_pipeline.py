"""
Pipeline entrypoint.

Stages:
1. SEC ingestion
2. XBRL parsing
3. Load into SQL Server (only with --load)

Usage (from the repo root):
    python src/run_pipeline.py [--limit N] [--load]
"""

import argparse
import logging
import os

from dotenv import load_dotenv

from sec_fetch import ingest_netflix_raw
from sql_load import load_financial_facts
from xbrl_parse import build_financial_fact_rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=1, help="number of filings")
    parser.add_argument(
        "--load",
        action="store_true",
        help="insert parsed facts into SQL Server (needs SQL_CONNECTION_STRING)",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_dotenv()

    conn_str = os.getenv("SQL_CONNECTION_STRING", "").strip()
    if args.load and not conn_str:
        raise SystemExit("--load needs SQL_CONNECTION_STRING (see .env.example)")

    # 1. Ingest the most recent Netflix filing(s)
    raw_filings = ingest_netflix_raw(limit=args.limit)

    for raw in raw_filings:
        f = raw.filing

        if raw.instance_xml is None:
            print(f"No XBRL instance found for {f.accession}, skipping")
            continue

        # 2. Parse XBRL into structured rows
        rows = build_financial_fact_rows(raw.instance_xml)

        # The instance document does not carry filing metadata; add it here.
        for row in rows:
            row["accession_number"] = f.accession
            row["filing_type"] = f.form
            row["filing_date"] = f.filing_date

        print(f"{f.accession}: parsed {len(rows)} financial fact rows")
        for row in rows[:5]:
            print(row)

        # 3. Persist
        if args.load:
            inserted = load_financial_facts(rows, conn_str)
            print(f"{f.accession}: inserted {inserted} rows")


if __name__ == "__main__":
    main()
