# Netflix SEC Data Pipeline

Pipeline that ingests Netflix 10-K / 10-Q filings from SEC EDGAR, parses the XBRL
facts, and loads them into Microsoft SQL Server as a time-series fact table. The goal
is quarterly revenue analysis and forecasting from authoritative filings.

## Status

| Stage | State |
|---|---|
| EDGAR ingestion (`src/sec_fetch.py`) | Working: resolves CIK, downloads the XBRL instance |
| XBRL parsing (`src/xbrl_parse.py`) | Working: numeric US-GAAP facts joined to contexts |
| SQL Server load (`src/sql_load.py`) | Working: idempotent via a unique index |
| Quarterly derivation (Q4 = FY - 9M YTD), restatement handling | Not started |
| Exploratory analysis, forecasting | Not started |
| Tableau dashboard | Not started |

## Architecture

SEC EDGAR filings
→ Python ingestion & XBRL parsing
→ SQL Server (`analytics.financial_facts`)
→ analysis and forecasting (planned)
→ Tableau (planned)

## Repository Structure

```text
src/        Pipeline code (ingest, parse, load, entrypoint)
sql/        SQL Server schema
tests/      pytest suite with a small XBRL fixture
data/       Created at runtime (data/raw/ is git-ignored)
```

## Setup

Python 3.9+, plus the Microsoft ODBC Driver for SQL Server if you load to a database.

```bash
python -m venv .venv
.venv/Scripts/activate            # Windows; use source .venv/bin/activate elsewhere
pip install -r requirements-dev.txt
```

Create a `.env` file in the repo root (it is git-ignored):

```text
# SEC requires a descriptive User-Agent with a contact address
SEC_USER_AGENT=Your Name PortfolioProject (you@example.com)

# Only needed for --load
SQL_CONNECTION_STRING=DRIVER={ODBC Driver 18 for SQL Server};SERVER=localhost;DATABASE=NetflixSecAnalytics;Trusted_Connection=yes;TrustServerCertificate=yes
```

## Run

```bash
# 1. Create the database, schema and table (once)
#    run sql/01_create_schema.sql in SSMS or sqlcmd

# 2. Download and parse the latest filing, print a sample
python src/run_pipeline.py

# 3. Same, and insert into SQL Server (re-running is safe: duplicates are skipped)
python src/run_pipeline.py --limit 4 --load
```

## Tests

```bash
python -m pytest
```
