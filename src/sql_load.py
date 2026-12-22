"""
SQL Server loader for SEC XBRL financial facts.

Responsibilities:
- Accept parsed financial fact rows
- Insert into analytics.financial_facts
- Enforce idempotency via database constraints
"""

import logging
from decimal import Decimal
from typing import Iterable

import pyodbc

log = logging.getLogger(__name__)

# SQL Server error numbers for unique index / unique constraint violations.
# A NOT NULL violation (515) also surfaces as pyodbc.IntegrityError, so the
# error number has to be checked before a row is treated as a duplicate.
_DUPLICATE_KEY_ERRORS = ("(2601)", "(2627)")

# Row keys that map to NOT NULL columns in analytics.financial_facts.
_REQUIRED_KEYS = (
    "entity_cik",
    "accession_number",
    "filing_type",
    "filing_date",
    "concept",
    "period_end",
    "period_type",
    "context_id",
)


def _is_duplicate_key_error(exc: pyodbc.IntegrityError) -> bool:
    message = " ".join(str(a) for a in exc.args)
    return any(code in message for code in _DUPLICATE_KEY_ERRORS)


def _validate(row: dict) -> None:
    missing = [k for k in _REQUIRED_KEYS if row.get(k) in (None, "")]
    if missing:
        raise ValueError(
            f"Row is missing required fields {missing}: "
            f"concept={row.get('concept')!r} context_id={row.get('context_id')!r}"
        )


def load_financial_facts(
    rows: Iterable[dict],
    connection_string: str,
) -> int:
    """
    Load financial fact rows into SQL Server.

    Each row needs the keys produced by xbrl_parse.build_financial_fact_rows
    plus accession_number, filing_type and filing_date. Rows that already
    exist (unique index ux_financial_facts_nodup) are skipped and counted in
    the log. Any other database error is raised.

    Returns number of rows successfully inserted.
    """

    insert_sql = """
        INSERT INTO analytics.financial_facts (
            cik,
            accession_number,
            filing_type,
            filing_date,
            concept_namespace,
            concept_name,
            value,
            unit,
            period_start,
            period_end,
            period_type,
            context_id
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """

    inserted = 0
    duplicates = 0

    with pyodbc.connect(connection_string) as conn:
        cursor = conn.cursor()

        for row in rows:
            _validate(row)

            try:
                cursor.execute(
                    insert_sql,
                    row["entity_cik"],
                    row["accession_number"],
                    row["filing_type"],
                    row["filing_date"],
                    "us-gaap",
                    row["concept"],
                    Decimal(row["value"]) if row.get("value") is not None else None,
                    row.get("unit"),
                    row.get("period_start"),
                    row["period_end"],
                    row["period_type"],
                    row["context_id"],
                )
                inserted += 1
            except pyodbc.IntegrityError as exc:
                if not _is_duplicate_key_error(exc):
                    raise
                duplicates += 1

        conn.commit()

    log.info("Loaded %d rows, skipped %d duplicates", inserted, duplicates)
    return inserted
