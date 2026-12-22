import pyodbc
import pytest

import sql_load


class FakeCursor:
    def __init__(self, errors):
        self.errors = errors  # list of exceptions or None, consumed per execute
        self.calls = []

    def execute(self, sql, *params):
        self.calls.append(params)
        err = self.errors.pop(0) if self.errors else None
        if err:
            raise err


class FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed = True


def _row(**over):
    row = {
        "entity_cik": "0001065280",
        "accession_number": "0001065280-26-000034",
        "filing_type": "10-K",
        "filing_date": "2026-01-27",
        "concept": "Revenues",
        "value": "12000000000",
        "unit": "usd",
        "period_start": "2025-10-01",
        "period_end": "2025-12-31",
        "period_type": "duration",
        "context_id": "c-1",
    }
    row.update(over)
    return row


def _patch(monkeypatch, errors):
    cursor = FakeCursor(errors)
    conn = FakeConn(cursor)
    monkeypatch.setattr(sql_load.pyodbc, "connect", lambda cs: conn)
    return cursor, conn


def test_inserts_and_commits(monkeypatch):
    cursor, conn = _patch(monkeypatch, [])

    assert sql_load.load_financial_facts([_row(), _row(context_id="c-2")], "cs") == 2
    assert conn.committed
    assert cursor.calls[0][1] == "0001065280-26-000034"


def test_duplicate_key_is_skipped(monkeypatch):
    dup = pyodbc.IntegrityError(
        "23000",
        "[23000] [SQL Server]Cannot insert duplicate key row ... (2601) (SQLExecDirectW)",
    )
    _, conn = _patch(monkeypatch, [None, dup, None])

    rows = [_row(context_id="a"), _row(context_id="b"), _row(context_id="c")]

    assert sql_load.load_financial_facts(rows, "cs") == 2
    assert conn.committed


def test_not_null_violation_is_not_treated_as_duplicate(monkeypatch):
    not_null = pyodbc.IntegrityError(
        "23000",
        "[23000] [SQL Server]Cannot insert the value NULL into column ... (515) (SQLExecDirectW)",
    )
    _patch(monkeypatch, [not_null])

    with pytest.raises(pyodbc.IntegrityError):
        sql_load.load_financial_facts([_row()], "cs")


def test_missing_filing_metadata_raises_before_insert(monkeypatch):
    cursor, _ = _patch(monkeypatch, [])
    row = _row()
    del row["accession_number"]

    with pytest.raises(ValueError, match="accession_number"):
        sql_load.load_financial_facts([row], "cs")
    assert cursor.calls == []
