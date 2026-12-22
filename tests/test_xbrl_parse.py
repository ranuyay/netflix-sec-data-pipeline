from pathlib import Path

from xbrl_parse import build_financial_fact_rows, parse_units

FIXTURE = Path(__file__).parent / "fixtures" / "sample_instance.xml"


def test_rows_join_context_and_skip_non_numeric_and_orphans():
    rows = build_financial_fact_rows(FIXTURE)

    assert {r["concept"] for r in rows} == {
        "Revenues",
        "Assets",
        "EarningsPerShareBasic",
    }


def test_duration_and_instant_periods():
    rows = {r["concept"]: r for r in build_financial_fact_rows(FIXTURE)}

    rev = rows["Revenues"]
    assert rev["period_type"] == "duration"
    assert (rev["period_start"], rev["period_end"]) == ("2025-10-01", "2025-12-31")
    assert rev["entity_cik"] == "0001065280"
    assert rev["unit"] == "usd"
    assert rev["decimals"] == "-6"

    assets = rows["Assets"]
    assert assets["period_type"] == "instant"
    assert assets["period_start"] is None
    assert assets["period_end"] == "2025-12-31"


def test_units_include_divide_measures():
    units = {u["unit_id"]: u["measures"] for u in parse_units(FIXTURE)}

    assert units["usd"] == ["iso4217:USD"]
    assert units["usd-per-share"] == ["iso4217:USD", "xbrli:shares"]
