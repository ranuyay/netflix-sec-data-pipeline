from sec_fetch import list_recent_filings, pick_xbrl_files


def _index(*names):
    return {"directory": {"item": [{"name": n, "type": "file"} for n in names]}}


def test_picks_htm_instance_over_filing_summary():
    idx = _index(
        "FilingSummary.xml",
        "nflx-20251231_cal.xml",
        "nflx-20251231_htm.xml",
        "nflx-20251231_lab.xml",
        "Financial_Report.xlsx",
        "0001065280-26-000034-xbrl.zip",
    )

    instance, zip_name = pick_xbrl_files(idx)

    assert instance == "nflx-20251231_htm.xml"
    assert zip_name == "0001065280-26-000034-xbrl.zip"


def test_returns_none_when_no_instance():
    assert pick_xbrl_files(_index("FilingSummary.xml", "a.htm")) == (None, None)


def test_list_recent_filings_filters_sorts_and_limits():
    subs = {
        "cik": "1065280",
        "filings": {
            "recent": {
                "form": ["8-K", "10-Q", "10-K", "10-Q"],
                "accessionNumber": ["a-1", "0001-26-000001", "0001-26-000002", "0001-25-000009"],
                "filingDate": ["2026-02-01", "2025-10-20", "2026-01-27", "2025-07-18"],
                "primaryDocument": ["x.htm", "q3.htm", "k.htm", "q2.htm"],
            }
        },
    }

    filings = list_recent_filings(subs, limit=2)

    assert [f.form for f in filings] == ["10-K", "10-Q"]
    assert filings[0].accession == "0001-26-000002"
    assert filings[0].accession_nodashes == "000126000002"
    assert filings[0].cik == "0001065280"
