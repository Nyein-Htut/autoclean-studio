"""Runs the notebook's detection/cleaning functions on a LOCAL SparkSession against the sample CSV.

This proves the logic, not the Databricks deployment. Skipped when pyspark/Java are unavailable.
"""
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
ROOT = Path(__file__).resolve().parents[1]
SAMPLE = str(ROOT / "sample_data" / "sample_financial_transactions.csv")


def _load_logic():
    src = (ROOT / "databricks" / "01_process_run.py").read_text(encoding="utf-8")
    block = src.split("# --- AUTOCLEAN_LOGIC_START", 1)[1].split("# --- AUTOCLEAN_LOGIC_END", 1)[0]
    block = block.split("\n", 1)[1]
    ns = {}
    exec(compile(block, "01_process_run.py[logic]", "exec"), ns)
    return ns


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    try:
        s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    except Exception as exc:  # no Java
        pytest.skip(f"Spark unavailable: {exc}")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def prepared(spark):
    L = _load_logic()
    raw = L["read_csv_as_text"](spark, SAMPLE)
    cols = list(raw.columns)
    raw = L["with_row_ids"](raw)
    profiles, issues = L["profile_and_detect"](raw, cols, "11111111-1111-1111-1111-111111111111")
    return L, raw, cols, profiles, issues


def _by_type(issues):
    out = {}
    for i in issues:
        out.setdefault(i[3], []).append(i)
    return out


def test_amount_is_numeric_despite_blank_cell(prepared):
    _, _, _, profiles, _ = prepared
    types = {p[1]: p[2] for p in profiles}
    assert types["amount"] == "numeric"          # inferSchema would have made this a string


def test_sample_issues_match_ground_truth(prepared):
    _, _, _, _, issues = prepared
    t = _by_type(issues)
    assert t["EXACT_DUPLICATES"][0][5] == 1
    assert t["MISSING_VALUES"][0][2] == "amount" and t["MISSING_VALUES"][0][5] == 1
    # TXN-1012 (5,000,000) is the planted outlier; TXN-1008 (61,000) also sits outside the Tukey fences.
    assert t["IQR_OUTLIERS"][0][2] == "amount" and t["IQR_OUTLIERS"][0][5] == 2
    assert t["NEGATIVE_FINANCIAL_VALUES"][0][5] == 1
    ws = {i[2]: i[5] for i in t["WHITESPACE_VARIANTS"]}
    assert ws == {"transaction_type": 1}          # the blank " " amount is "missing", not "whitespace"


def test_issue_ids_are_deterministic(prepared, spark):
    L, raw, cols, _, issues = prepared
    again = L["profile_and_detect"](raw, cols, "11111111-1111-1111-1111-111111111111")[1]
    assert sorted(i[1] for i in issues) == sorted(i[1] for i in again)


def test_nothing_changes_without_approval(prepared):
    L, raw, cols, _, issues = prepared
    rows = [dict(zip(["run_id", "issue_id", "column_name", "issue_type"], i[:4])) for i in issues]
    cleaned, quarantine, report = L["apply_decisions"](raw, cols, rows, {})
    assert cleaned.count() == raw.count() and quarantine.count() == 0
    assert report["exact_duplicate_rows_removed"] == 0


def test_approved_actions_are_applied(prepared):
    L, raw, cols, _, issues = prepared
    rows = [dict(zip(["run_id", "issue_id", "column_name", "issue_type"], i[:4])) for i in issues]
    decisions = {}
    for r in rows:
        if r["issue_type"] in ("EXACT_DUPLICATES", "WHITESPACE_VARIANTS"):
            decisions[r["issue_id"]] = "approve"
        if r["issue_type"] == "MISSING_VALUES":
            decisions[r["issue_id"]] = "quarantine"
    cleaned, quarantine, report = L["apply_decisions"](raw, cols, rows, decisions)
    assert report["exact_duplicate_rows_removed"] == 1
    assert quarantine.count() == 1                           # TXN-1011 (blank amount)
    assert cleaned.count() == raw.count() - 1 - 1
    types = {r["transaction_type"] for r in cleaned.collect()}
    assert " Send_Money " not in types and "Send_Money" in types
    # outliers and negatives are still present: never deleted
    amounts = [r["amount"] for r in cleaned.collect()]
    assert "5000000" in amounts and "-2500" in amounts
