from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_no_local_database_or_pandas_processing_backend():
    source = (ROOT / "main.py").read_text(encoding="utf-8").lower()
    assert "sqlite" not in source
    assert "pandas" not in source
    assert "databricks jobs" in source.lower()


def test_spark_job_contains_required_safety_guards():
    source = (ROOT / "databricks" / "01_process_run.py").read_text(encoding="utf-8").lower()
    assert "partitionby(*[q(c) for c in original_cols])" in source
    assert "iqr_outliers" in source
    assert "never impute" in source
    assert "outliers are flagged" in source


def test_uc_delta_tables_are_bootstrapped():
    source = (ROOT / "databricks" / "00_setup.py").read_text(encoding="utf-8").lower()
    for table in ["runs", "column_profiles", "issues", "decisions", "cleaned_rows", "quarantine_rows", "validation_reports", "audit_events"]:
        assert f'"{table}"' in source
    assert "using delta" in source


def test_exported_databricks_notebook_python_cells_compile():
    for name in ["00_setup.py", "01_process_run.py"]:
        path = ROOT / "databricks" / name
        code = [line for line in path.read_text(encoding="utf-8").splitlines()
                if not line.startswith("# MAGIC") and not line.startswith("# COMMAND")
                and not line.startswith("# Databricks notebook source")]
        compile("\n".join(code), name, "exec")


def test_preflight_expected_tables_match_setup_notebook():
    import re
    setup = (ROOT / "databricks" / "00_setup.py").read_text(encoding="utf-8")
    pre = (ROOT / "databricks" / "04_preflight.py").read_text(encoding="utf-8")
    for table, ddl in re.findall(r'^\s*"(\w+)":\s*"([^"]+)"', setup, flags=re.M):
        setup_cols = [c.strip().split()[0] for c in ddl.split(",")]
        block = re.search(rf'"{table}":\s*\[([^\]]+)\]', pre).group(1)
        pre_cols = re.findall(r'"(\w+)"', block)
        assert setup_cols == pre_cols, table
