# Databricks notebook source
# MAGIC %md
# MAGIC # AutoClean preflight check
# MAGIC Run this on **Serverless** compute BEFORE deploying the app. It tests, inside your own workspace, the things that cannot be verified from outside:
# MAGIC schema/volume access, the 8 Delta tables, Delta `INSERT/UPDATE/MERGE/DELETE`, the Spark functions the job uses, and (optionally) the grants of the app and job service principals.
# MAGIC It only creates and then drops a scratch table `_autoclean_preflight` and a scratch file in the volume.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "autoclean", "Schema")
dbutils.widgets.text("volume", "uploads", "Volume")
dbutils.widgets.text("app_principal", "", "App service principal APPLICATION ID (optional)")
dbutils.widgets.text("job_principal", "", "Job run-as principal APPLICATION ID (optional)")

# COMMAND ----------

import re
import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
volume = dbutils.widgets.get("volume").strip()
for ident in (catalog, schema, volume):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise ValueError(f"Invalid identifier: {ident}")

EXPECTED_TABLES = {
    "runs": ["run_id", "dataset_name", "input_path", "status", "job_run_id", "created_at", "completed_at", "row_count", "issue_count", "error_message"],
    "column_profiles": ["run_id", "column_name", "data_type", "non_null_count", "null_count", "null_share", "distinct_count", "sample_values", "profile_json"],
    "issues": ["run_id", "issue_id", "column_name", "issue_type", "severity", "affected_count", "affected_share", "suitability_score", "impact_score", "recommendation", "status", "explanation", "score_evidence"],
    "decisions": ["run_id", "issue_id", "action", "rationale", "updated_at"],
    "cleaned_rows": ["run_id", "row_number", "record_json", "created_at"],
    "quarantine_rows": ["run_id", "row_number", "record_json", "quarantine_reason", "created_at"],
    "validation_reports": ["run_id", "input_rows", "cleaned_rows", "quarantined_rows", "duplicate_rows_removed", "null_cells_before", "null_cells_after", "validation_json", "created_at"],
    "audit_events": ["event_id", "run_id", "event_type", "actor", "details", "created_at"],
}
results = []


def check(name, fn, fix="", warn_only=False):
    try:
        detail = fn()
        results.append((name, "PASS", str(detail or "OK"), ""))
    except Exception as exc:
        results.append((name, "WARN" if warn_only else "FAIL", f"{type(exc).__name__}: {exc}"[:400], fix))


def tbl(name):
    return f"`{catalog}`.`{schema}`.`{name}`"

# COMMAND ----------

check("Schema exists", lambda: spark.sql(f"DESCRIBE SCHEMA `{catalog}`.`{schema}`").count() and "found",
      "Run 00_setup.py (or choose a catalog/schema you own).")


def volume_test():
    base = f"/Volumes/{catalog}/{schema}/{volume}"
    path = f"{base}/.preflight_{uuid.uuid4().hex[:8]}.txt"
    with open(path, "w") as f:
        f.write("ok")
    with open(path) as f:
        assert f.read() == "ok"
    dbutils.fs.rm(path)
    return f"read/write/delete OK in {base}"


check("Volume read/write", volume_test, "Create the volume (00_setup.py) and make sure you have WRITE VOLUME on it.")


def tables_test():
    problems = []
    for name, cols in EXPECTED_TABLES.items():
        try:
            actual = spark.table(tbl(name)).columns
        except Exception as exc:
            problems.append(f"{name}: missing ({str(exc)[:60]})")
            continue
        if actual != cols:
            problems.append(f"{name}: columns differ (got {actual})")
    if problems:
        raise AssertionError("; ".join(problems))
    return f"all {len(EXPECTED_TABLES)} tables exist with the expected columns"


check("Delta tables and columns", tables_test, "Run 00_setup.py. If a table has old columns, drop it and run 00_setup.py again.")

# COMMAND ----------

scratch = tbl("_autoclean_preflight")


def delta_dml():
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    spark.sql(f"CREATE TABLE {scratch} (run_id STRING, v DOUBLE, status STRING) USING DELTA")
    spark.sql(f"INSERT INTO {scratch} VALUES ('a', 1.0, 'QUEUED'), ('b', 2.0, 'QUEUED')")
    spark.sql(f"UPDATE {scratch} SET status='RUNNING' WHERE run_id='a'")
    spark.sql(f"MERGE INTO {scratch} t USING (SELECT 'c' AS run_id, 3.0 AS v, 'NEW' AS status) s ON t.run_id=s.run_id "
              "WHEN MATCHED THEN UPDATE SET v=s.v WHEN NOT MATCHED THEN INSERT *")
    spark.sql(f"DELETE FROM {scratch} WHERE run_id='b'")
    rows = {r["run_id"]: r["status"] for r in spark.table(scratch).collect()}
    assert rows == {"a": "RUNNING", "c": "NEW"}, rows
    return "INSERT, UPDATE, MERGE and DELETE behave correctly"


check("Delta DML (INSERT/UPDATE/MERGE/DELETE)", delta_dml, "You need CREATE TABLE on the schema; managed tables in Unity Catalog are Delta by default.")
spark.sql(f"DROP TABLE IF EXISTS {scratch}")


def spark_functions():
    df = spark.createDataFrame([(" 12 ",), ("$5",), ("",), ("-3.5",)], "x string")
    parsed = [r[0] for r in df.select(F.expr("try_cast(trim(x) AS DOUBLE)")).collect()]
    assert parsed == [12.0, None, None, -3.5], parsed
    q = spark.range(1, 101).selectExpr("cast(id as double) v").approxQuantile("v", [0.25, 0.75], 0.001)
    assert 20 <= q[0] <= 30 and 70 <= q[1] <= 80, q
    w = Window.partitionBy("k").orderBy("id")
    d = spark.createDataFrame([("a", 1), ("a", 2), ("b", 3)], "k string, id int").withColumn("rn", F.row_number().over(w))
    assert d.where("rn = 1").count() == 2
    j = spark.createDataFrame([("a", "b")], "c1 string, c2 string").select(F.to_json(F.struct("c1", "c2"))).first()[0]
    assert j == '{"c1":"a","c2":"b"}', j
    return "try_cast, approxQuantile, row_number window and to_json(struct) work"


check("Spark functions used by the job", spark_functions, "Use Serverless compute (or DBR 12.2+).")

# COMMAND ----------

NEEDED = {"SELECT", "MODIFY", "ALL PRIVILEGES"}


def grants_for(principal, label):
    if not principal.strip():
        return
    p = principal.strip().replace("`", "")

    def run():
        missing = []
        for name in EXPECTED_TABLES:
            rows = spark.sql(f"SHOW GRANTS `{p}` ON TABLE {tbl(name)}").collect()
            have = {r["ActionType"].upper() for r in rows}
            if not (have & {"ALL PRIVILEGES"}) and not {"SELECT", "MODIFY"} <= have:
                missing.append(name)
        if missing:
            raise AssertionError("no direct SELECT+MODIFY on: " + ", ".join(missing))
        return f"direct SELECT+MODIFY on all {len(EXPECTED_TABLES)} tables"
    check(f"Grants for {label}", run,
          "Run 02_grant_permissions.sql with this application ID. (This check sees DIRECT table grants only; "
          "if you granted at schema level, ignore this warning.)", warn_only=True)


grants_for(dbutils.widgets.get("app_principal"), "app principal")
grants_for(dbutils.widgets.get("job_principal"), "job principal")

# COMMAND ----------

report = spark.createDataFrame(results, "check string, result string, detail string, fix string")
display(report)
failed = [r for r in results if r[1] == "FAIL"]
print(f"{sum(r[1]=='PASS' for r in results)} passed, {sum(r[1]=='WARN' for r in results)} warnings, {len(failed)} failed")
if failed:
    raise RuntimeError("Preflight failed: " + "; ".join(f"{r[0]} -> {r[3] or r[2]}" for r in failed))
