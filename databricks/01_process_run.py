# Databricks notebook source
# MAGIC %md
# MAGIC # AutoClean Studio — PySpark processing job
# MAGIC Job parameters: `run_id`, `input_path`, `catalog`, `schema`, `execute_cleaning` (optional, default `false`).
# MAGIC
# MAGIC * **Profile phase** (`execute_cleaning=false`): read the immutable CSV, profile columns, detect issues, score them. Nothing is changed.
# MAGIC * **Execute phase** (`execute_cleaning=true`): re-read the CSV and apply ONLY the actions a human approved in the `decisions` table. Profiling is NOT repeated, so issue ids stay stable.
# MAGIC
# MAGIC No tree-based algorithms are used. Outliers are flagged, never deleted. Values are never imputed.

# COMMAND ----------

dbutils.widgets.text("run_id", "", "Run ID")
dbutils.widgets.text("input_path", "", "Unity Catalog Volume CSV path")
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "autoclean", "Schema")
dbutils.widgets.text("execute_cleaning", "false", "Execute approved cleaning")

# COMMAND ----------

# --- AUTOCLEAN_LOGIC_START (pure Spark functions; unit-tested on a local SparkSession) ---
import json
import re
import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

PROTECTED_WORDS = {"id", "amount", "date", "time", "timestamp", "transaction", "account", "customer",
                   "reference", "balance", "price", "salary", "gender", "age"}
IDENTIFIER_WORDS = {"id", "uuid", "key", "code", "reference", "account"}
MONEY_WORDS = {"amount", "balance", "price"}
NUMERIC_SHARE_THRESHOLD = 0.9   # a column is numeric if >= 90% of its non-blank values parse as numbers
IQR_MULTIPLIER = 1.5            # Tukey fences


def words(name):
    """Whole words of a column name: 'amount_paid' -> {'amount','paid'} (so 'paid' never matches 'id')."""
    spaced = re.sub(r"(?<=[a-z])(?=[A-Z])", "_", str(name))
    return {w for w in re.split(r"[^a-z0-9]+", spaced.lower()) if w}


def is_protected(name):
    return bool(words(name) & PROTECTED_WORDS)


def q(name):
    """Backtick-quote a column name for Spark expressions."""
    return "`" + str(name).replace("`", "``") + "`"


def read_csv_as_text(spark, path):
    """Read every column as TEXT. Letting Spark infer types is unsafe: one blank or dirty cell
    turns a whole numeric column into a string and silently disables numeric checks."""
    return spark.read.option("header", True).option("inferSchema", False).csv(path)


def with_row_ids(df):
    return df.withColumn("_ac_row_id",
                         F.row_number().over(Window.orderBy(F.monotonically_increasing_id())).cast("long"))


def issue_id(run_id, column, issue_type):
    # Deterministic: re-running the profile for the same run produces the same ids.
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}|{column}|{issue_type}"))


def _factors(issue_type, protected):
    table = {
        "EXACT_DUPLICATES":          {"T": 95, "R": 90, "S": 95, "B": 90, "F": 55, "E": 35},
        "WHITESPACE_VARIANTS":       {"T": 98, "R": 95, "S": 95, "B": 95, "F": 35, "E": 15},
        "MISSING_VALUES":            {"T": 35, "R": 20 if protected else 55, "S": 30,
                                      "B": 10 if protected else 45, "F": 90 if protected else 45, "E": 85},
        "IQR_OUTLIERS":              {"T": 55, "R": 35, "S": 25, "B": 25, "F": 65 if protected else 40, "E": 20},
        "NEGATIVE_FINANCIAL_VALUES": {"T": 75, "R": 65, "S": 60, "B": 30, "F": 90, "E": 30},
    }
    return table.get(issue_type, {"T": 40, "R": 40, "S": 40, "B": 40, "F": 50, "E": 50})


def make_issue(run_id, total, column, issue_type, affected, recommendation, explanation, severity=None):
    protected = True if column == "*" else is_protected(column)
    share = float(affected) / max(total, 1)
    f = _factors(issue_type, protected)
    # Explicit, inspectable engineering heuristics (0-100), not learned probabilities.
    suitability = 0.20 * f["T"] + 0.25 * f["R"] + 0.35 * f["S"] + 0.20 * f["B"]
    impact = 0.40 * f["F"] + 0.35 * (share * 100.0) + 0.25 * f["E"]
    evidence = {
        "formula_suitability": "0.20T + 0.25R + 0.35S + 0.20B",
        "T_type": f["T"], "R_role": f["R"], "S_statistical": f["S"], "B_business": f["B"],
        "formula_impact": "0.40F + 0.35D + 0.25E",
        "F_field_criticality": f["F"], "D_affected_share_percent": round(share * 100, 3),
        "E_irreversibility": f["E"],
        "interpretation": "Heuristic index, not a probability",
    }
    sev = severity or ("HIGH" if impact >= 65 else "MEDIUM" if impact >= 35 else "LOW")
    return (run_id, issue_id(run_id, column, issue_type), column, issue_type, sev, int(affected), share,
            float(suitability), float(impact), recommendation, "PENDING", explanation, json.dumps(evidence))


def profile_and_detect(raw, original_cols, run_id):
    """Return (column_profile_rows, issue_rows). One Spark pass computes every per-column statistic."""
    total = raw.count()
    exprs = []
    for i, c in enumerate(original_cols):
        s = F.col(q(c)).cast("string")
        blank = F.col(q(c)).isNull() | (F.trim(s) == "")
        num = F.expr(f"try_cast(trim({q(c)}) AS DOUBLE)")
        exprs += [
            F.sum(F.when(blank, 1).otherwise(0)).alias(f"b{i}"),
            F.countDistinct(F.col(q(c))).alias(f"d{i}"),
            F.sum(F.when(~blank & num.isNotNull(), 1).otherwise(0)).alias(f"n{i}"),
            F.sum(F.when(~blank & (s != F.trim(s)), 1).otherwise(0)).alias(f"w{i}"),
        ]
    agg = raw.agg(*exprs).first()

    profiles, issues = [], []
    dup_total = total - raw.select(*[q(c) for c in original_cols]).dropDuplicates().count()
    if dup_total:
        issues.append(make_issue(run_id, total, "*", "EXACT_DUPLICATES", dup_total, "review",
                                 "Rows are exact duplicates across all original columns. Removal requires explicit approval.",
                                 "MEDIUM"))

    for i, c in enumerate(original_cols):
        blanks, distinct = int(agg[f"b{i}"] or 0), int(agg[f"d{i}"] or 0)
        numeric_ok, ws = int(agg[f"n{i}"] or 0), int(agg[f"w{i}"] or 0)
        present = total - blanks
        is_numeric = present > 0 and numeric_ok / present >= NUMERIC_SHARE_THRESHOLD
        samples = [r[0] for r in raw.select(F.trim(F.col(q(c)).cast("string"))).where(
            F.col(q(c)).isNotNull() & (F.trim(F.col(q(c)).cast("string")) != "")).distinct().limit(5).collect()]
        share = blanks / max(total, 1)
        profiles.append((run_id, c, "numeric" if is_numeric else "string", present, blanks, share, distinct,
                         json.dumps(samples), json.dumps({"approx_distinct": distinct, "sample_values": samples,
                                                          "numeric_share": round(numeric_ok / max(present, 1), 4)})))
        protected = is_protected(c)

        if blanks:
            role = "protected_or_identifier" if protected else "candidate_measure_or_category"
            issues.append(make_issue(
                run_id, total, c, "MISSING_VALUES", blanks,
                "review" if protected else "review_before_imputation",
                f"{blanks} missing/blank cells ({share:.1%}). Role={role}. "
                "Missingness mechanism is unknown; no automatic imputation is proposed."))
        if ws:
            issues.append(make_issue(
                run_id, total, c, "WHITESPACE_VARIANTS", ws, "trim_whitespace",
                f"{ws} values contain leading/trailing whitespace. "
                "Trimming is reversible only through the immutable source."))

        if is_numeric:
            vals = raw.select(F.expr(f"try_cast(trim({q(c)}) AS DOUBLE)").alias("v")).where(F.col("v").isNotNull())
            if not (words(c) & IDENTIFIER_WORDS):          # never run outlier tests on identifiers
                quart = vals.approxQuantile("v", [0.25, 0.75], 0.001)
                if len(quart) == 2:
                    iqr = quart[1] - quart[0]
                    if iqr > 0:
                        low, high = quart[0] - IQR_MULTIPLIER * iqr, quart[1] + IQR_MULTIPLIER * iqr
                        nout = vals.where((F.col("v") < low) | (F.col("v") > high)).count()
                        if nout:
                            issues.append(make_issue(
                                run_id, total, c, "IQR_OUTLIERS", nout, "flag_for_review",
                                f"{nout} values fall outside Tukey fences [{low:.4g}, {high:.4g}]. "
                                "Statistical extremeness is not proof of error or fraud; no rows will be deleted."))
            if words(c) & MONEY_WORDS:
                neg = vals.where(F.col("v") < 0).count()
                if neg:
                    issues.append(make_issue(
                        run_id, total, c, "NEGATIVE_FINANCIAL_VALUES", neg, "flag_for_review",
                        f"{neg} negative values detected. They may represent reversals, refunds or corrections; "
                        "they are not deleted or changed automatically.", "HIGH"))
    return profiles, issues


def apply_decisions(raw, original_cols, issue_rows, decisions):
    """Apply ONLY human-approved actions. Returns (cleaned_df, quarantine_df, report_dict).

    Order matters: (1) exact-duplicate removal on the ORIGINAL values, (2) approved whitespace trimming,
    (3) approved quarantine of rows with blank values in chosen columns.
    Never imputes. Never deletes outliers.
    """
    total = raw.count()
    cleaned = raw
    removed_duplicates = 0
    if any(decisions.get(r["issue_id"]) == "approve" and r["issue_type"] == "EXACT_DUPLICATES" for r in issue_rows):
        w = Window.partitionBy(*[q(c) for c in original_cols]).orderBy("_ac_row_id")
        cleaned = (cleaned.withColumn("_ac_rn", F.row_number().over(w)).where("_ac_rn = 1").drop("_ac_rn"))
        removed_duplicates = total - cleaned.count()

    trimmed_columns = []
    for r in issue_rows:
        if (decisions.get(r["issue_id"]) == "approve" and r["issue_type"] == "WHITESPACE_VARIANTS"
                and r["column_name"] in original_cols):
            cleaned = cleaned.withColumn(r["column_name"], F.trim(F.col(q(r["column_name"]))))
            trimmed_columns.append(r["column_name"])

    quarantine_cols = sorted({r["column_name"] for r in issue_rows
                              if decisions.get(r["issue_id"]) == "quarantine"
                              and r["issue_type"] == "MISSING_VALUES" and r["column_name"] in original_cols})
    if quarantine_cols:
        predicate = None
        for c in quarantine_cols:
            term = F.col(q(c)).isNull() | (F.trim(F.col(q(c)).cast("string")) == "")
            predicate = term if predicate is None else (predicate | term)
        quarantine = cleaned.where(predicate)
        cleaned = cleaned.where(~predicate)
    else:
        quarantine = cleaned.limit(0)

    report = {
        "exact_duplicate_rows_removed": int(removed_duplicates),
        "whitespace_trimmed_columns": trimmed_columns,
        "quarantine_columns": quarantine_cols,
        "outliers_deleted": 0,
        "imputation_performed": False,
        "approved_actions": len([a for a in decisions.values() if a == "approve"]),
        "limitations": ["No statistical imputation is performed in this release.", "Outliers are flagged only."],
    }
    return cleaned, quarantine, report
# --- AUTOCLEAN_LOGIC_END ---

# COMMAND ----------

from datetime import datetime, timezone

run_id = dbutils.widgets.get("run_id").strip()
input_path = dbutils.widgets.get("input_path").strip()
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
execute_cleaning = dbutils.widgets.get("execute_cleaning").strip().lower() == "true"

if not re.fullmatch(r"[A-Za-z0-9-]{8,64}", run_id or ""):
    raise ValueError("run_id is required and must be a UUID-like value")
if not input_path.startswith("/Volumes/"):
    raise ValueError("input_path must be a Unity Catalog Volume path (/Volumes/...)")
for ident in (catalog, schema):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise ValueError(f"Invalid Unity Catalog identifier: {ident}")


def tbl(name):
    return f"`{catalog}`.`{schema}`.`{name}`"


def audit(event_type, details):
    spark.createDataFrame(
        [(str(uuid.uuid4()), run_id, event_type, "databricks", json.dumps(details), datetime.now(timezone.utc))],
        "event_id string, run_id string, event_type string, actor string, details string, created_at timestamp",
    ).write.mode("append").saveAsTable(tbl("audit_events"))


def clear_run_rows(*tables):
    """Make re-runs idempotent: remove this run's earlier output before writing new output."""
    for t in tables:
        spark.sql(f"DELETE FROM {tbl(t)} WHERE run_id = '{run_id}'")


def persist_rows(df, table, original_cols, reason=None):
    cols = [F.col("_ac_row_id").alias("row_number"),
            F.to_json(F.struct(*[F.col(q(c)) for c in original_cols])).alias("record_json")]
    if reason:
        cols.append(F.lit(reason).alias("quarantine_reason"))
    out = (df.select(*cols).withColumn("run_id", F.lit(run_id)).withColumn("created_at", F.current_timestamp()))
    out.write.mode("append").saveAsTable(tbl(table))
    return out.count()


# COMMAND ----------

spark.sql("SET spark.sql.session.timeZone = UTC")
spark.sql(f"UPDATE {tbl('runs')} SET status='RUNNING', error_message=NULL WHERE run_id='{run_id}'")

try:
    raw = read_csv_as_text(spark, input_path)
    original_cols = list(raw.columns)
    if not original_cols:
        raise ValueError("CSV has no header columns")
    raw = with_row_ids(raw)
    total = raw.count()
    if total == 0:
        raise ValueError("CSV contains no data rows")

    if not execute_cleaning:
        # ---------------- PROFILE PHASE ----------------
        profiles, issues = profile_and_detect(raw, original_cols, run_id)
        clear_run_rows("column_profiles", "issues")
        if profiles:
            spark.createDataFrame(
                profiles,
                "run_id string, column_name string, data_type string, non_null_count long, null_count long, "
                "null_share double, distinct_count long, sample_values string, profile_json string",
            ).write.mode("append").saveAsTable(tbl("column_profiles"))
        if issues:
            spark.createDataFrame(
                issues,
                "run_id string, issue_id string, column_name string, issue_type string, severity string, "
                "affected_count long, affected_share double, suitability_score double, impact_score double, "
                "recommendation string, status string, explanation string, score_evidence string",
            ).write.mode("append").saveAsTable(tbl("issues"))
        spark.sql(f"UPDATE {tbl('runs')} SET status='PROFILED', row_count={total}, issue_count={len(issues)} "
                  f"WHERE run_id='{run_id}'")
        audit("PROFILE_COMPLETE", {"rows": total, "issues": len(issues)})
        print(f"Profiling complete: {total} rows, {len(issues)} issues. Awaiting human decisions.")
    else:
        # ---------------- EXECUTE PHASE ----------------
        decisions = {r["issue_id"]: r["action"]
                     for r in spark.table(tbl("decisions")).where(F.col("run_id") == run_id).collect()}
        issue_rows = [r.asDict() for r in spark.table(tbl("issues")).where(F.col("run_id") == run_id).collect()]
        if not issue_rows:
            raise ValueError("No issues found for this run. Run the profile phase first.")
        cleaned, quarantine, report = apply_decisions(raw, original_cols, issue_rows, decisions)

        clear_run_rows("cleaned_rows", "quarantine_rows", "validation_reports")
        cleaned_n = persist_rows(cleaned, "cleaned_rows", original_cols)
        quarantine_n = (persist_rows(quarantine, "quarantine_rows", original_cols, "Approved quarantine rule")
                        if report["quarantine_columns"] else 0)
        remaining_nulls = sum(
            cleaned.where(F.col(q(c)).isNull() | (F.trim(F.col(q(c)).cast("string")) == "")).count()
            for c in original_cols)
        nulls_before = sum(int(r["null_count"] or 0) for r in
                           spark.table(tbl("column_profiles")).where(F.col("run_id") == run_id).collect())
        report["null_cells_note"] = "Blank cells are never imputed; null_cells_after only changes if rows were quarantined or removed."
        spark.createDataFrame(
            [(run_id, total, cleaned_n, quarantine_n, report["exact_duplicate_rows_removed"], nulls_before,
              remaining_nulls, json.dumps(report), datetime.now(timezone.utc))],
            "run_id string, input_rows long, cleaned_rows long, quarantined_rows long, duplicate_rows_removed long, "
            "null_cells_before long, null_cells_after long, validation_json string, created_at timestamp",
        ).write.mode("append").saveAsTable(tbl("validation_reports"))
        spark.sql(f"UPDATE {tbl('runs')} SET status='COMPLETED', completed_at=current_timestamp() WHERE run_id='{run_id}'")
        audit("CLEANING_COMPLETE", report)
        print(f"Cleaning complete: {cleaned_n} cleaned rows, {quarantine_n} quarantined, "
              f"{report['exact_duplicate_rows_removed']} duplicates removed.")
except Exception as exc:
    message = str(exc)[:1500].replace("'", "''")
    spark.sql(f"UPDATE {tbl('runs')} SET status='FAILED', error_message='{message}' WHERE run_id='{run_id}'")
    raise
