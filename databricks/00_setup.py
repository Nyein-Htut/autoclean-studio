# Databricks notebook source
# AutoClean Studio — Unity Catalog bootstrap
# Run on Serverless compute after replacing the catalog/schema widgets.

# COMMAND ----------
# MAGIC %md
# MAGIC # AutoClean Studio — Storage bootstrap
# MAGIC Creates governed Delta tables. The uploaded source CSV is kept unchanged in a Unity Catalog Volume.

# COMMAND ----------
dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "autoclean", "Schema")
dbutils.widgets.text("volume", "uploads", "Volume")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
import re
for value in (catalog, schema, volume):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid Unity Catalog identifier: {value}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}`")

ddl = {
"runs": "run_id STRING, dataset_name STRING, input_path STRING, status STRING, job_run_id STRING, created_at TIMESTAMP, completed_at TIMESTAMP, row_count BIGINT, issue_count BIGINT, error_message STRING",
"column_profiles": "run_id STRING, column_name STRING, data_type STRING, non_null_count BIGINT, null_count BIGINT, null_share DOUBLE, distinct_count BIGINT, sample_values STRING, profile_json STRING",
"issues": "run_id STRING, issue_id STRING, column_name STRING, issue_type STRING, severity STRING, affected_count BIGINT, affected_share DOUBLE, suitability_score DOUBLE, impact_score DOUBLE, recommendation STRING, status STRING, explanation STRING, score_evidence STRING",
"decisions": "run_id STRING, issue_id STRING, action STRING, rationale STRING, updated_at TIMESTAMP",
"cleaned_rows": "run_id STRING, row_number BIGINT, record_json STRING, created_at TIMESTAMP",
"quarantine_rows": "run_id STRING, row_number BIGINT, record_json STRING, quarantine_reason STRING, created_at TIMESTAMP",
"validation_reports": "run_id STRING, input_rows BIGINT, cleaned_rows BIGINT, quarantined_rows BIGINT, duplicate_rows_removed BIGINT, null_cells_before BIGINT, null_cells_after BIGINT, validation_json STRING, created_at TIMESTAMP",
"audit_events": "event_id STRING, run_id STRING, event_type STRING, actor STRING, details STRING, created_at TIMESTAMP"
}
for table, columns in ddl.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`{table}` ({columns}) USING DELTA")
print(f"Ready: {catalog}.{schema}; volume={catalog}.{schema}.{volume}")
