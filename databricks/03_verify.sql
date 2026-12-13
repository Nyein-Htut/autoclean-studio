-- Run in the SQL editor (or a SQL notebook) after each step of docs/TEST_PLAN.md.
-- Replace <RUN_ID> with the run id shown in the app (first 8 characters are shown; use the full id from the runs table).

SELECT run_id, dataset_name, status, row_count, issue_count, error_message, created_at
FROM main.autoclean.runs ORDER BY created_at DESC LIMIT 5;

-- After PROFILING: expect 6 issues for the sample file
SELECT issue_type, column_name, severity, affected_count, round(suitability_score,1) AS suit, round(impact_score,1) AS impact, recommendation
FROM main.autoclean.issues WHERE run_id = '<RUN_ID>' ORDER BY impact_score DESC;

SELECT column_name, data_type, null_count, distinct_count FROM main.autoclean.column_profiles WHERE run_id = '<RUN_ID>';

-- After DECISIONS
SELECT i.issue_type, i.column_name, d.action FROM main.autoclean.decisions d
JOIN main.autoclean.issues i ON i.run_id = d.run_id AND i.issue_id = d.issue_id WHERE d.run_id = '<RUN_ID>';

-- After EXECUTION: expect input 21, cleaned 19, quarantined 1, duplicates removed 1
SELECT input_rows, cleaned_rows, quarantined_rows, duplicate_rows_removed, null_cells_before, null_cells_after
FROM main.autoclean.validation_reports WHERE run_id = '<RUN_ID>';

SELECT row_number, record_json FROM main.autoclean.cleaned_rows WHERE run_id = '<RUN_ID>' ORDER BY row_number;
SELECT row_number, record_json, quarantine_reason FROM main.autoclean.quarantine_rows WHERE run_id = '<RUN_ID>';

-- Audit trail
SELECT created_at, event_type, actor, details FROM main.autoclean.audit_events WHERE run_id = '<RUN_ID>' ORDER BY created_at;
