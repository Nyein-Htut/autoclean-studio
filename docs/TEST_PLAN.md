# End-to-end test plan (run in YOUR Databricks workspace)

Dataset: `sample_data/sample_financial_transactions.csv` (21 data rows). Expected values come from `sample_data/ground_truth.csv`.
These expectations apply to this planted synthetic file only. Do not report them as real-world accuracy.

## Expected profiling result (6 issues)
| Issue | Column | Affected | Why |
|---|---|---|---|
| EXACT_DUPLICATES | * | 1 | TXN-1015 appears twice |
| MISSING_VALUES | amount | 1 | TXN-1011 has a blank amount |
| WHITESPACE_VARIANTS | transaction_type | 1 | TXN-1013 ` Send_Money ` |
| IQR_OUTLIERS | amount | 2 | TXN-1012 (5,000,000) and TXN-1008 (61,000) |
| NEGATIVE_FINANCIAL_VALUES | amount | 1 | TXN-1014 (-2,500) |

`amount` must be profiled as `numeric` (the blank cell must not turn it into a string).

## Steps
1. **Bootstrap.** Run `databricks/00_setup.py` on Serverless. Check: `SHOW TABLES IN main.autoclean` lists 8 tables and `SHOW VOLUMES IN main.autoclean` lists `uploads`.
2. **Job.** Create the job (one notebook task -> `01_process_run.py`). Click *Run now* with parameters `run_id=00000000-0000-0000-0000-000000000001`, `input_path=/Volumes/main/autoclean/uploads/<uploaded copy>`, `catalog=main`, `schema=autoclean`. Before this, insert a runs row (see the SQL below) or skip this smoke test and go to step 4.
   ```sql
   INSERT INTO main.autoclean.runs (run_id, dataset_name, input_path, status, created_at)
   VALUES ('00000000-0000-0000-0000-000000000001','smoke.csv','/Volumes/main/autoclean/uploads/smoke.csv','QUEUED',current_timestamp());
   ```
3. **Verify the notebook alone** with `03_verify.sql`: status `PROFILED`, 6 issues.
4. **Deploy the app** (docs/DATABRICKS_SETUP.md). Open `/api/health`: `databricks_configured` must be `true`.
5. **Upload** the sample CSV in the app (Workspace tab -> Analyze with Spark). Status goes QUEUED -> RUNNING -> PROFILED (about 1-3 minutes on serverless cold start).
6. **Check the UI**: 21 rows, 6 issues, `amount` type numeric. Decision Center shows 6 cards.
7. **Decide**: Approve EXACT_DUPLICATES; Approve WHITESPACE_VARIANTS; Quarantine MISSING_VALUES(amount); leave IQR and NEGATIVE as *Needs review*.
8. **Execute on Databricks.** Status goes to COMPLETED.
9. **Results tab**: cleaned 19, quarantined 1, duplicates removed 1. `5000000` and `-2500` must still be present in cleaned rows. Export both CSVs; they should have real columns.
10. **Audit tab**: UPLOAD, PROFILE_COMPLETE, 3x DECISION (or more), CLEANING_COMPLETE.
11. **Idempotency**: click Execute again. Cleaned rows must stay 19 (not 38).
12. **Negative test**: upload an empty `.csv` -> app returns an error and no run is created.

## Evidence for the report
Screenshot each step, save the `03_verify.sql` outputs, and record the job run URL and run id.
