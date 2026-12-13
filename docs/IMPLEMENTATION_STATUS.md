# Implementation and verification status

## Verified in the build environment
- Frontend: `npm install` and `npm run build` (tsc + vite) succeed; `frontend/dist/` is included.
- API: FastAPI app tested with a mocked Databricks layer (health, execute guards, CSV export, static serving, path traversal).
- Spark logic: profiling, detection and approved-only cleaning tested on a LOCAL SparkSession (3.5.3) against the sample CSV.
- Total: 21 automated tests pass.

## Fixed in this revision
1. Spark `inferSchema` turned `amount` into a string because of one blank cell, silently skipping outlier and negative-value checks. Everything is now read as text and numeric columns are detected with `try_cast`.
2. Executing a run re-profiled it and created new issue ids, so approved decisions never matched. Profiling and execution are now separate phases and issue ids are deterministic.
3. Re-running a job appended duplicate rows. Writes are now idempotent.
4. Duplicate removal now runs on original values (keeping the lowest row id) before trimming.
5. Column-role matching uses whole words (`amount_paid` is no longer an identifier).
6. API: path traversal in static serving, unknown `/api/*` routes returning HTML, execute with nothing approved, volume path given as `catalog.schema.volume`, CSV export as real columns.
7. UI: polling stopped only on COMPLETED/FAILED (so it polled forever after PROFILED); failed runs now show the error.
8. `ground_truth.csv` listed one outlier; standard Tukey fences also flag TXN-1008 (61,000).

## NOT verified (needs your workspace)
Unity Catalog permissions, SQL warehouse connectivity, Job execution on serverless, Databricks App resource injection, `try_cast` and Delta DELETE/UPDATE on your runtime. Follow `docs/TEST_PLAN.md` and record the results.
