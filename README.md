# AutoClean Studio — Databricks-first capstone

**Formal title:** Design and Development of a Context-Aware, Risk-Aware Semi-Automated Data Cleaning Framework.

This repository is designed so that Databricks performs the data work. The web app is an interface and job orchestrator; it does not run a local Pandas/SQLite cleaning engine.

## Architecture

- **UI:** React + TypeScript (Vite).
- **App/API:** Python FastAPI hosted as a Databricks App.
- **Orchestration:** Databricks Jobs API.
- **Processing:** PySpark notebook task on Databricks serverless compute.
- **Storage:** Unity Catalog Volume for immutable uploaded CSVs; Delta tables for run metadata, profiles, issues, recommendations, decisions, cleaned rows, quarantine and audit events.
- **Querying:** Databricks SQL Connector using the App's service-principal identity.

No SQLite, local Pandas processing, or tree-based ML algorithms are used.

## Important scope and status

This is the complete source repository for deployment, not a claim that it has already been deployed into your workspace. The React bundle in `frontend/dist/` is pre-built and committed. Rebuild it with `scripts/build.sh` after any frontend change. A real deployment also requires your workspace's catalog/schema/volume, SQL warehouse, a configured Databricks job, and app permissions. The app intentionally refuses to silently switch to local processing when Databricks is not configured.

Free Edition supports Databricks Apps, but is serverless-only and quota-limited. Apps stop after 24 hours and can be restarted. See `docs/DATABRICKS_SETUP.md`.

## Quick start

1. Read `docs/DATABRICKS_SETUP.md` and create the Unity Catalog schema and volume.
2. Import `databricks/00_setup.py` into your workspace and run it on Serverless compute.
3. Import `databricks/01_process_run.py` as a notebook.
4. Create a Databricks Job with one notebook task pointing to `01_process_run.py`. Configure its parameters as described in the setup guide.
5. Configure the app environment and permissions, then deploy this folder as a Databricks App.
6. Open the App, upload a CSV, inspect recommendations, make decisions, and execute approved cleaning actions.

## Local development

Local mode is for UI/API development only. It does not provide a fake cleaning engine. Configure `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_WAREHOUSE_ID`, `DATABRICKS_JOB_ID`, and `AUTOCLEAN_VOLUME_PATH` to connect to a real workspace. Never commit secrets.

```bash
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```

In another terminal:

```bash
cd frontend
npm install
npm run dev
```

For local API calls, set `VITE_API_BASE=http://localhost:8000` in `frontend/.env.local`.

## Safety policy

- Never impute missing transaction identifiers, amounts or dates in financial data.
- Negative financial values are flagged for review, not deleted.
- Outliers are flagged, never automatically removed.
- Ambiguous date parsing is sent to review.
- Exact duplicates mean equality across every original column.
- Unknown categories are retained; only explicit known aliases can be normalized.
- Missing gender is never guessed.
- Statistical extremeness is not evidence of fraud or invalidity.
- Scores are heuristic indices, not probabilities.

## Evaluation

See `docs/METHODOLOGY.md` and `docs/EVALUATION_PLAN.md`. The project includes a transparent synthetic fixture with planted issues; do not report its expected values as real-world performance. Run tests with `pytest` from the repository root (the Spark tests use a local SparkSession and skip if Java is missing). Step-by-step workspace verification is in `docs/TEST_PLAN.md`.
