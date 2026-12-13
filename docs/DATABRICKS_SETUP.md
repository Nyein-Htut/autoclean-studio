# Databricks Free Edition deployment guide

This guide targets a serverless-only Free Edition workspace. Databricks Apps are supported in Free Edition, but compute is quota-limited; Apps stop after 24 hours and can be restarted. Free Edition is not covered by an SLA. Confirm current workspace availability before deployment.

## 0. Preflight (recommended)

Import `databricks/04_preflight.py`, attach **Serverless**, run it. It tests schema/volume access, the 8 tables, Delta INSERT/UPDATE/MERGE/DELETE and the Spark functions the job needs, and fails with a fix message per problem. Run it again after step 1 and after granting permissions. After deploying the app, open **Overview -> System check** in the app for the same kind of test from the app's own identity.

## 1. Create storage and bootstrap tables

1. Open your Databricks workspace and create/open a notebook.
2. Import `databricks/00_setup.py` as a Python notebook.
3. Attach **Serverless** compute.
4. Set `catalog=main`, `schema=autoclean`, `volume=uploads` (or your own valid names).
5. Run all cells. The notebook creates the schema, Unity Catalog Volume and Delta tables.
6. Record the fully qualified volume path, for example `/Volumes/main/autoclean/uploads`.

If your workspace does not allow the `main` catalog or volume creation, use a catalog/schema/volume you own and change the app environment values accordingly.

## 2. Import the Spark processing notebook

1. Import `databricks/01_process_run.py` as a notebook.
2. Attach Serverless compute and run it once with empty parameters only if you want to inspect the code; a real run requires `run_id` and `input_path`.
3. Create a Databricks Job with a single **Notebook** task pointing to this notebook.
4. Use the default notebook parameters from the script: `run_id`, `input_path`, `catalog`, `schema`, and optional `execute_cleaning`.
5. Configure the job to run as an identity that has read access to the uploaded Volume and write access to the AutoClean schema tables.
6. Save the Job and copy its numeric Job ID.

The app submits the notebook task through the Databricks Jobs API. The notebook itself reads the uploaded CSV from Unity Catalog Volume and performs profiling/detection with PySpark. The app never processes the dataset locally.

## 3. Create and deploy the Databricks App

1. In Databricks Apps, create an app named `autoclean-studio`.
2. Upload/sync the contents of this repository as the app source. `app.yaml`, `main.py`, `requirements.txt`, and the `frontend/` folder must be at the app root.
3. Build the React frontend before deployment:

   ```bash
   cd frontend
   npm install
   npm run build
   ```

   The generated `frontend/dist/` folder must be included in the app source. The Python app serves that built frontend.

4. In the app's **Resources** settings, add these resources using the exact keys referenced by `app.yaml`:
   - SQL warehouse: key `sql-warehouse`, permission **Can use**.
   - Processing Job: key `processing-job`, permission **Can manage run** (the narrowest permission that allows starting runs; the options are Can view / Can manage run / Can manage).
   - Unity Catalog Volume: key `uploads-volume`, permission **Can read and write**.
5. Keep `AUTOCLEAN_CATALOG` and `AUTOCLEAN_SCHEMA` aligned with the setup notebook. `app.yaml` obtains the Volume path, warehouse ID and Job ID from the resources automatically. The backend resolves the SQL warehouse HTTP Path through the Databricks SDK; if that lookup is unavailable in your workspace, set `DATABRICKS_HTTP_PATH` as an app environment variable.
6. Run `databricks/02_grant_permissions.sql` after replacing the two placeholders with the **application IDs** (UUIDs) of the app's service principal and the job's run-as principal. The app's ID is displayed by *System check -> App identity*; SQL GRANT identifies service principals by application ID, not display name. This grants the App principal table access and the Job run-as principal Volume/table access. The SQL warehouse and Job resource settings separately grant the App permission to query and launch the Job.
7. Ensure the Job's run-as identity is configured in the Job itself. The Job runs under that configured identity, not automatically as the App identity.
8. Deploy and start the app. Visit its `/api/health` endpoint. `databricks_configured` must be `true` before uploading data.

## 4. Local development (real Databricks only)

Use OAuth via the Databricks CLI profile or service-principal environment variables. Never commit tokens or secrets. For a Databricks App, the platform injects the app's service-principal credentials and the SDK can use `WorkspaceClient()` automatically.

For local testing, configure the environment variables from `.env.example`. Do not use a local CSV processing fallback; the API deliberately returns a configuration error if Databricks is unavailable.

## 5. Known Free Edition constraints

- Serverless compute only; no custom compute configurations.
- SQL warehouse limited to 2X-Small.
- Maximum five concurrent job tasks per account.
- Usage quotas can temporarily shut down compute.
- Apps can run for up to 24 hours before automatic stop; restart when needed.
- Workspace/region feature availability and privileges can vary.
- Databricks Apps compute is for serving the interface; heavy data processing belongs in Databricks Jobs / Spark.

If a feature or privilege is unavailable in your workspace, do not substitute SQLite or local Pandas and call it Databricks. Keep the processing layer in the Serverless notebook/Job and adapt the app's deployment permissions or workflow.
