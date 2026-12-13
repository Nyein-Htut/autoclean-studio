# Troubleshooting (symptom -> cause -> fix)

First run **Overview -> System check** in the app; every failed row includes a suggested fix.

| Symptom | Likely cause | Fix |
|---|---|---|
| `/api/health` says `databricks_configured: false` | A resource key in `app.yaml` does not match the key you gave the resource | Keys must be exactly `sql-warehouse`, `processing-job`, `uploads-volume` (or edit `app.yaml` to your keys), then redeploy |
| `valueFrom` resolves but volume path looks wrong | Docs say a volume resource resolves to `/Volumes/catalog/schema/volume`; the app also accepts `catalog.schema.volume` | Read the value in System check -> App configuration |
| `PERMISSION_DENIED` / `INSUFFICIENT_PERMISSIONS` on tables | GRANTs were issued to a display name or wrong principal | Grant to the application ID shown in System check -> App identity |
| Upload fails with 403 on the volume | Volume resource has *Can read*, not *Can read and write* | Edit the app resource permission |
| Upload works but the job never starts | Job resource permission is *Can view* | Set *Can manage run* on the job resource |
| Job fails with `UNRESOLVED_COLUMN`, `TABLE_OR_VIEW_NOT_FOUND` | Tables missing or schema/catalog widget values differ | Run 00_setup.py; keep `AUTOCLEAN_CATALOG/SCHEMA` equal to the job parameters |
| Job fails reading the CSV (`PERMISSION_DENIED` on volume) | The job's run-as principal lacks READ VOLUME | Run the volume GRANT in 02_grant_permissions.sql for the run-as principal |
| Run stays `QUEUED` for several minutes | Serverless cold start or quota exhaustion (Free Edition) | Wait, check the job run page, retry later |
| Run shows `FAILED` with a message | The notebook stored the error in `runs.error_message` | Read it in the Workspace tab; open the job run for the stack trace |
| Execute says "Nothing to execute" | No decision is *approve* or *quarantine* | Approve or quarantine at least one issue |
| Cleaned rows doubled after re-execute | Old version of the notebook | Use this version: output is cleared per run before writing |
| App stops after 24 h (Free Edition) | Platform limit | Restart the app |
