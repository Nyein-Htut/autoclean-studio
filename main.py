from __future__ import annotations
import os, uuid, json, re, io
from pathlib import Path
from typing import Any

from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import FileResponse, Response
import csv
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config
from databricks import sql

APP_DIR = Path(__file__).resolve().parent
CATALOG = os.getenv("AUTOCLEAN_CATALOG", "main")
SCHEMA = os.getenv("AUTOCLEAN_SCHEMA", "autoclean")
def _volume_path(value: str) -> str:
    """Accept '/Volumes/c/s/v' or the dotted name 'c.s.v' (what an App volume resource may inject)."""
    value = (value or "").strip()
    if value.startswith("/Volumes/"):
        return value
    parts = value.split(".")
    if len(parts) == 3 and all(parts):
        return "/Volumes/" + "/".join(parts)
    return value


VOLUME = _volume_path(os.getenv("AUTOCLEAN_VOLUME_PATH", f"/Volumes/{CATALOG}/{SCHEMA}/uploads"))
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
HTTP_PATH = os.getenv("DATABRICKS_HTTP_PATH", "")
JOB_ID = os.getenv("DATABRICKS_JOB_ID", "")
MAX_UPLOAD_MB = int(os.getenv("AUTOCLEAN_MAX_UPLOAD_MB", "50"))

app = FastAPI(title="AutoClean Studio API", version="1.0.0")


def configured() -> bool:
    return bool(WAREHOUSE_ID and JOB_ID and VOLUME.startswith("/Volumes/"))


def warehouse_http_path() -> str:
    if HTTP_PATH:
        return HTTP_PATH
    details = workspace().warehouses.get(warehouse_id=WAREHOUSE_ID)
    path = getattr(getattr(details, "odbc_params", None), "path", None)
    if not path:
        raise HTTPException(503, "Could not resolve the SQL warehouse HTTP Path. Set DATABRICKS_HTTP_PATH in app settings.")
    return path


def workspace() -> WorkspaceClient:
    try:
        return WorkspaceClient()
    except Exception as exc:
        raise HTTPException(503, f"Databricks app identity is unavailable: {exc}")


def connection():
    if not configured():
        raise HTTPException(503, "Databricks is not configured. Add the SQL warehouse, processing job and Unity Catalog volume as Databricks App resources; local cleaning fallback is intentionally disabled.")
    cfg = Config()
    host = cfg.host.replace("https://", "").replace("http://", "").rstrip("/")
    return sql.connect(server_hostname=host, http_path=warehouse_http_path(), credentials_provider=lambda: cfg.authenticate)


def safe_table(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise HTTPException(400, "Invalid table identifier")
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


def query(statement: str, params: tuple = ()) -> list[dict[str, Any]]:
    try:
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(statement, params)
                cols = [d[0] for d in (cur.description or [])]
                return [dict(zip(cols, row)) for row in cur.fetchall()]
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Databricks SQL request failed: {exc}")


class DecisionInput(BaseModel):
    issue_id: str
    action: str = Field(pattern="^(approve|reject|review|quarantine)$")
    rationale: str = Field(default="", max_length=1000)

class ExecuteInput(BaseModel):
    confirm: bool = True


@app.get("/api/health")
def health():
    return {"status": "ok", "databricks_configured": configured(), "engine": "Databricks Jobs + PySpark", "storage": "Unity Catalog Delta Lake", "local_processing": False}


REQUIRED_TABLES = ["runs", "column_profiles", "issues", "decisions", "cleaned_rows", "quarantine_rows",
                   "validation_reports", "audit_events"]


def _check(name: str, fn, fix: str = "") -> dict[str, Any]:
    try:
        return {"name": name, "ok": True, "detail": str(fn() or "OK"), "fix": ""}
    except HTTPException as exc:
        return {"name": name, "ok": False, "detail": str(exc.detail)[:500], "fix": fix}
    except Exception as exc:  # report, never crash the diagnostic page
        return {"name": name, "ok": False, "detail": f"{type(exc).__name__}: {exc}"[:500], "fix": fix}


@app.get("/api/diagnostics")
def diagnostics():
    """Self-test of everything the workflow depends on. Safe to run repeatedly: the write tests
    clean up after themselves (one audit row and one tiny volume file are created then deleted)."""
    checks: list[dict[str, Any]] = []

    def config():
        if not configured():
            missing = [n for n, v in (("DATABRICKS_WAREHOUSE_ID", WAREHOUSE_ID), ("DATABRICKS_JOB_ID", JOB_ID)) if not v]
            if not VOLUME.startswith("/Volumes/"):
                missing.append("AUTOCLEAN_VOLUME_PATH (must start with /Volumes/)")
            raise HTTPException(503, "Missing or invalid: " + ", ".join(missing))
        return f"catalog={CATALOG}, schema={SCHEMA}, volume={VOLUME}"
    checks.append(_check("App configuration", config,
                         "Add the SQL warehouse, job and volume as App resources with the keys used in app.yaml, then redeploy."))
    if not configured():
        return {"ok": False, "checks": checks}

    def identity():
        me = workspace().current_user.me()
        return f"Running as: {me.display_name or ''} | application ID (use this in GRANT statements): {me.user_name}"
    checks.append(_check("App identity", identity, "The app has no service principal credentials; redeploy it as a Databricks App."))

    checks.append(_check("SQL warehouse connection", lambda: f"SELECT 1 -> {query('SELECT 1 AS ok')[0]['ok']}",
                         "Give the app 'Can use' on the SQL warehouse resource and make sure the warehouse can start."))

    def tables():
        bad = []
        for t in REQUIRED_TABLES:
            try:
                query(f"SELECT * FROM {safe_table(t)} LIMIT 0")
            except HTTPException as exc:
                bad.append(f"{t}: {str(exc.detail)[:120]}")
        if bad:
            raise HTTPException(502, "; ".join(bad))
        return f"All {len(REQUIRED_TABLES)} tables are readable"
    checks.append(_check("Delta tables readable", tables,
                         "Run databricks/00_setup.py, then databricks/02_grant_permissions.sql (use the application ID shown above)."))

    def write_test():
        marker = str(uuid.uuid4())
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"INSERT INTO {safe_table('audit_events')} (event_id,run_id,event_type,actor,details,created_at) VALUES (?,?,?,?,?,current_timestamp())",
                            (marker, "diagnostic", "DIAGNOSTIC", "app", "{}"))
                cur.execute(f"DELETE FROM {safe_table('audit_events')} WHERE event_id = ?", (marker,))
        return "INSERT and DELETE with parameters succeeded"
    checks.append(_check("Delta tables writable", write_test,
                         "Grant SELECT and MODIFY on the autoclean tables to the app's application ID."))

    def volume_test():
        w = workspace()
        path = f"{VOLUME.rstrip('/')}/.autoclean_diag_{uuid.uuid4().hex[:8]}"
        w.files.upload(path, contents=io.BytesIO(b"ok"), overwrite=True)
        w.files.delete(path)
        return f"Wrote and deleted a test file in {VOLUME}"
    checks.append(_check("Volume write access", volume_test,
                         "Add the volume as an App resource with 'Can read and write', and confirm the volume exists (SHOW VOLUMES IN main.autoclean)."))

    def job_test():
        job = workspace().jobs.get(job_id=int(JOB_ID))
        settings = job.settings
        tasks = getattr(settings, "tasks", None) or []
        paths = [getattr(getattr(t, "notebook_task", None), "notebook_path", None) for t in tasks]
        if not any(p and p.endswith("01_process_run") for p in paths):
            raise HTTPException(502, f"Job {JOB_ID} has no notebook task pointing at 01_process_run (found: {paths})")
        return f"Job '{getattr(settings, 'name', '?')}' found; notebook task OK; run-as: {getattr(job, 'run_as_user_name', None) or 'job owner'}"
    checks.append(_check("Processing job", job_test,
                         "Add the job as an App resource ('Can manage run') and point its notebook task at 01_process_run."))
    return {"ok": all(c["ok"] for c in checks), "checks": checks}


@app.get("/api/overview")
def overview():
    runs = query(f"SELECT COUNT(*) AS total_runs, SUM(CASE WHEN status='COMPLETED' THEN 1 ELSE 0 END) AS completed_runs FROM {safe_table('runs')}")
    issues = query(f"SELECT COUNT(*) AS total_issues, SUM(CASE WHEN severity='HIGH' THEN 1 ELSE 0 END) AS high_issues FROM {safe_table('issues')}")
    audit = query(f"SELECT COUNT(*) AS audit_events FROM {safe_table('audit_events')}")
    return {"runs": runs[0] if runs else {}, "issues": issues[0] if issues else {}, "audit": audit[0] if audit else {}}


@app.get("/api/runs")
def list_runs(limit: int = 50):
    limit = max(1, min(limit, 200))
    return query(f"SELECT run_id, dataset_name, status, created_at, completed_at, row_count, issue_count FROM {safe_table('runs')} ORDER BY created_at DESC LIMIT {limit}")


@app.post("/api/runs/upload")
async def upload_dataset(file: UploadFile = File(...)):
    if not configured():
        raise HTTPException(503, "Databricks is not configured. Add the Unity Catalog volume, SQL warehouse and processing job as Databricks App resources first.")
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(400, "Upload a CSV file.")
    content = await file.read(MAX_UPLOAD_MB * 1024 * 1024 + 1)
    if len(content) > MAX_UPLOAD_MB * 1024 * 1024:
        raise HTTPException(413, f"Maximum upload size is {MAX_UPLOAD_MB} MB.")
    if not content.strip():
        raise HTTPException(400, "The uploaded CSV is empty.")
    run_id = str(uuid.uuid4())
    filename = re.sub(r"[^A-Za-z0-9_.-]", "_", file.filename)[:100]
    input_path = f"{VOLUME.rstrip('/')}/{run_id}_{filename}"
    try:
        w = workspace()
        w.files.upload(input_path, contents=io.BytesIO(content), overwrite=True)
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO {safe_table('runs')} (run_id,dataset_name,input_path,status,created_at) VALUES (?,?,?,?,current_timestamp())",
                    (run_id, filename, input_path, "QUEUED"),
                )
                cur.execute(
                    f"INSERT INTO {safe_table('audit_events')} (event_id,run_id,event_type,actor,details,created_at) VALUES (?,?,?,?,?,current_timestamp())",
                    (str(uuid.uuid4()), run_id, "UPLOAD", "app", json.dumps({"filename": filename, "bytes": len(content)})),
                )
        response = w.jobs.run_now(job_id=int(JOB_ID), notebook_params={"run_id": run_id, "input_path": input_path, "catalog": CATALOG, "schema": SCHEMA})
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"UPDATE {safe_table('runs')} SET job_run_id=? WHERE run_id=?", (str(response.run_id), run_id))
        return {"run_id": run_id, "job_run_id": response.run_id, "status": "QUEUED", "message": "Uploaded to Unity Catalog Volume and submitted to Databricks for Spark profiling."}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, f"Upload or Databricks job submission failed: {exc}")


@app.get("/api/runs/{run_id}")
def get_run(run_id: str):
    rows = query(f"SELECT * FROM {safe_table('runs')} WHERE run_id = ? LIMIT 1", (run_id,))
    if not rows:
        raise HTTPException(404, "Run not found")
    record = rows[0]
    job_run_id = record.get("job_run_id")
    if job_run_id and record.get("status") not in ("COMPLETED", "FAILED"):
        try:
            job = workspace().jobs.get_run(run_id=int(job_run_id))
            state = job.state
            life = getattr(getattr(state, "life_cycle_state", None), "value", None)
            result = getattr(getattr(state, "result_state", None), "value", None)
            if life in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED") and result not in (None, "SUCCESS"):
                query(f"UPDATE {safe_table('runs')} SET status='FAILED', error_message=? WHERE run_id=?", (str(state.state_message or result), run_id))
                record["status"] = "FAILED"
                record["error_message"] = str(state.state_message or result)
        except Exception:
            # Job status lookup is supplemental; the Delta run state remains authoritative.
            pass
    return record

@app.get("/api/runs/{run_id}/issues")
def get_issues(run_id: str):
    return query(f"SELECT i.issue_id, i.column_name, i.issue_type, i.severity, i.affected_count, i.affected_share, i.suitability_score, i.impact_score, i.recommendation, COALESCE(d.action, 'PENDING') AS status, i.explanation, i.score_evidence FROM {safe_table('issues')} i LEFT JOIN {safe_table('decisions')} d ON i.run_id=d.run_id AND i.issue_id=d.issue_id WHERE i.run_id = ? ORDER BY i.impact_score DESC", (run_id,))

@app.get("/api/runs/{run_id}/profile")
def get_profile(run_id: str):
    return query(f"SELECT column_name, data_type, non_null_count, null_count, null_share, distinct_count, sample_values, profile_json FROM {safe_table('column_profiles')} WHERE run_id = ? ORDER BY column_name", (run_id,))

@app.post("/api/runs/{run_id}/decisions")
def save_decision(run_id: str, body: DecisionInput):
    found = query(f"SELECT issue_id FROM {safe_table('issues')} WHERE run_id = ? AND issue_id = ? LIMIT 1", (run_id, body.issue_id))
    if not found:
        raise HTTPException(404, "Issue not found for this run")
    event_id = str(uuid.uuid4())
    try:
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"MERGE INTO {safe_table('decisions')} t USING (SELECT ? AS run_id, ? AS issue_id, ? AS action, ? AS rationale) s ON t.run_id=s.run_id AND t.issue_id=s.issue_id WHEN MATCHED THEN UPDATE SET action=s.action,rationale=s.rationale,updated_at=current_timestamp() WHEN NOT MATCHED THEN INSERT (run_id,issue_id,action,rationale,updated_at) VALUES (s.run_id,s.issue_id,s.action,s.rationale,current_timestamp())", (run_id, body.issue_id, body.action, body.rationale))
                cur.execute(f"INSERT INTO {safe_table('audit_events')} (event_id,run_id,event_type,actor,details,created_at) VALUES (?,?,?,?,?,current_timestamp())", (event_id, run_id, "DECISION", "app", json.dumps(body.model_dump())))
        return {"saved": True, "issue_id": body.issue_id, "action": body.action}
    except Exception as exc:
        raise HTTPException(502, f"Could not save decision to Delta Lake: {exc}")

@app.post("/api/runs/{run_id}/execute")
def execute_run(run_id: str, body: ExecuteInput):
    if not body.confirm:
        raise HTTPException(400, "Explicit confirmation is required")
    run = query(f"SELECT input_path, status FROM {safe_table('runs')} WHERE run_id=? LIMIT 1", (run_id,))
    if not run:
        raise HTTPException(404, "Run not found")
    if run[0]["status"] in ("QUEUED", "RUNNING"):
        raise HTTPException(409, "This run is still being processed. Wait for it to finish.")
    actionable = query(f"SELECT COUNT(*) AS n FROM {safe_table('decisions')} WHERE run_id=? AND action IN ('approve','quarantine')", (run_id,))
    if not actionable or int(actionable[0]["n"] or 0) == 0:
        raise HTTPException(400, "Nothing to execute: approve or quarantine at least one issue first.")
    w = workspace()
    try:
        response = w.jobs.run_now(job_id=int(JOB_ID), notebook_params={"run_id": run_id, "input_path": run[0]["input_path"], "catalog": CATALOG, "schema": SCHEMA, "execute_cleaning": "true"})
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"UPDATE {safe_table('runs')} SET job_run_id=?, status='QUEUED' WHERE run_id=?", (str(response.run_id), run_id))
        return {"submitted": True, "job_run_id": response.run_id, "message": "Cleaning and validation submitted to Databricks Spark."}
    except Exception as exc:
        raise HTTPException(502, f"Could not submit Spark cleaning job: {exc}")

@app.get("/api/runs/{run_id}/results")
def results(run_id: str, limit: int = 100):
    limit = max(1, min(limit, 500))
    clean = query(f"SELECT row_number, record_json FROM {safe_table('cleaned_rows')} WHERE run_id=? ORDER BY row_number LIMIT {limit}", (run_id,))
    quarantine = query(f"SELECT row_number, record_json, quarantine_reason FROM {safe_table('quarantine_rows')} WHERE run_id=? ORDER BY row_number LIMIT {limit}", (run_id,))
    validation = query(f"SELECT * FROM {safe_table('validation_reports')} WHERE run_id=? ORDER BY created_at DESC LIMIT 1", (run_id,))
    return {"cleaned": clean, "quarantine": quarantine, "validation": validation[0] if validation else None}

@app.get("/api/runs/{run_id}/export")
def export_results(run_id: str, kind: str = "cleaned"):
    if kind not in ("cleaned", "quarantine"):
        raise HTTPException(400, "kind must be cleaned or quarantine")
    table = "cleaned_rows" if kind == "cleaned" else "quarantine_rows"
    extra = ", quarantine_reason" if kind == "quarantine" else ""
    rows = query(f"SELECT row_number, record_json{extra} FROM {safe_table(table)} WHERE run_id=? ORDER BY row_number LIMIT 50000", (run_id,))
    records = []
    columns: list[str] = []
    for r in rows:
        try:
            payload = json.loads(r["record_json"] or "{}")
        except ValueError:
            payload = {"record_json": r["record_json"]}
        for key in payload:
            if key not in columns:
                columns.append(key)
        records.append({"row_number": r["row_number"], **payload, **({"quarantine_reason": r.get("quarantine_reason")} if extra else {})})
    fields = ["row_number"] + columns + (["quarantine_reason"] if extra else [])
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(records)
    return Response(content=output.getvalue(), media_type="text/csv", headers={"Content-Disposition": f"attachment; filename=autoclean_{run_id}_{kind}.csv"})

@app.get("/api/runs/{run_id}/audit")
def audit(run_id: str):
    return query(f"SELECT event_type,actor,details,created_at FROM {safe_table('audit_events')} WHERE run_id=? ORDER BY created_at DESC", (run_id,))

# Serve the built React app when deployed as one Databricks App.
DIST = APP_DIR / "frontend" / "dist"
if DIST.exists():
    app.mount("/assets", StaticFiles(directory=DIST / "assets"), name="assets")
    @app.get("/{full_path:path}")
    def frontend(full_path: str):
        if full_path.startswith("api/"):
            raise HTTPException(404, "Unknown API route")
        root = DIST.resolve()
        candidate = (DIST / full_path).resolve()
        if full_path and candidate.is_file() and (root == candidate or root in candidate.parents):
            return FileResponse(candidate)
        return FileResponse(DIST / "index.html")
