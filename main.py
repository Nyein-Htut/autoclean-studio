
from __future__ import annotations

import os
import uuid
import json
import re
import io
import csv

from pathlib import Path
from typing import Any

from fastapi import FastAPI, UploadFile, File, HTTPException
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config
from databricks import sql


APP_DIR = Path(__file__).resolve().parent

CATALOG = os.getenv("AUTOCLEAN_CATALOG", "workspace")
SCHEMA = os.getenv("AUTOCLEAN_SCHEMA", "autoclean")


def _volume_path(value: str) -> str:
    value = (value or "").strip()

    if value.startswith("/Volumes/"):
        return value

    parts = value.split(".")

    if len(parts) == 3 and all(parts):
        return "/Volumes/" + "/".join(parts)

    return value


VOLUME = _volume_path(
    os.getenv(
        "AUTOCLEAN_VOLUME_PATH",
        f"/Volumes/{CATALOG}/{SCHEMA}/uploads"
    )
)

WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
HTTP_PATH = os.getenv("DATABRICKS_HTTP_PATH", "")
JOB_ID = os.getenv("DATABRICKS_JOB_ID", "")

MAX_UPLOAD_MB = int(
    os.getenv("AUTOCLEAN_MAX_UPLOAD_MB", "50")
)

app = FastAPI(
    title="AutoClean Studio API",
    version="1.1.0"
)


# ---------------------------------------------------------
# DATABRICKS CONNECTION
# ---------------------------------------------------------

def configured() -> bool:
    return bool(
        WAREHOUSE_ID
        and JOB_ID
        and VOLUME.startswith("/Volumes/")
    )


def workspace() -> WorkspaceClient:
    try:
        return WorkspaceClient()
    except Exception as exc:
        raise HTTPException(
            503,
            f"Databricks app identity is unavailable: {exc}"
        )


def warehouse_http_path() -> str:
    if HTTP_PATH:
        return HTTP_PATH

    details = workspace().warehouses.get(
        id=WAREHOUSE_ID
    )

    path = getattr(
        getattr(details, "odbc_params", None),
        "path",
        None
    )

    if not path:
        raise HTTPException(
            503,
            "Could not resolve the SQL warehouse HTTP Path. "
            "Set DATABRICKS_HTTP_PATH in app settings."
        )

    return path


def connection():
    if not configured():
        raise HTTPException(
            503,
            "Databricks is not configured. Add the SQL warehouse, "
            "processing job and Unity Catalog volume as Databricks "
            "App resources. Local processing is disabled."
        )

    cfg = Config()

    host = (
        cfg.host
        .replace("https://", "")
        .replace("http://", "")
        .rstrip("/")
    )

    return sql.connect(
        server_hostname=host,
        http_path=warehouse_http_path(),
        credentials_provider=lambda: cfg.authenticate
    )


def safe_table(name: str) -> str:
    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        name
    ):
        raise HTTPException(
            400,
            "Invalid table identifier"
        )

    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


def query(
    statement: str,
    params: tuple = ()
) -> list[dict[str, Any]]:

    try:
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(statement, params)

                cols = [
                    d[0]
                    for d in (cur.description or [])
                ]

                return [
                    dict(zip(cols, row))
                    for row in cur.fetchall()
                ]

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            502,
            f"Databricks SQL request failed: {exc}"
        )


# ---------------------------------------------------------
# REQUEST MODELS
# ---------------------------------------------------------

class DecisionInput(BaseModel):
    issue_id: str

    action: str = Field(
        pattern="^(approve|reject|review|quarantine)$"
    )

    rationale: str = Field(
        default="",
        max_length=1000
    )


class ExecuteInput(BaseModel):
    confirm: bool = True


# ---------------------------------------------------------
# RUN AND EXECUTION STATE
# ---------------------------------------------------------

def get_run_record(run_id: str) -> dict[str, Any]:

    rows = query(
        f"""
        SELECT *
        FROM {safe_table('runs')}
        WHERE run_id = ?
        LIMIT 1
        """,
        (run_id,)
    )

    if not rows:
        raise HTTPException(
            404,
            "Run not found"
        )

    return rows[0]


def ensure_run_exists(run_id: str):
    get_run_record(run_id)


def cleaning_has_started(run_id: str) -> bool:
    """
    The audit event is the permanent execution lock.

    It is created only after Databricks accepts the cleaning job.
    """

    rows = query(
        f"""
        SELECT event_id
        FROM {safe_table('audit_events')}
        WHERE run_id = ?
          AND event_type = 'CLEANING_SUBMITTED'
        LIMIT 1
        """,
        (run_id,)
    )

    return bool(rows)


def ensure_decisions_open(run_id: str):
    """
    Prevent changing decisions after cleaning has been submitted.
    """

    if cleaning_has_started(run_id):
        raise HTTPException(
            409,
            "This dataset is locked because its cleaning job "
            "has already been submitted to Databricks. "
            "Decisions can no longer be changed. "
            "Create a new run if you want to make different decisions."
        )

    run = get_run_record(run_id)

    if run.get("status") in ("QUEUED", "RUNNING"):
        raise HTTPException(
            409,
            "This dataset is currently being processed. "
            "Wait until processing finishes before changing decisions."
        )


# ---------------------------------------------------------
# HEALTH
# ---------------------------------------------------------

@app.get("/api/health")
def health():

    return {
        "status": "ok",
        "databricks_configured": configured(),
        "engine": "Databricks Jobs + PySpark",
        "storage": "Unity Catalog Delta Lake",
        "local_processing": False
    }


REQUIRED_TABLES = [
    "runs",
    "column_profiles",
    "issues",
    "decisions",
    "cleaned_rows",
    "quarantine_rows",
    "validation_reports",
    "audit_events"
]


def _check(
    name: str,
    fn,
    fix: str = ""
) -> dict[str, Any]:

    try:
        return {
            "name": name,
            "ok": True,
            "detail": str(fn() or "OK"),
            "fix": ""
        }

    except HTTPException as exc:
        return {
            "name": name,
            "ok": False,
            "detail": str(exc.detail)[:500],
            "fix": fix
        }

    except Exception as exc:
        return {
            "name": name,
            "ok": False,
            "detail": f"{type(exc).__name__}: {exc}"[:500],
            "fix": fix
        }


@app.get("/api/diagnostics")
def diagnostics():

    checks: list[dict[str, Any]] = []

    def config():

        if not configured():

            missing = [
                name
                for name, value in (
                    ("DATABRICKS_WAREHOUSE_ID", WAREHOUSE_ID),
                    ("DATABRICKS_JOB_ID", JOB_ID)
                )
                if not value
            ]

            if not VOLUME.startswith("/Volumes/"):
                missing.append(
                    "AUTOCLEAN_VOLUME_PATH"
                )

            raise HTTPException(
                503,
                "Missing or invalid: " + ", ".join(missing)
            )

        return (
            f"catalog={CATALOG}, "
            f"schema={SCHEMA}, "
            f"volume={VOLUME}"
        )

    checks.append(
        _check(
            "App configuration",
            config,
            "Check Databricks App resources and app.yaml."
        )
    )

    if not configured():
        return {
            "ok": False,
            "checks": checks
        }

    def identity():

        me = workspace().current_user.me()

        return (
            f"Running as: {me.display_name or ''} | "
            f"application ID: {me.user_name}"
        )

    checks.append(
        _check(
            "App identity",
            identity
        )
    )

    checks.append(
        _check(
            "SQL warehouse connection",
            lambda: (
                f"SELECT 1 -> "
                f"{query('SELECT 1 AS ok')[0]['ok']}"
            )
        )
    )

    def tables():

        bad = []

        for table in REQUIRED_TABLES:
            try:
                query(
                    f"SELECT * FROM {safe_table(table)} LIMIT 0"
                )

            except HTTPException as exc:
                bad.append(
                    f"{table}: {str(exc.detail)[:120]}"
                )

        if bad:
            raise HTTPException(
                502,
                "; ".join(bad)
            )

        return (
            f"All {len(REQUIRED_TABLES)} tables are readable"
        )

    checks.append(
        _check(
            "Delta tables readable",
            tables,
            "Run 00_setup.py and check table permissions."
        )
    )

    def write_test():

        marker = str(uuid.uuid4())

        with connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    f"""
                    INSERT INTO {safe_table('audit_events')}
                    (
                        event_id,
                        run_id,
                        event_type,
                        actor,
                        details,
                        created_at
                    )
                    VALUES (?, ?, ?, ?, ?, current_timestamp())
                    """,
                    (
                        marker,
                        "diagnostic",
                        "DIAGNOSTIC",
                        "app",
                        "{}"
                    )
                )

                cur.execute(
                    f"""
                    DELETE FROM {safe_table('audit_events')}
                    WHERE event_id = ?
                    """,
                    (marker,)
                )

        return "INSERT and DELETE succeeded"

    checks.append(
        _check(
            "Delta tables writable",
            write_test,
            "Grant SELECT and MODIFY permissions."
        )
    )

    def volume_test():

        w = workspace()

        path = (
            f"{VOLUME.rstrip('/')}/"
            f".autoclean_diag_{uuid.uuid4().hex[:8]}"
        )

        w.files.upload(
            path,
            contents=io.BytesIO(b"ok"),
            overwrite=True
        )

        w.files.delete(path)

        return f"Volume write access OK: {VOLUME}"

    checks.append(
        _check(
            "Volume write access",
            volume_test,
            "Check the volume resource permissions."
        )
    )

    def job_test():

        job = workspace().jobs.get(
            job_id=int(JOB_ID)
        )

        settings = job.settings

        tasks = getattr(
            settings,
            "tasks",
            None
        ) or []

        paths = [
            getattr(
                getattr(task, "notebook_task", None),
                "notebook_path",
                None
            )
            for task in tasks
        ]

        if not any(
            path and path.endswith("01_process_run")
            for path in paths
        ):
            raise HTTPException(
                502,
                f"Job has no 01_process_run task: {paths}"
            )

        return (
            f"Job '{getattr(settings, 'name', '?')}' found; "
            f"notebook task OK"
        )

    checks.append(
        _check(
            "Processing job",
            job_test,
            "Check the processing job resource."
        )
    )

    return {
        "ok": all(
            check["ok"]
            for check in checks
        ),
        "checks": checks
    }


# ---------------------------------------------------------
# OVERVIEW
# ---------------------------------------------------------

@app.get("/api/overview")
def overview():

    runs = query(
        f"""
        SELECT
            COUNT(*) AS total_runs,
            SUM(
                CASE
                    WHEN status = 'COMPLETED'
                    THEN 1 ELSE 0
                END
            ) AS completed_runs
        FROM {safe_table('runs')}
        """
    )

    issues = query(
        f"""
        SELECT
            COUNT(*) AS total_issues,
            SUM(
                CASE
                    WHEN severity = 'HIGH'
                    THEN 1 ELSE 0
                END
            ) AS high_issues
        FROM {safe_table('issues')}
        """
    )

    audit = query(
        f"""
        SELECT COUNT(*) AS audit_events
        FROM {safe_table('audit_events')}
        """
    )

    return {
        "runs": runs[0] if runs else {},
        "issues": issues[0] if issues else {},
        "audit": audit[0] if audit else {}
    }


# ---------------------------------------------------------
# RUN LIST
# ---------------------------------------------------------

@app.get("/api/runs")
def list_runs(limit: int = 50):

    limit = max(1, min(limit, 200))

    return query(
        f"""
        SELECT
            run_id,
            dataset_name,
            status,
            created_at,
            completed_at,
            row_count,
            issue_count
        FROM {safe_table('runs')}
        ORDER BY created_at DESC
        LIMIT {limit}
        """
    )


# ---------------------------------------------------------
# UPLOAD
# ---------------------------------------------------------

@app.post("/api/runs/upload")
async def upload_dataset(
    file: UploadFile = File(...)
):

    if not configured():
        raise HTTPException(
            503,
            "Databricks is not configured."
        )

    if (
        not file.filename
        or not file.filename.lower().endswith(".csv")
    ):
        raise HTTPException(
            400,
            "Upload a CSV file."
        )

    content = await file.read(
        MAX_UPLOAD_MB * 1024 * 1024 + 1
    )

    if len(content) > MAX_UPLOAD_MB * 1024 * 1024:
        raise HTTPException(
            413,
            f"Maximum upload size is {MAX_UPLOAD_MB} MB."
        )

    if not content.strip():
        raise HTTPException(
            400,
            "The uploaded CSV is empty."
        )

    run_id = str(uuid.uuid4())

    filename = re.sub(
        r"[^A-Za-z0-9_.-]",
        "_",
        file.filename
    )[:100]

    input_path = (
        f"{VOLUME.rstrip('/')}/"
        f"{run_id}_{filename}"
    )

    try:

        w = workspace()

        w.files.upload(
            input_path,
            contents=io.BytesIO(content),
            overwrite=True
        )

        with connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    f"""
                    INSERT INTO {safe_table('runs')}
                    (
                        run_id,
                        dataset_name,
                        input_path,
                        status,
                        created_at
                    )
                    VALUES (?, ?, ?, ?, current_timestamp())
                    """,
                    (
                        run_id,
                        filename,
                        input_path,
                        "QUEUED"
                    )
                )

                cur.execute(
                    f"""
                    INSERT INTO {safe_table('audit_events')}
                    (
                        event_id,
                        run_id,
                        event_type,
                        actor,
                        details,
                        created_at
                    )
                    VALUES (?, ?, ?, ?, ?, current_timestamp())
                    """,
                    (
                        str(uuid.uuid4()),
                        run_id,
                        "UPLOAD",
                        "app",
                        json.dumps({
                            "filename": filename,
                            "bytes": len(content)
                        })
                    )
                )

        response = w.jobs.run_now(
            job_id=int(JOB_ID),
            notebook_params={
                "run_id": run_id,
                "input_path": input_path,
                "catalog": CATALOG,
                "schema": SCHEMA
            }
        )

        with connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    f"""
                    UPDATE {safe_table('runs')}
                    SET job_run_id = ?
                    WHERE run_id = ?
                    """,
                    (
                        str(response.run_id),
                        run_id
                    )
                )

        return {
            "run_id": run_id,
            "job_run_id": response.run_id,
            "status": "QUEUED",
            "message": (
                "Uploaded to Unity Catalog and submitted "
                "to Databricks for Spark profiling."
            )
        }

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            502,
            f"Upload or Databricks job submission failed: {exc}"
        )


# ---------------------------------------------------------
# GET RUN
# ---------------------------------------------------------

@app.get("/api/runs/{run_id}")
def get_run(run_id: str):

    record = get_run_record(run_id)

    job_run_id = record.get("job_run_id")

    if (
        job_run_id
        and record.get("status") not in ("COMPLETED", "FAILED")
    ):

        try:

            job = workspace().jobs.get_run(
                run_id=int(job_run_id)
            )

            state = job.state

            life = getattr(
                getattr(state, "life_cycle_state", None),
                "value",
                None
            )

            result = getattr(
                getattr(state, "result_state", None),
                "value",
                None
            )

            if (
                life in (
                    "TERMINATED",
                    "INTERNAL_ERROR",
                    "SKIPPED"
                )
                and result not in (None, "SUCCESS")
            ):

                error_message = str(
                    state.state_message or result
                )

                query(
                    f"""
                    UPDATE {safe_table('runs')}
                    SET status = 'FAILED',
                        error_message = ?
                    WHERE run_id = ?
                    """,
                    (
                        error_message,
                        run_id
                    )
                )

                record["status"] = "FAILED"
                record["error_message"] = error_message

        except Exception:
            pass

    record["cleaning_locked"] = cleaning_has_started(
        run_id
    )

    return record


# ---------------------------------------------------------
# ISSUES
# ---------------------------------------------------------

@app.get("/api/runs/{run_id}/issues")
def get_issues(run_id: str):

    ensure_run_exists(run_id)

    return query(
        f"""
        SELECT
            i.issue_id,
            i.column_name,
            i.issue_type,
            i.severity,
            i.affected_count,
            i.affected_share,
            i.suitability_score,
            i.impact_score,
            i.recommendation,
            COALESCE(d.action, 'PENDING') AS status,
            i.explanation,
            i.score_evidence
        FROM {safe_table('issues')} i
        LEFT JOIN {safe_table('decisions')} d
            ON i.run_id = d.run_id
            AND i.issue_id = d.issue_id
        WHERE i.run_id = ?
        ORDER BY i.impact_score DESC
        """,
        (run_id,)
    )


# ---------------------------------------------------------
# COLUMN PROFILE
# ---------------------------------------------------------

@app.get("/api/runs/{run_id}/profile")
def get_profile(run_id: str):

    ensure_run_exists(run_id)

    return query(
        f"""
        SELECT
            column_name,
            data_type,
            non_null_count,
            null_count,
            null_share,
            distinct_count,
            sample_values,
            profile_json
        FROM {safe_table('column_profiles')}
        WHERE run_id = ?
        ORDER BY column_name
        """,
        (run_id,)
    )


# ---------------------------------------------------------
# SAVE DECISION
# ---------------------------------------------------------

@app.post("/api/runs/{run_id}/decisions")
def save_decision(
    run_id: str,
    body: DecisionInput
):

    # IMPORTANT:
    # Refuse all decision changes after execution starts.
    ensure_decisions_open(run_id)

    found = query(
        f"""
        SELECT issue_id
        FROM {safe_table('issues')}
        WHERE run_id = ?
          AND issue_id = ?
        LIMIT 1
        """,
        (
            run_id,
            body.issue_id
        )
    )

    if not found:
        raise HTTPException(
            404,
            "Issue not found for this run"
        )

    event_id = str(uuid.uuid4())

    try:

        with connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    f"""
                    MERGE INTO {safe_table('decisions')} t
                    USING (
                        SELECT
                            ? AS run_id,
                            ? AS issue_id,
                            ? AS action,
                            ? AS rationale
                    ) s
                    ON
                        t.run_id = s.run_id
                        AND t.issue_id = s.issue_id

                    WHEN MATCHED THEN UPDATE SET
                        action = s.action,
                        rationale = s.rationale,
                        updated_at = current_timestamp()

                    WHEN NOT MATCHED THEN INSERT (
                        run_id,
                        issue_id,
                        action,
                        rationale,
                        updated_at
                    )
                    VALUES (
                        s.run_id,
                        s.issue_id,
                        s.action,
                        s.rationale,
                        current_timestamp()
                    )
                    """,
                    (
                        run_id,
                        body.issue_id,
                        body.action,
                        body.rationale
                    )
                )

                cur.execute(
                    f"""
                    INSERT INTO {safe_table('audit_events')}
                    (
                        event_id,
                        run_id,
                        event_type,
                        actor,
                        details,
                        created_at
                    )
                    VALUES (?, ?, ?, ?, ?, current_timestamp())
                    """,
                    (
                        event_id,
                        run_id,
                        "DECISION",
                        "app",
                        json.dumps(body.model_dump())
                    )
                )

        return {
            "saved": True,
            "issue_id": body.issue_id,
            "action": body.action
        }

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            502,
            f"Could not save decision to Delta Lake: {exc}"
        )


# ---------------------------------------------------------
# EXECUTE CLEANING
# ---------------------------------------------------------

@app.post("/api/runs/{run_id}/execute")
def execute_run(
    run_id: str,
    body: ExecuteInput
):

    if not body.confirm:
        raise HTTPException(
            400,
            "Explicit confirmation is required"
        )

    run = get_run_record(run_id)

    # Prevent duplicate execution.
    if cleaning_has_started(run_id):
        raise HTTPException(
            409,
            "Cleaning has already been submitted for this dataset. "
            "Repeated execution is disabled. "
            "Create a new dataset run to perform a new cleaning operation."
        )

    if run.get("status") in ("QUEUED", "RUNNING"):
        raise HTTPException(
            409,
            "This run is still being processed. "
            "Wait until profiling finishes."
        )

    # Only supported approved issue types may be executed.
    decisions = query(
        f"""
        SELECT
            d.issue_id,
            d.action,
            i.issue_type
        FROM {safe_table('decisions')} d
        INNER JOIN {safe_table('issues')} i
            ON d.run_id = i.run_id
            AND d.issue_id = i.issue_id
        WHERE d.run_id = ?
          AND d.action IN ('approve', 'quarantine')
        """,
        (run_id,)
    )

    if not decisions:
        raise HTTPException(
            400,
            "Nothing to execute. Approve a supported cleaning action "
            "or quarantine a missing-value issue first."
        )

    allowed_types = {
        "WHITESPACE_VARIANTS",
        "EXACT_DUPLICATES",
        "MISSING_VALUES"
    }

    unsupported = [
        item["issue_type"]
        for item in decisions
        if item["issue_type"] not in allowed_types
    ]

    if unsupported:
        raise HTTPException(
            400,
            "Unsupported cleaning decisions found: "
            + ", ".join(sorted(set(unsupported)))
            + ". These findings must remain under investigation."
        )

    # Quarantine is currently only supported for missing values.
    invalid_quarantine = [
        item
        for item in decisions
        if (
            item["action"] == "quarantine"
            and item["issue_type"] != "MISSING_VALUES"
        )
    ]

    if invalid_quarantine:
        raise HTTPException(
            400,
            "Quarantine is currently supported only for missing-value issues."
        )

    w = workspace()

    try:

        # Submit the Databricks job first.
        # Only after successful submission do we create the permanent lock.
        response = w.jobs.run_now(
            job_id=int(JOB_ID),
            notebook_params={
                "run_id": run_id,
                "input_path": run["input_path"],
                "catalog": CATALOG,
                "schema": SCHEMA,
                "execute_cleaning": "true"
            }
        )

        # Record the successful submission.
        # This event permanently locks the run's decisions.
        with connection() as conn:
            with conn.cursor() as cur:

                cur.execute(
                    f"""
                    INSERT INTO {safe_table('audit_events')}
                    (
                        event_id,
                        run_id,
                        event_type,
                        actor,
                        details,
                        created_at
                    )
                    VALUES (?, ?, ?, ?, ?, current_timestamp())
                    """,
                    (
                        str(uuid.uuid4()),
                        run_id,
                        "CLEANING_SUBMITTED",
                        "app",
                        json.dumps({
                            "job_run_id": response.run_id,
                            "approved_decisions": len(decisions),
                            "locked": True
                        })
                    )
                )

                cur.execute(
                    f"""
                    UPDATE {safe_table('runs')}
                    SET job_run_id = ?,
                        status = 'QUEUED'
                    WHERE run_id = ?
                    """,
                    (
                        str(response.run_id),
                        run_id
                    )
                )

        return {
            "submitted": True,
            "job_run_id": response.run_id,
            "locked": True,
            "message": (
                "Cleaning submitted to Databricks. "
                "This dataset is now locked against further "
                "decision changes and repeated execution."
            )
        }

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            502,
            f"Could not submit Spark cleaning job: {exc}"
        )


# ---------------------------------------------------------
# RESULTS
# ---------------------------------------------------------

@app.get("/api/runs/{run_id}/results")
def results(
    run_id: str,
    limit: int = 100
):

    ensure_run_exists(run_id)

    limit = max(1, min(limit, 500))

    clean = query(
        f"""
        SELECT row_number, record_json
        FROM {safe_table('cleaned_rows')}
        WHERE run_id = ?
        ORDER BY row_number
        LIMIT {limit}
        """,
        (run_id,)
    )

    quarantine = query(
        f"""
        SELECT
            row_number,
            record_json,
            quarantine_reason
        FROM {safe_table('quarantine_rows')}
        WHERE run_id = ?
        ORDER BY row_number
        LIMIT {limit}
        """,
        (run_id,)
    )

    validation = query(
        f"""
        SELECT *
        FROM {safe_table('validation_reports')}
        WHERE run_id = ?
        ORDER BY created_at DESC
        LIMIT 1
        """,
        (run_id,)
    )

    return {
        "cleaned": clean,
        "quarantine": quarantine,
        "validation": validation[0] if validation else None
    }


# ---------------------------------------------------------
# EXPORT
# ---------------------------------------------------------

@app.get("/api/runs/{run_id}/export")
def export_results(
    run_id: str,
    kind: str = "cleaned"
):

    ensure_run_exists(run_id)

    if kind not in ("cleaned", "quarantine"):
        raise HTTPException(
            400,
            "kind must be cleaned or quarantine"
        )

    table = (
        "cleaned_rows"
        if kind == "cleaned"
        else "quarantine_rows"
    )

    extra = (
        ", quarantine_reason"
        if kind == "quarantine"
        else ""
    )

    rows = query(
        f"""
        SELECT row_number, record_json{extra}
        FROM {safe_table(table)}
        WHERE run_id = ?
        ORDER BY row_number
        LIMIT 50000
        """,
        (run_id,)
    )

    records = []
    columns: list[str] = []

    for row in rows:

        try:
            payload = json.loads(
                row["record_json"] or "{}"
            )

        except ValueError:
            payload = {
                "record_json": row["record_json"]
            }

        for key in payload:
            if key not in columns:
                columns.append(key)

        records.append({
            "row_number": row["row_number"],
            **payload,
            **(
                {
                    "quarantine_reason":
                        row.get("quarantine_reason")
                }
                if extra
                else {}
            )
        })

    fields = (
        ["row_number"]
        + columns
        + (
            ["quarantine_reason"]
            if extra
            else []
        )
    )

    output = io.StringIO()

    writer = csv.DictWriter(
        output,
        fieldnames=fields,
        extrasaction="ignore"
    )

    writer.writeheader()
    writer.writerows(records)

    return Response(
        content=output.getvalue(),
        media_type="text/csv",
        headers={
            "Content-Disposition":
                f"attachment; filename=autoclean_{run_id}_{kind}.csv"
        }
    )


# ---------------------------------------------------------
# AUDIT HISTORY
# ---------------------------------------------------------

@app.get("/api/runs/{run_id}/audit")
def audit(run_id: str):

    ensure_run_exists(run_id)

    return query(
        f"""
        SELECT
            event_type,
            actor,
            details,
            created_at
        FROM {safe_table('audit_events')}
        WHERE run_id = ?
        ORDER BY created_at DESC
        """,
        (run_id,)
    )


# ---------------------------------------------------------
# FRONTEND
# ---------------------------------------------------------

DIST = APP_DIR / "frontend" / "dist"

if DIST.exists():

    app.mount(
        "/assets",
        StaticFiles(directory=DIST / "assets"),
        name="assets"
    )

    @app.get("/{full_path:path}")
    def frontend(full_path: str):

        if full_path.startswith("api/"):
            raise HTTPException(
                404,
                "Unknown API route"
            )

        root = DIST.resolve()
        candidate = (DIST / full_path).resolve()

        if (
            full_path
            and candidate.is_file()
            and (
                root == candidate
                or root in candidate.parents
            )
        ):
            return FileResponse(candidate)

        return FileResponse(
            DIST / "index.html"
        )
