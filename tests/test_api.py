import json

import pytest

pytest.importorskip("databricks.sdk")
from fastapi.testclient import TestClient  # noqa: E402

import main  # noqa: E402


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setattr(main, "WAREHOUSE_ID", "wh")
    monkeypatch.setattr(main, "JOB_ID", "123")
    monkeypatch.setattr(main, "VOLUME", "/Volumes/main/autoclean/uploads")
    return TestClient(main.app)


def test_volume_path_accepts_dotted_name():
    assert main._volume_path("main.autoclean.uploads") == "/Volumes/main/autoclean/uploads"
    assert main._volume_path("/Volumes/a/b/c") == "/Volumes/a/b/c"


def test_health_reports_configuration(client):
    body = client.get("/api/health").json()
    assert body["databricks_configured"] is True and body["local_processing"] is False


def test_execute_refuses_when_nothing_is_approved(client, monkeypatch):
    def fake_query(statement, params=()):
        if "FROM `main`.`autoclean`.`runs`" in statement:
            return [{"input_path": "/Volumes/x", "status": "PROFILED"}]
        return [{"n": 0}]
    monkeypatch.setattr(main, "query", fake_query)
    r = client.post("/api/runs/abc/execute", json={"confirm": True})
    assert r.status_code == 400


def test_execute_refuses_while_running(client, monkeypatch):
    monkeypatch.setattr(main, "query", lambda s, p=(): [{"input_path": "/Volumes/x", "status": "RUNNING"}])
    assert client.post("/api/runs/abc/execute", json={"confirm": True}).status_code == 409


def test_export_expands_json_into_columns(client, monkeypatch):
    rows = [{"row_number": 1, "record_json": json.dumps({"a": "1", "b": "x"})},
            {"row_number": 2, "record_json": json.dumps({"a": "2", "b": "y"})}]
    monkeypatch.setattr(main, "query", lambda s, p=(): rows)
    text = client.get("/api/runs/abc/export?kind=cleaned").text.splitlines()
    assert text[0] == "row_number,a,b" and text[1] == "1,1,x"


def test_decision_rejects_unknown_action(client):
    r = client.post("/api/runs/abc/decisions", json={"issue_id": "i", "action": "delete_everything"})
    assert r.status_code == 422


class _FakeFiles:
    def __init__(self, fail=False):
        self.fail, self.deleted = fail, []

    def upload(self, path, contents=None, overwrite=False):
        if self.fail:
            raise PermissionError("PERMISSION_DENIED: WRITE VOLUME")

    def delete(self, path):
        self.deleted.append(path)


class _FakeWorkspace:
    def __init__(self, fail_volume=False, notebook="/Users/x/01_process_run"):
        from types import SimpleNamespace as NS
        self.files = _FakeFiles(fail_volume)
        self.current_user = NS(me=lambda: NS(display_name="autoclean-studio", user_name="1234-app-id"))
        task = NS(notebook_task=NS(notebook_path=notebook))
        self.jobs = NS(get=lambda job_id: NS(settings=NS(name="AutoClean", tasks=[task]), run_as_user_name=None))


def _fake_connection():
    from contextlib import contextmanager
    from types import SimpleNamespace as NS

    @contextmanager
    def cm():
        yield NS(cursor=lambda: _cursor())

    @contextmanager
    def _cursor():
        yield NS(execute=lambda *a, **k: None)
    return cm()


def test_diagnostics_all_pass(client, monkeypatch):
    monkeypatch.setattr(main, "workspace", lambda: _FakeWorkspace())
    monkeypatch.setattr(main, "query", lambda s, p=(): [{"ok": 1}])
    monkeypatch.setattr(main, "connection", _fake_connection)
    body = client.get("/api/diagnostics").json()
    assert body["ok"] is True, body
    assert any("1234-app-id" in c["detail"] for c in body["checks"])


def test_diagnostics_reports_volume_permission_failure_with_fix(client, monkeypatch):
    monkeypatch.setattr(main, "workspace", lambda: _FakeWorkspace(fail_volume=True))
    monkeypatch.setattr(main, "query", lambda s, p=(): [{"ok": 1}])
    monkeypatch.setattr(main, "connection", _fake_connection)
    body = client.get("/api/diagnostics").json()
    vol = next(c for c in body["checks"] if c["name"] == "Volume write access")
    assert body["ok"] is False and vol["ok"] is False and "read and write" in vol["fix"]


def test_diagnostics_detects_wrong_job_notebook(client, monkeypatch):
    monkeypatch.setattr(main, "workspace", lambda: _FakeWorkspace(notebook="/Users/x/other"))
    monkeypatch.setattr(main, "query", lambda s, p=(): [{"ok": 1}])
    monkeypatch.setattr(main, "connection", _fake_connection)
    job = next(c for c in client.get("/api/diagnostics").json()["checks"] if c["name"] == "Processing job")
    assert job["ok"] is False


def test_diagnostics_when_unconfigured(monkeypatch):
    monkeypatch.setattr(main, "WAREHOUSE_ID", "")
    body = TestClient(main.app).get("/api/diagnostics").json()
    assert body["ok"] is False and "DATABRICKS_WAREHOUSE_ID" in body["checks"][0]["detail"]
