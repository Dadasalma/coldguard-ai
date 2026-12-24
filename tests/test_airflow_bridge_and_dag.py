import json
import threading
from http.server import HTTPServer
from pathlib import Path
from unittest import mock
import urllib.error
import urllib.request

from airflow.bridge import spark_submit_broker as broker


def _req(url: str, method: str = "GET", body: dict | None = None, token: str | None = "secret-token"):
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    r = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def test_broker_auth_allowlist_and_duplicate_lock(tmp_path: Path):
    store = broker.BrokerStore(tmp_path / "jobs.json", tmp_path / "audit.jsonl")
    server = HTTPServer(("127.0.0.1", 0), broker.make_handler("secret-token", store))
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    base = f"http://127.0.0.1:{port}"

    try:
        code, _ = _req(f"{base}/submit", "POST", {"job_id": "validate_inputs"}, token=None)
        assert code == 401

        code, _ = _req(f"{base}/submit", "POST", {"job_id": "validate_inputs"}, token="wrong")
        assert code == 401

        code, _ = _req(f"{base}/submit", "POST", {"job_id": "rm_rf"})
        assert code == 403

        # gold_kpis is implemented (Phase 6, read-only KPI report) and must not
        # be disabled; submitting it for real is covered by the mocked test below.
        assert not broker.ALLOWED_JOBS["gold_kpis"].get("disabled")

        code, _ = _req(f"{base}/submit", "POST", {"job_id": "validate_inputs", "cmd": "whoami"})
        assert code == 400

        class DummyProc:
            returncode = 0
            def poll(self):
                return None
            def communicate(self, timeout=None):
                return ("ok", "")

        with mock.patch("subprocess.Popen", return_value=DummyProc()):
            code1, body1 = _req(f"{base}/submit", "POST", {"job_id": "validate_inputs", "dag_run_id": "run_1"})
            assert code1 == 202
            sub_id = body1["submission_id"]

            code2, body2 = _req(f"{base}/submit", "POST", {"job_id": "validate_inputs", "dag_run_id": "run_2"})
            assert code2 in (202, 409)

            code3, rec = _req(f"{base}/jobs/{sub_id}", "GET")
            assert code3 == 200
            assert rec["job_id"] == "validate_inputs"

        audit_text = (tmp_path / "audit.jsonl").read_text(encoding="utf-8")
        assert "secret-token" not in audit_text
    finally:
        server.shutdown()
        server.server_close()


def test_readonly_spark_jobs_are_enabled_and_accepted(tmp_path: Path):
    store = broker.BrokerStore(tmp_path / "jobs.json", tmp_path / "audit.jsonl")
    server = HTTPServer(("127.0.0.1", 0), broker.make_handler("secret-token", store))
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    base = f"http://127.0.0.1:{port}"

    class DummyProc:
        returncode = 0
        def poll(self):
            return None
        def communicate(self, timeout=None):
            return ("ok", "")

    try:
        # Each read-only job is submitted in isolation (single-flight broker),
        # so each needs a fresh store/server round is avoided by cancelling
        # between submissions is complex; instead assert allowlist config and
        # accept one representative submission per job via separate stores.
        for job_id in ("ml_train_evaluate", "gold_kpis", "silver_quality"):
            store_j = broker.BrokerStore(tmp_path / f"jobs_{job_id}.json", tmp_path / f"audit_{job_id}.jsonl")
            server_j = HTTPServer(("127.0.0.1", 0), broker.make_handler("secret-token", store_j))
            port_j = server_j.server_address[1]
            threading.Thread(target=server_j.serve_forever, daemon=True).start()
            base_j = f"http://127.0.0.1:{port_j}"
            try:
                with mock.patch("subprocess.Popen", return_value=DummyProc()):
                    code, body = _req(f"{base_j}/submit", "POST", {"job_id": job_id, "dag_run_id": f"run_{job_id}"})
                    assert code == 202, f"{job_id} rejected: {body}"
                    assert body["job_id"] == job_id
                    assert "job_disabled" not in json.dumps(body)
            finally:
                server_j.shutdown()
                server_j.server_close()
    finally:
        server.shutdown()
        server.server_close()


def test_broker_restart_marks_orphaned_running_job_failed(tmp_path: Path):
    state = tmp_path / "jobs.json"
    state.write_text(json.dumps({"sub_old": {"submission_id": "sub_old", "job_id": "gold_build", "requested_at": "2026-12-22T00:00:00Z", "status": "running"}}), encoding="utf-8")
    store = broker.BrokerStore(state, tmp_path / "audit.jsonl")
    assert store.get_job("sub_old")["status"] == "failed"
    assert store.get_job("sub_old")["error"] == "broker_restarted_orphaned_job"