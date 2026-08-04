from conftest import http_get as _get
from conftest import wait_until


def test_prometheus_targets_up():
    def all_up():
        resp = _get("http://prometheus:9090/api/v1/targets")
        health = {
            t["labels"]["job"]: t["health"]
            for t in resp.json()["data"]["activeTargets"]
        }
        return (
            health.get("dq-runner") == "up"
            and health.get("debezium-connector") == "up"
            and health.get("debezium-quarkus") == "up"
        )

    wait_until(all_up, timeout=90, desc="prometheus targets healthy")


def test_dq_metrics_exposed():
    # asserting on the bare metric name passes before the first successful
    # cycle: prometheus_client prints # HELP/# TYPE with zero samples. Require
    # an actual labelled sample instead.
    def sample_present():
        resp = _get("http://dq-runner:8000/metrics")
        return any(
            line.startswith("dq_rowcount_diff{") for line in resp.text.splitlines()
        )

    wait_until(sample_present, timeout=90, desc="dq-runner reports a rowcount sample")


def test_dq_key_check_reported():
    """The keys check is the only one that sees a row missing from the lake."""

    def sample_present():
        resp = _get("http://dq-runner:8000/metrics")
        return any(
            line.startswith('dq_check_ok{check="keys"') for line in resp.text.splitlines()
        )

    wait_until(sample_present, timeout=90, desc="dq-runner reports the keys check")


def test_grafana_dashboard_provisioned():
    resp = _get(
        "http://grafana:3000/api/dashboards/uid/cdc-stand", auth=("admin", "admin")
    )
    assert resp.status_code == 200


def test_marquez_has_dq_job():
    def job_present():
        resp = _get("http://marquez:5000/api/v1/namespaces/cdc-stand/jobs")
        if resp.status_code != 200:
            return False
        return "dq_check" in [j["name"] for j in resp.json().get("jobs", [])]

    wait_until(job_present, timeout=120, desc="dq_check job appears in marquez")
