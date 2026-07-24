import pytest
import requests
from conftest import wait_until


def _get(url, **kwargs):
    try:
        return requests.get(url, timeout=5, **kwargs)
    except requests.ConnectionError:
        pytest.skip(f"{url} unreachable - observability profile is not up")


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
    resp = _get("http://dq-runner:8000/metrics")
    assert "dq_cycles_total" in resp.text
    assert "dq_rowcount_diff" in resp.text
    assert "dq_staging_lag_events" in resp.text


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
