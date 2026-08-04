import os
import time

import pytest


def http_get(url, **kwargs):
    """GET that skips instead of erroring when the service is not up.

    Without it `make verify` on a partially-started stand behaves
    asymmetrically: some tests skip cleanly, others raise ConnectionError.

    requests is imported here, not at module scope, so the unit tests collect
    on a host that only has the pure-python dependencies installed."""
    import requests

    try:
        return requests.get(url, timeout=kwargs.pop("timeout", 5), **kwargs)
    except requests.ConnectionError:
        pytest.skip(f"{url} unreachable - the owning service is not up")


def wait_until(fn, timeout=120, interval=3, desc=""):
    deadline = time.time() + timeout
    last_exc = None
    while time.time() < deadline:
        try:
            if fn():
                return
        except Exception as exc:  # noqa: BLE001 - poll until deadline
            last_exc = exc
        time.sleep(interval)
    raise AssertionError(f"timeout waiting for: {desc}; last error: {last_exc}")


@pytest.fixture(scope="session")
def catalog():
    from pyiceberg.catalog import load_catalog

    return load_catalog(
        "lakekeeper",
        **{
            "type": "rest",
            "uri": os.environ["DQ_ICEBERG_URI"],
            "warehouse": os.environ["DQ_ICEBERG_WAREHOUSE"],
            "s3.endpoint": os.environ["DQ_S3_ENDPOINT"],
            "s3.access-key-id": os.environ["DQ_S3_KEY"],
            "s3.secret-access-key": os.environ["DQ_S3_SECRET"],
            "s3.region": os.environ.get("DQ_S3_REGION", "local-01"),
        },
    )


@pytest.fixture(scope="session")
def pg():
    import psycopg

    conn = psycopg.connect(os.environ["DQ_PG_DSN"])
    yield conn
    conn.close()
