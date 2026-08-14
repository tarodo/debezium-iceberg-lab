"""Shared setup: point dlt's filesystem destination at Lakekeeper.

There is no separate `iceberg` destination in dlt 1.30 — `dlt.destinations`
lists filesystem, ducklake, lance and the SQL ones, and Iceberg is reached by
asking the filesystem destination for `table_format="iceberg"`. Verified on the
installed package rather than taken from the docs:

    >>> dlt.destinations.filesystem().capabilities().supported_table_formats
    [... 'iceberg' ...]

The catalog itself is configured through a TOML section rather than kwargs, and
its keys contain dots (`s3.endpoint`), which do not survive the environment
variable mapping. So the file is written here, from env, before the pipeline is
built.
"""
import os
import pathlib

DLT_DIR = pathlib.Path(os.environ.get("DLT_PROJECT_DIR", "/app")) / ".dlt"

SOURCE_TABLES = ["customers", "products", "products_on_hand", "orders"]
# products_on_hand is the one table whose key is not `id`
PRIMARY_KEYS = {
    "customers": "id",
    "products": "id",
    "orders": "id",
    "products_on_hand": "product_id",
}


def write_catalog_config() -> None:
    """Write .dlt/config.toml so the filesystem destination finds Lakekeeper."""
    uri = os.environ.get("ICEBERG_URI", "http://lakekeeper:8181/catalog")
    warehouse = os.environ.get("ICEBERG_WAREHOUSE", "lakehouse")
    endpoint = os.environ.get("S3_ENDPOINT", "http://minio:9000")
    # dlt composes the table location from bucket_url and Lakekeeper validates
    # it against the warehouse storage profile, so the two have to agree:
    # `InvalidLocation: ... is not a valid sublocation of the storage profile
    # s3://warehouse/lakehouse`
    prefix = os.environ.get("S3_KEY_PREFIX", "lakehouse")
    key = os.environ.get("S3_KEY", "minio")
    secret = os.environ.get("S3_SECRET", "minio12345")
    region = os.environ.get("S3_REGION", "local-01")

    DLT_DIR.mkdir(parents=True, exist_ok=True)
    # The filesystem destination needs its own bucket and credentials even when
    # the catalog is the one deciding table locations: without bucket_url dlt
    # falls back to the literal placeholder and Lakekeeper rejects the create
    # with `Failed to parse 'file:///app/<configure me>/...' as Location`.
    #
    # Written to BOTH files on purpose. `dlt init` leaves a secrets.toml full of
    # "<configure me>" placeholders, and secrets.toml wins over config.toml — so
    # a perfectly correct config.toml is silently shadowed, and the error names
    # the bad location rather than the file it came from.
    body = (
        f"""[destination.filesystem]
bucket_url = "s3://warehouse/{prefix}"

[destination.filesystem.credentials]
aws_access_key_id = "{key}"
aws_secret_access_key = "{secret}"
endpoint_url = "{endpoint}"
region_name = "{region}"

[iceberg_catalog]
iceberg_catalog_name = "lakekeeper"
iceberg_catalog_type = "rest"

[iceberg_catalog.iceberg_catalog_config]
type = "rest"
uri = "{uri}"
warehouse = "{warehouse}"
"s3.endpoint" = "{endpoint}"
"s3.access-key-id" = "{key}"
"s3.secret-access-key" = "{secret}"
"s3.region" = "{region}"
"s3.path-style-access" = "true"

[sources.pg_replication.credentials]
drivername = "postgresql"
"""
    )
    (DLT_DIR / "config.toml").write_text(body)
    (DLT_DIR / "secrets.toml").write_text(body)
