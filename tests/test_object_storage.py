"""Parquet sink end to end on a local folder and, opt-in, on S3, Azure Blob and GCS emulators in Docker.

The emulator runs are skipped unless DATA_API_DOCKER_TESTS=1 and Docker is running:

    DATA_API_DOCKER_TESTS=1 pytest tests/test_object_storage.py

They start adobe/s3mock (S3 API), Azurite (Azure Blob API) and fsouza/fake-gcs-server (GCS API)
containers on free ports and stop them afterwards. The Azure run needs the azure extra and the GCS
run the gcs extra.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
import uuid
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from moveworks_data_api.cli import main
from moveworks_data_api.schema import ENTITIES
from moveworks_data_api.sinks.duckdb_sink import DuckDBSink
from moveworks_data_api.sinks.parquet_sink import ParquetSink
from moveworks_data_api.sync import LoadOptions, read_sample_payload, run_sync

SAMPLE = Path(__file__).resolve().parent.parent / "sample_data"
CUTOFF = "2026-10-26"
NOW = datetime(2026, 11, 20)
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
S3_IMAGE = os.environ.get("DATA_API_S3_IMAGE", "adobe/s3mock:latest")
AZURITE_IMAGE = os.environ.get("DATA_API_AZURITE_IMAGE", "mcr.microsoft.com/azure-storage/azurite:latest")
GCS_IMAGE = os.environ.get("DATA_API_GCS_IMAGE", "fsouza/fake-gcs-server:latest")


class ScriptedClient:
    def __init__(self, data):
        self.data = data
        self.filters: dict[str, list] = {}

    def iter_pages(self, entity, filter_expr=None):
        self.filters.setdefault(entity, []).append(filter_expr)
        records = self.data.get(entity, [])
        for i in range(0, max(len(records), 1), 500):
            yield type("Page", (), {"records": records[i : i + 500]})()


def two_runs():
    """Run 1: records created before the cutoff. Run 2: the rest, plus newer versions of some of run 1."""
    first, second = {}, {}
    for name, entity in ENTITIES.items():
        rows = read_sample_payload(SAMPLE, name)["value"]
        key = entity.partition_column
        early = [r for r in rows if (r.get(key) or "") < CUTOFF]
        late = [r for r in rows if (r.get(key) or "") >= CUTOFF]
        updated = [{**r, "last_updated_time": "2026-11-20T03:41:00.000Z"} for r in early[::10]]
        first[name], second[name] = early, late + updated
    return first, second


def sync_twice(sink):
    first, second = two_runs()
    options = LoadOptions(keep_raw=True)
    assert run_sync(ScriptedClient(first), sink, options=options, now=lambda: NOW).ok
    client = ScriptedClient(second)
    assert run_sync(client, sink, options=options, now=lambda: NOW).ok
    for name, rows in first.items():
        if rows:
            assert client.filters[name][0].startswith("last_updated_time ge"), name


def counts(sink) -> dict[str, tuple[int, int]]:
    out = {}
    for entity in ENTITIES.values():
        sql = f"SELECT count(*), count(DISTINCT id || CAST(last_updated_time AS VARCHAR)) FROM {entity.table}"
        out[entity.table] = tuple(sink.query(sql)[1][0])
    return out


def read_back(con: duckdb.DuckDBPyConnection, root: str) -> dict[str, int]:
    """Apply the documented dedup rule with plain DuckDB, outside the sink."""
    out = {}
    for entity in ENTITIES.values():
        out[entity.table] = con.execute(
            f"""
            SELECT count(*) FROM (
                SELECT * FROM read_parquet('{root}/{entity.table}/*/*.parquet', hive_partitioning = true)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY {entity.cursor} DESC, _loaded_at DESC) = 1
            )
            """
        ).fetchall()[0][0]
    return out


def file_rows(con: duckdb.DuckDBPyConnection, root: str, table: str) -> int:
    return con.execute(f"SELECT count(*) FROM read_parquet('{root}/{table}/*/*.parquet')").fetchall()[0][0]


@pytest.fixture(scope="module")
def expected():
    sink = DuckDBSink(":memory:")
    sync_twice(sink)
    result = counts(sink)
    sink.close()
    return result


def check(sink, con, root, expected):
    sync_twice(sink)
    assert counts(sink) == expected
    assert read_back(con, root) == {table: n for table, (n, _) in expected.items()}
    # Append-only: the second run wrote new files next to the first run's, so the files hold duplicates.
    assert file_rows(con, root, "interactions") > expected["interactions"][0]
    state = con.execute(f"SELECT count(*) FROM read_parquet('{root}/_state/sync_state.parquet')").fetchall()
    assert state == [(len(ENTITIES),)]


def test_local_folder(tmp_path, expected):
    root = str(tmp_path / "lake")
    sink = ParquetSink(root)
    check(sink, duckdb.connect(), root, expected)
    sink.close()


# ----- emulators in Docker -----


def docker_ready() -> bool:
    if os.environ.get("DATA_API_DOCKER_TESTS") != "1" or not shutil.which("docker"):
        return False
    return subprocess.run(["docker", "info"], capture_output=True).returncode == 0


needs_docker = pytest.mark.skipif(
    not docker_ready(), reason="set DATA_API_DOCKER_TESTS=1 with Docker running"
)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(port: int, timeout: float = 60) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                time.sleep(3)
                return
        time.sleep(0.5)
    raise TimeoutError(f"nothing listening on {port}")


def start_container(image: str, port: int, inner: int, *args: str, env: dict[str, str] | None = None) -> str:
    name = f"data-api-test-{uuid.uuid4().hex[:8]}"
    flags = [f"-e{k}={v}" for k, v in (env or {}).items()]
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            name,
            "-p",
            f"127.0.0.1:{port}:{inner}",
            *flags,
            image,
            *args,
        ],
        check=True,
        capture_output=True,
    )
    wait_for(port)
    return name


def stop_container(name: str) -> None:
    subprocess.run(["docker", "stop", name], capture_output=True)


@needs_docker
def test_s3_emulator(expected, monkeypatch):
    port = free_port()
    name = start_container(
        S3_IMAGE, port, 9090, env={"COM_ADOBE_TESTING_S3MOCK_STORE_INITIAL_BUCKETS": "lake"}
    )
    try:
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
        settings = {"s3_endpoint": f"http://127.0.0.1:{port}", "s3_region": "us-east-1"}
        root = "s3://lake/moveworks"
        sink = ParquetSink(root, settings)
        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            "CREATE SECRET (TYPE s3, KEY_ID 'test', SECRET 'test', REGION 'us-east-1', "
            f"ENDPOINT '127.0.0.1:{port}', URL_STYLE 'path', USE_SSL false)"
        )
        check(sink, con, root, expected)
        sink.close()

        monkeypatch.setenv("MOVEWORKS_DATA_API_LAKE_S3_ENDPOINT", settings["s3_endpoint"])
        monkeypatch.setenv("MOVEWORKS_DATA_API_LAKE_S3_REGION", settings["s3_region"])
        assert main(["load-sample", "--parquet-root", "s3://lake/sample"]) == 0
        assert file_rows(con, "s3://lake/sample", "users") > 0
    finally:
        stop_container(name)


# The ADLS Gen2 and OneLake form names the account in the URL; the state file must still be found.
@needs_docker
@pytest.mark.parametrize(
    "root", ["az://lake/moveworks", "abfss://lake@devstoreaccount1.dfs.core.windows.net/moveworks"]
)
def test_azure_emulator(expected, monkeypatch, root):
    adlfs = pytest.importorskip("adlfs")
    # fsspec caches filesystems by arguments, so a cached one would still point at an earlier container.
    adlfs.AzureBlobFileSystem.clear_instance_cache()
    port = free_port()
    args = ("azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck", "--loose")
    name = start_container(AZURITE_IMAGE, port, 10000, *args)
    try:
        monkeypatch.setenv(
            "AZURE_STORAGE_CONNECTION_STRING",
            f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={AZURITE_KEY};"
            f"BlobEndpoint=http://127.0.0.1:{port}/devstoreaccount1;",
        )
        fs = adlfs.AzureBlobFileSystem()
        fs.mkdir("lake")
        sink = ParquetSink(root)
        con = duckdb.connect()
        con.register_filesystem(adlfs.AzureBlobFileSystem())
        check(sink, con, root, expected)
        sink.close()
    finally:
        stop_container(name)


@needs_docker
def test_gcs_emulator(expected, monkeypatch):
    # gcsfs otherwise probes each bucket's type over gRPC with TLS, which the emulator does not serve.
    monkeypatch.setenv("GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT", "false")
    gcsfs = pytest.importorskip("gcsfs")
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    args = ("-scheme", "http", "-port", "4443", "-public-host", f"127.0.0.1:{port}", "-external-url", url)
    name = start_container(GCS_IMAGE, port, 4443, *args)
    try:

        def filesystem():
            return gcsfs.GCSFileSystem(endpoint_url=url, token="anon", project="test")

        filesystem().mkdir("lake")
        root = "gs://lake/moveworks"
        sink = ParquetSink(root, filesystem=filesystem())
        con = duckdb.connect()
        con.register_filesystem(filesystem())
        check(sink, con, root, expected)
        sink.close()
    finally:
        stop_container(name)
