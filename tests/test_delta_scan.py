import shutil
import threading
import time
from contextlib import contextmanager

import duckdb
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from pyarrow.flight import FlightServerError

from flydelta import Client, Server
from flydelta.server import _setup_s3

PORT = 18817


@contextmanager
def serve(**tables):
    location = f"grpc://127.0.0.1:{PORT}"
    server = Server(location=location, tables=tables, refresh_interval=0)
    threading.Thread(target=server.serve, daemon=True).start()
    time.sleep(0.5)
    try:
        with Client(location) as client:
            yield client
    finally:
        server.shutdown()


@pytest.fixture
def uri(tmp_path):
    uri = str(tmp_path / "it's a table")
    data = {"id": ["a", "b", "c", "d"], "year": [2020, 2020, 2021, None]}
    write_deltalake(uri, pa.table(data), partition_by=["year"])
    return uri


def append(uri, id="e", year=2022):
    write_deltalake(uri, pa.table({"id": [id], "year": [year]}), mode="append")


def count(client, where="true"):
    result = client.query(f"SELECT count(*) AS c FROM t WHERE {where}")
    return result.column("c")[0].as_py()


def test_new_data_is_visible_without_restart(uri):
    with serve(t=uri) as client:
        assert count(client) == 4
        append(uri)
        assert count(client) == 5
        DeltaTable(uri).delete("year = 2020")
        assert count(client) == 3


@pytest.mark.parametrize("operation", ["compact", "z_order"])
def test_string_filter_after_optimize(uri, operation):
    append(uri, year=2020)
    optimize = DeltaTable(uri).optimize
    optimize.compact() if operation == "compact" else optimize.z_order(["id"])
    with serve(t=uri) as client:
        assert count(client, "id = 'a'") == 1
        assert count(client, "id IN ('a', 'c')") == 2


def test_partition_types(uri):
    with serve(t=uri) as client:
        result = client.query("SELECT id, year FROM t ORDER BY id")
        assert result.column("year").to_pylist() == [2020, 2020, 2021, None]
        assert pa.types.is_integer(result.schema.field("year").type)


def test_queries_during_updates(uri):
    with serve(t=uri) as client:
        errors = []

        def query():
            try:
                with Client(client.location) as other:
                    for _ in range(30):
                        assert count(other) >= 4
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=query) for _ in range(6)]
        for thread in threads:
            thread.start()
        for i in range(15):
            append(uri, year=i)
        for thread in threads:
            thread.join()
        assert errors == []
        assert count(client) == 19


def test_failed_refresh_uses_current_version(uri, monkeypatch, caplog):
    def fail(self):
        raise OSError("unavailable")

    with serve(t=uri) as client:
        append(uri)
        with monkeypatch.context() as patch:
            patch.setattr(DeltaTable, "update_incremental", fail)
            assert count(client) == 4
        assert "Can't refresh `t`" in caplog.text
        assert count(client) == 5


def test_failed_attach_is_retried(uri, monkeypatch):
    server = Server("grpc://127.0.0.1:0", tables={"t": uri}, refresh_interval=0)
    try:
        append(uri)
        attach = server._attach

        def fail(name):
            raise duckdb.IOException("unavailable")

        monkeypatch.setattr(server, "_attach", fail)
        server._refresh()
        monkeypatch.setattr(server, "_attach", attach)
        server._refresh()
        batches = server._stream_batches("SELECT * FROM t")
        assert sum(batch.num_rows for batch in batches) == 5
    finally:
        server.shutdown()


def test_failed_refresh_does_not_affect_other_tables(uri, tmp_path):
    other = str(tmp_path / "other")
    write_deltalake(other, pa.table({"id": ["a"], "year": [2020]}))
    with serve(broken=other, t=uri) as client:
        shutil.rmtree(other)
        with pytest.raises(FlightServerError):
            client.query("SELECT * FROM broken")
        append(uri)
        assert count(client) == 5


@pytest.mark.parametrize("versions", [1, 2, 3, 5])
def test_recreated_table(uri, versions):
    """The first query may fail, the next one uses the new table."""
    append(uri)
    append(uri)
    with serve(t=uri) as client:
        assert count(client, "id > ''") == 6
        shutil.rmtree(uri)
        for _ in range(versions):
            append(uri, "new")
        try:
            count(client, "id > ''")
        except FlightServerError:
            pass
        assert count(client, "id = 'new'") == versions
        assert count(client) == versions


def test_memory_limit(uri):
    server = Server("grpc://127.0.0.1:0", tables={"t": uri}, memory_limit="1GiB")
    try:
        query = "SELECT current_setting('memory_limit') AS m"
        (batch,) = server._stream_batches(query)
        assert batch.column("m")[0].as_py() == "1.0 GiB"
    finally:
        server.shutdown()


@pytest.fixture
def aws_env(monkeypatch):
    for key in ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY", "SESSION_TOKEN", "PROFILE"):
        monkeypatch.delenv(f"AWS_{key}", raising=False)
    monkeypatch.delenv("AWS_SKIP_SIGNATURE", raising=False)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_REGION", "eu-central-1")
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:9000")
    return monkeypatch


def secrets(*uris):
    conn = duckdb.connect()
    renew = _setup_s3(conn, uris)
    # the aws extension adds placeholders with the provider "lazy"
    query = """SELECT provider, scope, secret_string FROM duckdb_secrets()
        WHERE provider != 'lazy'"""
    assert conn.execute("FROM which_secret('s3://other/t', 's3')").fetchall() == []
    result = conn.execute(query).fetchall()
    assert renew == any(provider == "credential_chain" for provider, *_ in result)
    return result


def test_s3_static_credentials(aws_env):
    aws_env.setenv("AWS_ACCESS_KEY_ID", "key")
    aws_env.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    assert secrets("/data/local") == []
    ((provider, scope, secret),) = secrets("s3://bucket/t", "/data/local")
    assert provider == "config"
    assert scope == ["s3://bucket/t"]
    assert "key_id=key;" in secret
    assert "endpoint=localhost:9000" in secret
    assert "region=eu-central-1" in secret


def test_s3_credential_chain(aws_env, tmp_path):
    credentials = tmp_path / "credentials"
    credentials.write_text(
        "[default]\naws_access_key_id = from-profile\naws_secret_access_key = secret\n"
    )
    aws_env.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials))
    ((provider, scope, secret),) = secrets("s3://bucket/t")
    assert provider == "credential_chain"
    assert scope == ["s3://bucket/t"]
    assert "key_id=from-profile;" in secret
    assert "endpoint=localhost:9000" in secret


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM t WHERE id IN (SELECT id FROM t WHERE year = 2020)",
        "WITH a AS (SELECT * FROM t) SELECT * FROM a UNION ALL SELECT * FROM t",
        "FROM t",
        "SHOW TABLES",
    ],
)
def test_allowed_queries(uri, query):
    with serve(t=uri) as client:
        assert client.query(query).num_rows > 0


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1) LIMIT 0; DROP VIEW t; SELECT * FROM (SELECT 1",
        "SELECT 1; DROP VIEW t",
        "DROP VIEW t",
        "SET threads = 1",
        "CREATE TABLE x AS SELECT 1",
        "COPY (SELECT * FROM t) TO '{uri}/x.csv'",
        "WITH a AS (DELETE FROM t RETURNING *) SELECT * FROM a",
    ],
)
def test_rejected_queries(uri, query):
    with serve(t=uri) as client:
        with pytest.raises(FlightServerError):
            client.query(query.format(uri=uri.replace("'", "''")))
        assert count(client) == 4
        assert client.query("SHOW TABLES").num_rows == 1


def test_no_access_to_other_files(uri, tmp_path):
    (tmp_path / "secret.csv").write_text("a\n1\n")
    # shares the prefix with the table
    write_deltalake(uri + "2", pa.table({"id": ["a"]}))
    with serve(t=uri) as client:
        path = uri.replace("'", "''")
        for source in (
            f"read_csv('{tmp_path}/secret.csv')",
            f"read_csv('{path}/../secret.csv')",
            f"delta_scan('{path}2')",
            "read_text('/proc/self/environ')",
            "'https://example.com/x.csv'",
        ):
            with pytest.raises(FlightServerError, match="disabled by configuration"):
                client.query(f"SELECT * FROM {source}")
        assert count(client) == 4


def test_temporary_credentials_are_not_restricted(uri, monkeypatch, caplog):
    monkeypatch.setattr("flydelta.server._setup_s3", lambda *_: True)
    with serve(t=uri) as client:
        assert "temporary S3 credentials" in caplog.text
        query = "SELECT current_setting('enable_external_access') AS e"
        assert client.query(query).column("e")[0].as_py() is True
