"""Flight SQL server for Delta Lake tables.

Requires server dependencies: pip install flydelta[server]
"""

import itertools
import logging
import os
import threading
import time
from contextlib import contextmanager
from queue import Queue
from typing import TYPE_CHECKING, Any, Generator, Iterable

import pyarrow as pa
import pyarrow.flight as flight

try:
    import duckdb
    from deltalake import DeltaTable

    SERVER_DEPS_AVAILABLE = True
except ImportError:
    SERVER_DEPS_AVAILABLE = False
    if TYPE_CHECKING:
        import duckdb
        from deltalake import DeltaTable

log = logging.getLogger(__name__)


def _check_server_deps() -> None:
    """Raise ImportError if server dependencies are not installed."""
    if not SERVER_DEPS_AVAILABLE:
        raise ImportError(
            "Server dependencies not installed. "
            "Install with: pip install flydelta[server]"
        )


def _quote(value: str) -> str:
    """Quote a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _quote_name(name: str) -> str:
    """Quote a SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def _setup_s3(conn: "duckdb.DuckDBPyConnection", uris: Iterable[str]) -> bool:
    """Create a DuckDB secret for the S3 tables from the `AWS_*` environment.

    Returns whether the credentials are temporary and DuckDB has to renew them.
    """
    env = os.environ.get
    scope = [_quote(uri) for uri in uris if uri.startswith(("s3://", "s3a://"))]
    if not scope or env("AWS_SKIP_SIGNATURE", "").lower() in ("1", "true"):
        return False
    conn.execute("INSTALL httpfs; LOAD httpfs")
    options = {"REGION": env("AWS_REGION") or env("AWS_DEFAULT_REGION")}
    temporary = not env("AWS_ACCESS_KEY_ID")
    if temporary:
        conn.execute("INSTALL aws; LOAD aws")
        # the extension would use the credentials outside of the scope as well
        conn.execute("SET aws_default_credentials = false")
        options |= {"PROVIDER": "credential_chain", "REFRESH": "auto"}
    else:
        options |= {
            "PROVIDER": "config",
            "KEY_ID": env("AWS_ACCESS_KEY_ID"),
            "SECRET": env("AWS_SECRET_ACCESS_KEY"),
            "SESSION_TOKEN": env("AWS_SESSION_TOKEN"),
        }
    if endpoint := env("AWS_ENDPOINT_URL"):
        scheme, _, host = endpoint.rpartition("://")
        options |= {
            "ENDPOINT": host.rstrip("/"),
            "URL_STYLE": "path",
            "USE_SSL": str(scheme != "http").lower(),
        }
    params = ", ".join(f"{k} {_quote(v)}" for k, v in options.items() if v)
    conn.execute(f"CREATE SECRET (TYPE s3, SCOPE [{', '.join(scope)}], {params})")
    return temporary


def _restrict_access(conn: "duckdb.DuckDBPyConnection", uris: Iterable[str]) -> None:
    """Irreversibly limit file access of all connections to the given locations."""
    allowed = ", ".join(_quote(uri.rstrip("/") + "/") for uri in uris)
    conn.execute(f"SET allowed_directories = [{allowed}]")
    conn.execute("SET enable_external_access = false")
    conn.execute("SET lock_configuration = true")


def _check_query(conn: "duckdb.DuckDBPyConnection", query: str) -> None:
    """Only allow a single SELECT statement.

    Needs the original query: `SELECT 1) LIMIT 0; DROP VIEW t; SELECT * FROM (SELECT 1`
    is valid once wrapped into a subquery.
    """
    statements = conn.extract_statements(query)
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise ValueError("Only a single SELECT statement is allowed")


class Server(flight.FlightServerBase):
    """A Flight SQL server that queries Delta Lake tables via DuckDB."""

    def __init__(
        self,
        location: str = "grpc://0.0.0.0:8815",
        tables: dict[str, str] | None = None,
        pool_size: int = 10,
        batch_size: int = 100_000,
        refresh_interval: float = 10,
        memory_limit: str | None = None,
    ):
        _check_server_deps()
        super().__init__(location)
        self.location = location
        self.tables: dict[str, str] = tables or {}
        self.batch_size = batch_size

        self._db = duckdb.connect(":memory:")
        self._db.execute("INSTALL delta; LOAD delta")
        self._db.execute("SET parquet_metadata_cache = true")
        if memory_limit:
            self._db.execute(f"SET memory_limit = {_quote(memory_limit)}")
        if _setup_s3(self._db, self.tables.values()):
            # restricted access would block renewing them
            log.warning(
                "Using temporary S3 credentials: queries can read all files that "
                "the server has access to"
            )
        else:
            _restrict_access(self._db, self.tables.values())
        self.refresh_interval = refresh_interval
        self._refresh_lock = threading.Lock()
        self._refreshed_at = time.monotonic()
        self._delta_tables: dict[str, DeltaTable] = {}
        self._versions: dict[str, tuple[str, int]] = {}
        self._attached: dict[str, list[str]] = {}
        self._alias_ids = itertools.count()
        self._reload = False
        for name, uri in self.tables.items():
            self._delta_tables[name] = DeltaTable(uri)
            self._attached[name] = []
            self._attach(name)

        self._pool: Queue[duckdb.DuckDBPyConnection] = Queue(maxsize=pool_size)
        for _ in range(pool_size):
            self._pool.put(self._db.cursor())

    def _get_version(self, name: str) -> tuple[str, int]:
        """Get table id and version. Recreating a table changes the id."""
        table = self._delta_tables[name]
        return str(table.metadata().id), table.version()

    def _attach(self, name: str) -> None:
        """Attach the current version and point the table's view to it.

        Without `PIN_SNAPSHOT`, DuckDB reloads the delta log for each query.
        """
        version = self._get_version(name)
        alias = f"{name}@{next(self._alias_ids)}"
        conn = self._db.cursor()
        conn.execute(
            f"ATTACH {_quote(self.tables[name])} AS {_quote_name(alias)} "
            "(TYPE delta, PIN_SNAPSHOT)"
        )
        conn.execute(
            f"CREATE OR REPLACE VIEW {_quote_name(name)} AS "
            f"SELECT * FROM {_quote_name(alias)}"
        )
        self._versions[name] = version
        self._attached[name].append(alias)
        # running queries may still use the previous version
        while len(self._attached[name]) > 2:
            conn.execute(f"DETACH {_quote_name(self._attached[name].pop(0))}")

    def _refresh(self) -> None:
        """Pick up new table versions, at most every `refresh_interval` seconds."""
        if time.monotonic() - self._refreshed_at < self.refresh_interval:
            return
        if not self._refresh_lock.acquire(blocking=False):
            return
        reload, self._reload = self._reload, False
        try:
            for name in self.tables:
                try:
                    self._refresh_table(name, reload)
                except Exception as e:
                    self._reload |= reload
                    log.warning(
                        "Can't refresh `%s`, using current version: %s", name, e
                    )
        finally:
            self._refreshed_at = time.monotonic()
            self._refresh_lock.release()

    def _refresh_table(self, name: str, reload: bool) -> None:
        """Attach the latest version of a table, if there is a new one.

        Only a (slower) full reload notices if the table was recreated.
        """
        if reload:
            self._delta_tables[name] = DeltaTable(self.tables[name])
        else:
            self._delta_tables[name].update_incremental()
        if self._get_version(name) != self._versions[name]:
            self._attach(name)

    @contextmanager
    def _connection(self) -> Generator["duckdb.DuckDBPyConnection", None, None]:
        """Use a connection from the pool."""
        conn = self._pool.get()
        try:
            yield conn
        except duckdb.IOException:
            # missing files: the table may have been recreated
            self._reload = True
            raise
        finally:
            self._pool.put(conn)

    def _get_schema(self, query: str) -> pa.Schema:
        """Get schema for a query without fetching data."""
        self._refresh()
        with self._connection() as conn:
            _check_query(conn, query)
            result = conn.sql(f"SELECT * FROM ({query}) LIMIT 0")
            return result.to_arrow_table().schema

    def _stream_batches(self, query: str) -> Generator[pa.RecordBatch, None, None]:
        """Stream query results as record batches."""
        with self._connection() as conn:
            reader = conn.sql(query).to_arrow_reader(self.batch_size)
            for batch in reader:
                yield batch

    def do_get(
        self, context: flight.ServerCallContext, ticket: flight.Ticket
    ) -> flight.GeneratorStream:
        """Execute a query and stream results."""
        query = ticket.ticket.decode("utf-8")
        try:
            schema = self._get_schema(query)
            return flight.GeneratorStream(schema, self._stream_batches(query))
        except Exception as e:
            raise flight.FlightServerError(f"Query error: {e}")

    def get_flight_info(
        self,
        context: flight.ServerCallContext,
        descriptor: flight.FlightDescriptor,
    ) -> flight.FlightInfo:
        """Get information about a query."""
        query = descriptor.command.decode("utf-8")

        try:
            schema = self._get_schema(query)
        except Exception as e:
            raise flight.FlightServerError(f"Query error: {e}")

        ticket = flight.Ticket(query.encode("utf-8"))
        endpoints = [flight.FlightEndpoint(ticket, [self.location])]

        return flight.FlightInfo(
            schema=schema,
            descriptor=descriptor,
            endpoints=endpoints,
            total_records=-1,
            total_bytes=-1,
        )

    def list_flights(self, context: flight.ServerCallContext, criteria: bytes) -> Any:
        """List available tables."""
        for name in self.tables:
            schema = self._get_schema(f"SELECT * FROM {_quote_name(name)}")
            descriptor = flight.FlightDescriptor.for_path(name)
            yield flight.FlightInfo(
                schema=schema,
                descriptor=descriptor,
                endpoints=[],
                total_records=-1,
                total_bytes=-1,
            )


def serve(
    host: str = "0.0.0.0",
    port: int = 8815,
    tables: dict[str, str] | None = None,
    pool_size: int = 10,
    batch_size: int = 100_000,
    refresh_interval: float = 10,
    memory_limit: str | None = None,
) -> None:
    """Start the flydelta server."""
    location = f"grpc://{host}:{port}"
    server = Server(
        location=location,
        tables=tables,
        pool_size=pool_size,
        batch_size=batch_size,
        refresh_interval=refresh_interval,
        memory_limit=memory_limit,
    )
    print(f"Starting flydelta on {location}")
    server.serve()
