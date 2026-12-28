"""PostgreSQL wire conformance for Phlump's pinned socket bridge.

The framing and delayed-reader workloads originate in Episodic PR #503.
These tests run the installed Phlump manager, not Episodic's staged server.
"""

import asyncio
import concurrent.futures
import itertools
import json
import socket
import struct
import time

from importlib.resources import files
from pathlib import Path

import hypothesis
import hypothesis.strategies as st
import pytest

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager


_TIMEOUT = 30.0
_GAP = 0.002


def _message(kind: bytes, text: str) -> bytes:
    body = text.encode() + b"\0"
    return kind + struct.pack("!I", len(body) + 4) + body


def _query(sql: str) -> bytes:
    return _message(b"Q", sql)


def _frame(kind: bytes, body: bytes) -> bytes:
    return kind + struct.pack("!I", len(body) + 4) + body


def _prepare_and_execute(name: str, portal: str, sql: str) -> bytes:
    parse = _frame(b"P", name.encode() + b"\0" + sql.encode() + b"\0\0\0")
    bind = _frame(b"B", portal.encode() + b"\0" + name.encode() + b"\0" + b"\0" * 6)
    execute = _frame(b"E", portal.encode() + b"\0" + struct.pack("!I", 0))
    return parse + bind + execute + _frame(b"S", b"")


def _execute_prepared(name: str, portal: str) -> bytes:
    bind = _frame(b"B", portal.encode() + b"\0" + name.encode() + b"\0" + b"\0" * 6)
    execute = _frame(b"E", portal.encode() + b"\0" + struct.pack("!I", 0))
    return bind + execute + _frame(b"S", b"")


def test_raw_startup_and_query(bridge: PGliteConfig) -> None:
    """A fresh client completes startup and a simple query."""
    with WireClient(bridge) as client:
        client.socket.sendall(_query("SELECT 42"))
        assert client.read_rows() == ["42"]


def test_exact_candidate_manifest(bridge: PGliteConfig) -> None:
    """CI cannot silently run Episodic's staged bridge or another Node pin."""
    assert bridge.work_dir is not None
    work_dir = Path(bridge.work_dir)
    manifest = json.loads((work_dir / "package.json").read_text())
    expected = {
        "@electric-sql/pglite": "0.5.17",
        "@electric-sql/pglite-socket": "0.2.20",
    }
    for package, version in expected.items():
        assert manifest["dependencies"][package] == version
        installed = json.loads(
            (work_dir / "node_modules" / package / "package.json").read_text()
        )
        assert installed["version"] == version
    script = (work_dir / "pglite_manager.js").read_text()
    assert "PGLiteSocketServer" in script
    assert "installTerminateAdapter(server)" in script
    adapter = files("py_pglite").joinpath("termination_adapter.js").read_text().strip()
    assert adapter in script


def test_fragmented_startup_header(bridge: PGliteConfig) -> None:
    """Startup survives splits before and within its protocol-version field."""
    client = WireClient(bridge)
    try:
        client.startup([1, 4, 5, 7])
        client.socket.sendall(_query("SELECT 'ready'"))
        assert client.read_rows() == ["ready"]
    finally:
        client.__exit__(None, None, None)


def test_ssl_refusal_then_graceful_close(bridge: PGliteConfig) -> None:
    """The unframed SSL refusal must not confuse reply accounting."""
    client = WireClient(bridge)
    try:
        client.socket.sendall(struct.pack("!II", 8, 80877103))
        assert client.socket.recv(1) == b"N"
        client.startup([])
        client.socket.sendall(_query("SELECT 1") + b"X\0\0\0\4")
        assert client.read_rows() == ["1"]
        assert client.socket.recv(1) == b""
    finally:
        client.__exit__(None, None, None)


class WireProtocolError(Exception):
    """A PostgreSQL ErrorResponse, retaining the original wire fields."""

    def __init__(self, body: bytes) -> None:
        self.body = body
        super().__init__(repr(body))


class WireClient:
    """Minimal protocol client that preserves write and read boundaries."""

    def __init__(self, config: PGliteConfig) -> None:
        if config.use_tcp:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            address: str | tuple[str, int] = (config.tcp_host, config.tcp_port)
        else:
            self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            address = config.socket_path
        self.socket.settimeout(_TIMEOUT)
        self.socket.connect(address)
        self.stream = self.socket.makefile("rb")

    def __enter__(self) -> "WireClient":
        self.startup([])
        return self

    def startup(self, cuts: list[int]) -> None:
        """Start a session while controlling startup write boundaries."""
        body = struct.pack("!I", 196_608) + b"user\0postgres\0database\0postgres\0\0"
        frame = struct.pack("!I", len(body) + 4) + body
        for start, end in itertools.pairwise([0, *cuts, len(frame)]):
            self.socket.sendall(frame[start:end])
            if cuts:
                time.sleep(_GAP)
        kind, payload = self._read_message()
        assert kind == b"R", (kind, payload)
        # Episodic's staged bridge asks for a password; the maintained socket
        # bridge sends AuthenticationOk immediately.
        if payload == struct.pack("!I", 3):
            self.socket.sendall(_message(b"p", "unchecked"))
        else:
            assert payload == struct.pack("!I", 0), payload
        self.read_rows()

    def __exit__(self, *_exc_info: object) -> None:
        self.stream.close()
        self.socket.close()

    def _read_message(self) -> tuple[bytes, bytes]:
        header = self.stream.read(5)
        assert len(header) == 5, header
        kind, length = struct.unpack("!cI", header)
        body = self.stream.read(length - 4)
        assert len(body) == length - 4, (kind, length)
        if kind == b"E":
            raise WireProtocolError(body)
        return kind, body

    def read_rows(self) -> list[str | None]:
        rows: list[str | None] = []
        while True:
            kind, body = self._read_message()
            if kind == b"Z":
                return rows
            if kind == b"D":
                (size,) = struct.unpack_from("!i", body, 2)
                rows.append(None if size < 0 else body[6 : 6 + size].decode())


def _bridge_config(
    use_tcp: bool, tmp_path_factory: pytest.TempPathFactory
) -> PGliteConfig:
    """Create one private work directory and endpoint."""
    work_dir = tmp_path_factory.mktemp("wire-bridge")
    socket_dir = tmp_path_factory.mktemp("wire-socket")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as port_socket:
        port_socket.bind(("127.0.0.1", 0))
        port = port_socket.getsockname()[1]
    return PGliteConfig(
        use_tcp=use_tcp,
        tcp_port=port,
        socket_path=str(socket_dir / ".s.PGSQL.5432"),
        work_dir=work_dir,
    )


@pytest.fixture(scope="module", params=[False, True], ids=["unix", "tcp"])
def bridge(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory):
    """Run the exact production bridge with a private endpoint per transport."""
    config = _bridge_config(request.param, tmp_path_factory)
    with PGliteManager(config):
        yield config


@pytest.fixture(params=[False, True], ids=["unix", "tcp"])
def capacity_bridge(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
):
    """Isolate socket-cap experiments from the ordinary shared test server."""
    config = _bridge_config(request.param, tmp_path_factory)
    with PGliteManager(config):
        yield config


@hypothesis.settings(
    max_examples=12,
    deadline=None,
    derandomize=True,
    print_blob=True,
    suppress_health_check=[hypothesis.HealthCheck.function_scoped_fixture],
)
@hypothesis.given(
    lengths=st.lists(st.integers(0, 200_000), min_size=1, max_size=3),
    cuts=st.lists(st.floats(0, 1), max_size=6),
)
def test_split_points_preserve_replies(
    bridge: PGliteConfig, lengths: list[int], cuts: list[float]
) -> None:
    """Framing and coalescing cannot alter independently expected replies."""
    values = [letter * length for letter, length in zip("abc", lengths, strict=False)]
    stream = b"".join(_query(f"SELECT '{value}'") for value in values)
    bounds = [0, *sorted(int(cut * len(stream)) for cut in cuts), len(stream)]
    with WireClient(bridge) as client:
        for start, end in itertools.pairwise(bounds):
            client.socket.sendall(stream[start:end])
            time.sleep(_GAP)
        replies = [client.read_rows() for _ in values]
    assert replies == [[value] for value in values]


@hypothesis.settings(
    max_examples=8,
    deadline=None,
    derandomize=True,
    print_blob=True,
    suppress_health_check=[hypothesis.HealthCheck.function_scoped_fixture],
)
@hypothesis.given(cuts=st.lists(st.floats(0, 1), max_size=8))
def test_fragmented_extended_query(bridge: PGliteConfig, cuts: list[float]) -> None:
    """Parse, Bind, Execute and Sync survive arbitrary typed-message cuts."""
    expected = "e" * 16_384
    stream = _prepare_and_execute("", "", f"SELECT '{expected}'")
    bounds = [0, *sorted(int(cut * len(stream)) for cut in cuts), len(stream)]
    with WireClient(bridge) as client:
        for start, end in itertools.pairwise(bounds):
            client.socket.sendall(stream[start:end])
            time.sleep(_GAP)
        assert client.read_rows() == [expected]


def test_delayed_reader_owns_all_replies(bridge: PGliteConfig) -> None:
    """Each one-megabyte reply must survive later queries and blocked writes."""
    with WireClient(bridge) as client:
        for letter in "abcd":
            client.socket.sendall(_query(f"SELECT repeat('{letter}', 1000000)"))
            time.sleep(0.1)
        replies = [client.read_rows() for _ in "abcd"]
    assert replies == [[letter * 1_000_000] for letter in "abcd"]


def _abandon(config: PGliteConfig, client_id: int) -> list[str | None]:
    with WireClient(config) as client:
        client.socket.sendall(_query("SELECT to_regclass('abandoned')"))
        rows = client.read_rows()
        client.socket.sendall(_query("BEGIN; CREATE TABLE abandoned (id integer)"))
        client.read_rows()
        client.socket.sendall(_query(f"SELECT '{client_id}'"))
        return rows + client.read_rows()


def test_abandoned_transactions_and_survivor(bridge: PGliteConfig) -> None:
    """Vanished sessions must not leak an open transaction to survivors."""
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        replies = list(pool.map(_abandon, itertools.repeat(bridge), range(4)))
    assert replies == [[None, str(index)] for index in range(4)]
    with WireClient(bridge) as survivor:
        survivor.socket.sendall(_query("SELECT to_regclass('abandoned')"))
        assert survivor.read_rows() == [None]
        survivor.socket.sendall(_query("SELECT 'alive'"))
        assert survivor.read_rows() == ["alive"]


def test_transaction_owner_controls_queue(bridge: PGliteConfig) -> None:
    """Other clients wait for the owner and resume after rollback."""
    with WireClient(bridge) as owner, WireClient(bridge) as queued:
        owner.socket.sendall(_query("BEGIN"))
        assert owner.read_rows() == []
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            future = pool.submit(_read_one_query, queued, "SELECT 'queued'")
            with pytest.raises(concurrent.futures.TimeoutError):
                future.result(timeout=0.1)
            owner.socket.sendall(_query("ROLLBACK"))
            assert owner.read_rows() == []
            assert future.result(timeout=10) == ["queued"]


def _read_one_query(client: WireClient, sql: str) -> list[str | None]:
    client.socket.sendall(_query(sql))
    return client.read_rows()


def test_abrupt_queued_disconnect_preserves_survivor(bridge: PGliteConfig) -> None:
    """A truncated queued startup cannot stall the next healthy client."""
    with WireClient(bridge) as served:
        with socket.socket(
            socket.AF_INET if bridge.use_tcp else socket.AF_UNIX,
            socket.SOCK_STREAM,
        ) as queued:
            address = (
                (bridge.tcp_host, bridge.tcp_port)
                if bridge.use_tcp
                else bridge.socket_path
            )
            queued.connect(address)
            queued.sendall(b"\0")
        for _ in range(4):
            served.socket.sendall(_query("SELECT repeat('a', 1000000)"))
            time.sleep(_GAP)
    with WireClient(bridge) as survivor:
        survivor.socket.sendall(_query("SELECT 'alive'"))
        assert survivor.read_rows() == ["alive"]


@pytest.mark.parametrize("size", [16_384, 200_000])
def test_psycopg_bound_values(bridge: PGliteConfig, size: int) -> None:
    """Pure-Python psycopg preserves large extended-protocol parameters."""
    import psycopg

    value = "b" * size
    with psycopg.connect(bridge.get_dsn(), connect_timeout=10) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT %s::text", (value,))
            assert cursor.fetchone() == (value,)


def test_sqlalchemy_psycopg_without_auto_prepare(bridge: PGliteConfig) -> None:
    """The supported SQLAlchemy fixture option preserves parallel replies."""
    from sqlalchemy import create_engine
    from sqlalchemy import text

    engine = create_engine(
        bridge.get_connection_string(),
        connect_args={"prepare_threshold": None},
    )
    try:
        with engine.connect() as first, engine.connect() as second:
            assert (
                first.execute(text("SELECT :value"), {"value": "first"}).scalar_one()
                == "first"
            )
            first.commit()
            assert (
                second.execute(
                    text("SELECT :value || ' second'"), {"value": "other"}
                ).scalar_one()
                == "other second"
            )
            second.commit()
            assert (
                first.execute(text("SELECT :value"), {"value": "again"}).scalar_one()
                == "again"
            )
            first.commit()
    finally:
        engine.dispose()


@pytest.mark.parametrize("size", [16_384, 200_000])
def test_asyncpg_bound_values(bridge: PGliteConfig, size: int) -> None:
    """asyncpg preserves large extended-protocol parameters."""
    import asyncpg

    async def run() -> None:
        connection = await asyncpg.connect(
            bridge.get_asyncpg_uri(), ssl=False, timeout=10, command_timeout=10
        )
        try:
            value = "c" * size
            assert await connection.fetchval("SELECT $1::text", value) == value
        finally:
            connection.terminate()

    asyncio.run(run())


@pytest.mark.parametrize("count", [20, 32])
def test_asyncpg_connection_capacity(capacity_bridge: PGliteConfig, count: int) -> None:
    """At least twenty clients and the configured cap make progress."""
    import asyncpg

    async def run() -> None:
        connections = await asyncio.wait_for(
            asyncio.gather(
                *(
                    asyncpg.connect(
                        capacity_bridge.get_asyncpg_uri(),
                        ssl=False,
                        timeout=10,
                        command_timeout=10,
                    )
                    for _ in range(count)
                )
            ),
            timeout=30,
        )
        try:
            results = await asyncio.wait_for(
                asyncio.gather(
                    *(
                        connection.fetchval("SELECT $1::integer", index)
                        for index, connection in enumerate(connections)
                    )
                ),
                timeout=30,
            )
            assert results == list(range(count))
        finally:
            await asyncio.gather(*(connection.close() for connection in connections))

        # Client-side close completion can precede the server's slot-release
        # event. A fresh query proves the cap recovers; retries are bounded.
        deadline = asyncio.get_running_loop().time() + 5
        while True:
            try:
                survivor = await asyncpg.connect(
                    capacity_bridge.get_asyncpg_uri(),
                    ssl=False,
                    timeout=1,
                    command_timeout=5,
                )
                break
            except asyncpg.exceptions.ConnectionDoesNotExistError as error:
                if asyncio.get_running_loop().time() >= deadline:
                    raise AssertionError("socket slots were not released") from error
                await asyncio.sleep(0.05)
        try:
            assert await survivor.fetchval("SELECT 1") == 1
        finally:
            await survivor.close()

    asyncio.run(run())


def test_asyncpg_uncached_statements_are_independent(bridge: PGliteConfig) -> None:
    """The supported asyncpg option avoids shared named statement state."""
    import asyncpg

    async def run() -> None:
        options = {
            "ssl": False,
            "timeout": 10,
            "command_timeout": 10,
            "statement_cache_size": 0,
        }
        first, second = await asyncio.gather(
            asyncpg.connect(bridge.get_asyncpg_uri(), **options),
            asyncpg.connect(bridge.get_asyncpg_uri(), **options),
        )
        try:
            assert await first.fetchval("SELECT $1::text", "first") == "first"
            assert (
                await second.fetchval("SELECT $1::text || ' second'", "other")
                == "other second"
            )
            assert await first.fetchval("SELECT $1::text", "again") == "again"
        finally:
            await asyncio.gather(first.close(), second.close())

    asyncio.run(run())


def test_asyncpg_graceful_close(bridge: PGliteConfig) -> None:
    """A healthy client can close without a hung protocol round trip."""
    import asyncpg

    async def run() -> None:
        connection = await asyncpg.connect(
            bridge.get_asyncpg_uri(), ssl=False, timeout=10, command_timeout=10
        )
        try:
            assert await connection.fetchval("SELECT 1") == 1
            await asyncio.wait_for(connection.close(), timeout=5)
        finally:
            connection.terminate()

    asyncio.run(run())


def test_terminate_split_across_writes(bridge: PGliteConfig) -> None:
    """The close adapter recognizes a fragmented Terminate frame."""
    client = WireClient(bridge)
    client.__enter__()
    try:
        client.socket.sendall(b"X\0")
        time.sleep(_GAP)
        client.socket.sendall(b"\0\0\4")
        assert client.socket.recv(1) == b""
    finally:
        client.__exit__(None, None, None)


def test_terminate_coalesced_with_query(bridge: PGliteConfig) -> None:
    """A complete query before Terminate still yields its reply."""
    client = WireClient(bridge)
    client.__enter__()
    try:
        client.socket.sendall(_query("SELECT repeat('z', 1000000)") + b"X\0\0\0\4")
        assert client.read_rows() == ["z" * 1_000_000]
        assert client.socket.recv(1) == b""
    finally:
        client.__exit__(None, None, None)


def test_terminate_coalesced_with_extended_query(bridge: PGliteConfig) -> None:
    """A Sync reply completes before a coalesced Terminate closes."""
    client = WireClient(bridge)
    client.__enter__()
    try:
        client.socket.sendall(_prepare_and_execute("", "", "SELECT 7") + b"X\0\0\0\4")
        assert client.read_rows() == ["7"]
        assert client.socket.recv(1) == b""
    finally:
        client.__exit__(None, None, None)


def test_session_local_temp_table(bridge: PGliteConfig) -> None:
    """Characterize whether the shared engine isolates temporary tables."""
    import psycopg

    with psycopg.connect(bridge.get_dsn(), autocommit=True) as first:
        first.execute("CREATE TEMP TABLE phlump_session_probe (id integer)")
        with psycopg.connect(bridge.get_dsn(), autocommit=True) as second:
            result = second.execute(
                "SELECT to_regclass('phlump_session_probe')"
            ).fetchone()
            if result == ("phlump_session_probe",):
                pytest.xfail("pglite-socket 0.2.20 shares temporary tables")
            assert result == (None,)


def test_prepared_names_are_session_local(bridge: PGliteConfig) -> None:
    """Characterize prepared statement and portal scope across clients."""
    with WireClient(bridge) as first, WireClient(bridge) as second:
        first.socket.sendall(_prepare_and_execute("same", "portal", "SELECT 'first'"))
        assert first.read_rows() == ["first"]
        second.socket.sendall(_prepare_and_execute("same", "portal", "SELECT 'second'"))
        try:
            assert second.read_rows() == ["second"]
        except WireProtocolError as error:
            if b"C42P05" in error.body:
                pytest.xfail("pglite-socket 0.2.20 shares prepared names")
            raise
        first.socket.sendall(_execute_prepared("same", "portal"))
        assert first.read_rows() == ["first"]


@pytest.mark.parametrize("use_tcp", [False, True], ids=["unix", "tcp"])
def test_immediate_stop_after_asyncpg_terminate(
    use_tcp: bool,
    tmp_path_factory: pytest.TempPathFactory,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Terminate must not leave a half-open socket blocking server shutdown."""
    import asyncpg

    config = _bridge_config(use_tcp, tmp_path_factory)
    manager = PGliteManager(config)
    manager.start()
    child = manager.process
    assert child is not None
    try:

        async def query_and_stop() -> float:
            connection = await asyncpg.connect(
                config.get_asyncpg_uri(), ssl=False, timeout=10, command_timeout=10
            )
            try:
                assert await connection.fetchval("SELECT $1::text", "done") == "done"
            finally:
                connection.terminate()
            started = time.monotonic()
            manager.stop()  # The event loop cannot advance during this call.
            return time.monotonic() - started

        elapsed = asyncio.run(query_and_stop())
        assert child.returncode == 0
        assert elapsed < 5
        assert "Server stopped and database closed" in caplog.text
    finally:
        manager.stop()


def test_terminate_after_queued_large_replies(bridge: PGliteConfig) -> None:
    """A late Terminate drains every queued reply before closing the socket."""
    with WireClient(bridge) as client:
        stream = b"".join(
            _query(f"SELECT repeat('{letter}', 1000000)") for letter in "abcd"
        ) + _frame(b"X", b"")
        client.socket.sendall(stream)
        replies = [client.read_rows() for _ in "abcd"]
        assert replies == [[letter * 1_000_000] for letter in "abcd"]
        assert client.socket.recv(1) == b""


def _bind_value(name: str, value: bytes) -> bytes:
    """Bind one text value to the unnamed portal without executing it."""
    return _frame(
        b"B",
        b"\0"
        + name.encode()
        + b"\0\0\0\0\1"
        + struct.pack("!I", len(value))
        + value
        + b"\0\0",
    )


@pytest.mark.parametrize("disconnect", [False, True])
def test_interleaved_binds(bridge: PGliteConfig, disconnect: bool) -> None:
    """One client's unnamed portal must survive a competing Bind until Sync."""
    import select

    with WireClient(bridge) as first, WireClient(bridge) as second:
        for client, name in (
            (first, f"owner{disconnect}"),
            (second, f"peer{disconnect}"),
        ):
            client.socket.sendall(
                _frame(b"P", name.encode() + b"\0SELECT $1::text\0\0\0")
                + _frame(b"S", b"")
            )
            assert client.read_rows() == [], "prepare failed"
        execute = _frame(b"E", b"\0" + struct.pack("!I", 0)) + _frame(b"S", b"")
        first.socket.sendall(_bind_value(f"owner{disconnect}", b"first"))
        assert first._read_message()[0] == b"2", "first bind must complete"
        second.socket.sendall(_bind_value(f"peer{disconnect}", b"second") + execute)
        assert not select.select([second.socket], [], [], 0.15)[0], (
            "peer ran before Sync"
        )
        if disconnect:
            first.socket.shutdown(socket.SHUT_RDWR)
        else:
            first.socket.sendall(execute)
            assert first.read_rows() == ["first"], "peer replaced the first portal"
        assert second.read_rows() == ["second"], (
            "peer did not resume with its own value"
        )
