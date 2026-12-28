"""Exercise independent PostgreSQL startup handshakes on one TCP server."""

import asyncio

from pathlib import Path

import pytest

from py_pglite import PGliteConfig
from py_pglite import PGliteManager


async def _query(port: int, statement: str) -> int | None:
    asyncpg = pytest.importorskip("asyncpg")
    connection = await asyncpg.connect(
        host="127.0.0.1",
        port=port,
        database="postgres",
        user="postgres",
        password="postgres",
        ssl=False,
        timeout=5,
        command_timeout=5,
    )
    try:
        assert connection.get_server_version().major > 0
        return await connection.fetchval(statement)
    finally:
        await connection.close()


def test_asyncpg_reconnect(tmp_path: Path, unused_tcp_port: int) -> None:
    """A new event loop must see committed state via a fresh connection."""
    config = PGliteConfig(
        use_tcp=True, tcp_host="127.0.0.1", tcp_port=unused_tcp_port, work_dir=tmp_path
    )
    with PGliteManager(config):
        asyncio.run(_query(unused_tcp_port, "CREATE TABLE probe AS SELECT 42 AS value"))
        assert asyncio.run(_query(unused_tcp_port, "SELECT value FROM probe")) == 42


async def _overlapping_batch(port: int, batch_number: int) -> None:
    """Hold twelve clients through their handshakes and read-only queries."""
    asyncpg = pytest.importorskip("asyncpg")
    connections = await asyncio.gather(
        *(
            asyncpg.connect(
                host="127.0.0.1",
                port=port,
                database="postgres",
                user="postgres",
                password="postgres",
                ssl=False,
                statement_cache_size=0,
                timeout=5,
                command_timeout=5,
            )
            for _ in range(12)
        ),
        return_exceptions=True,
    )
    try:
        failures = [result for result in connections if isinstance(result, Exception)]
        assert not failures, (
            f"PGlite refused clients in batch {batch_number}: {failures!r}"
        )
        values = [batch_number * 100 + index for index in range(len(connections))]
        results = await asyncio.gather(
            *(
                connection.fetchval("SELECT $1::integer", value)
                for connection, value in zip(connections, values, strict=True)
            )
        )
        assert results == values, f"exchanged client results in batch {batch_number}"
    finally:
        await asyncio.gather(
            *(
                connection.close()
                for connection in connections
                if not isinstance(connection, Exception)
            )
        )


def test_asyncpg_overlapping_batches(tmp_path: Path, unused_tcp_port: int) -> None:
    """Adjacent event loops must not exhaust the bridge's client slots."""
    config = PGliteConfig(
        use_tcp=True, tcp_host="127.0.0.1", tcp_port=unused_tcp_port, work_dir=tmp_path
    )
    with PGliteManager(config):
        # A TCP listener can accept connections before the database finishes
        # its first protocol handshake; this test exercises steady-state slots.
        assert asyncio.run(_query(unused_tcp_port, "SELECT 1")) == 1
        for batch_number in range(12):
            asyncio.run(_overlapping_batch(unused_tcp_port, batch_number))
