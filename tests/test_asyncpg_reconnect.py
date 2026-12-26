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
        # The bridge does not acknowledge a graceful asyncpg close.
        connection.terminate()


def test_asyncpg_reconnect(tmp_path: Path, unused_tcp_port: int) -> None:
    """A new event loop must see committed state via a fresh connection."""
    config = PGliteConfig(
        use_tcp=True, tcp_host="127.0.0.1", tcp_port=unused_tcp_port, work_dir=tmp_path
    )
    with PGliteManager(config):
        asyncio.run(_query(unused_tcp_port, "CREATE TABLE probe AS SELECT 42 AS value"))
        assert asyncio.run(_query(unused_tcp_port, "SELECT value FROM probe")) == 42
