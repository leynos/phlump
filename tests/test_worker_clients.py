"""Live driver checks across simultaneous, ephemeral and recycled listeners."""

from contextlib import closing

import pytest

from py_pglite.worker import WorkerDatabase


async def scalar(endpoint, sql):
    asyncpg = pytest.importorskip("asyncpg")
    conn = await asyncpg.connect(
        host=str(endpoint.directory),
        port=5432,
        user="postgres",
        database="postgres",
        command_timeout=10,
    )
    try:
        return await conn.fetchval(sql)
    finally:
        conn.terminate()


async def probe(endpoint):
    assert await scalar(endpoint, "SELECT 1") == 1


async def test_recycling_one_owner_preserves_the_other_database():
    psycopg = pytest.importorskip("psycopg")
    with closing(WorkerDatabase(probe=probe)) as peer:
        async with peer.lease() as other:
            await scalar(other, "CREATE TABLE marker (id int)")
            with closing(WorkerDatabase(probe=probe, recycle_after=1)) as worker:
                async with worker.lease() as first:
                    assert first.directory != other.directory
                    with psycopg.connect(
                        host=str(first.directory),
                        port=5432,
                        user="postgres",
                        dbname="postgres",
                    ) as client:
                        client.execute("CREATE TABLE marker (id int)")
                        client.execute("INSERT INTO marker VALUES (42)")
                    assert await scalar(first, "SELECT id FROM marker") == 42
                async with worker.lease() as second:
                    assert not first.directory.exists()
                    assert (
                        await scalar(second, "SELECT to_regclass('marker')::text")
                        is None
                    )
            assert not second.directory.exists()
            assert await scalar(other, "SELECT count(*) FROM marker") == 0
    assert not other.directory.exists()
