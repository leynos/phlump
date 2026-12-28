# Phlump test servers

Install the pinned Phlump commit in your development environment. Keep using
the `py_pglite` Python import. Use a private socket and a fresh working
directory for each server. Existing scripts or Node modules in an old
directory are rejected if they disagree with the generated bridge.

Connect asyncpg to a local loopback listener with `ssl=False` and
`statement_cache_size=0`. Create fresh connections for each event loop.
Finish each transaction before handing the database to another client.
Call `connection.terminate()` after commit or rollback. The pinned adapter also
supports `await connection.close()` after pending replies have drained. Keep TLS enabled for remote PostgreSQL.

The bridge accepts up to 32 sockets for connection handover. It serializes
database work on one backend. Keep extended query cycles on one client at
a time. A second socket does not provide a separate PostgreSQL session.
Use disposable PostgreSQL to test concurrent writers.

## Migration from upstream 0.5.x to the unreleased fork

Replace the former single-client assumption with the socket limit above.
Both the core and SQLAlchemy managers now stop their own child. Close
every manager you open. Shutting one down no longer sweeps peer servers.
Do not share a working directory or socket path. Unix startup retries a
refused connection even after the socket appears, until the configured
deadline. Treat a startup failure as a failed fixture when the backend
is required.

The package version alone cannot identify this fork. For a uv project,
set `PHLUMP_REV` to the full reviewed commit hash, then run the following
command and commit the resolved lockfile.

```sh
uv add --dev "py-pglite[asyncpg] @ git+https://github.com/leynos/phlump.git@${PHLUMP_REV}"
```

Check that the lockfile records the same revision before starting tests.

### Recover from an unconfirmed shutdown

If shutdown fails, the manager logs the failure and retains its process
handle. Retry `stop()` on the same manager. Check that `manager.process`
is `None` before reusing the endpoint. Use `await manager.restart()` and
`await manager.stop()` with the asynchronous SQLAlchemy manager. Both forms
of `restart()` raise `RuntimeError` if shutdown remains unconfirmed.
