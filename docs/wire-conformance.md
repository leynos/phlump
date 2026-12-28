# Wire protocol qualification

Phlump uses PGlite 0.5.17 and `@electric-sql/pglite-socket` 0.2.20. The
production manager generates the Node server; the conformance test checks
both the generated entrypoint and the installed package versions. It starts
the same manager used by clients on Unix and loopback TCP. No staged
Episodic bridge is used by Phlump's tests.

## Qualified workloads

| Area | Phlump candidate | Episodic staged baseline |
| --- | --- | --- |
| Bridge | PGlite 0.5.17, socket 0.2.20 | PGlite 0.3.3, custom staged bridge |
| Python / Node | Python 3.13.11, Node 26.13.0 locally | Episodic local baseline |
| Drivers | psycopg 3.2.9 (pure Python), asyncpg 0.30.0, SQLAlchemy psycopg | Episodic driver tests |
| Framing | Startup/header splits; seeded Hypothesis simple and extended query cuts, including 200,000 characters | 25-example simple-query Hypothesis property |
| Buffers | Four delayed 1 MB replies; 16 KB and 200,000-character bound values | Four delayed 1 MB replies; 200,000-character bound value |
| Clients | 20 and 32 live asyncpg sessions, adjacent reconnect batches | 20 live psycopg sessions |
| Recovery | Abrupt queued/served disconnect, rollback, survivor progress, graceful Terminate after pending reply | Abrupt queued/served disconnect, rollback, survivor progress |

The psycopg binary extension was not installed for this run and remains
unqualified. The active psycopg implementation was pure Python.

The baseline's 13 relevant tests passed in Episodic's `make test` run for
issue #507. That suite does not yet test the candidate's TCP transport,
graceful Terminate adapter, or explicit session-scope probes. Do not infer
parity in those areas from the baseline pass. The candidate's conformance
and existing reconnect tests pass on both transports.

The candidate's engine serializes queries. A transaction owner holds the
queue until it sends another query, rolls back, commits or disconnects.
Other clients cannot make independent transaction progress. PGlite's one
backend also shares temporary tables and named prepared statements: a
second client sees the first client's temporary table, and a duplicate
named Parse receives SQLSTATE `42P05`. Session-local `SET` state and portal
isolation are not qualified. The test suite recognises only the exact
observed temp-table and prepared-name outcomes as known limits; any other
error fails the probe.

The server admits 32 live sockets. An immediately arriving connection at
that cap may be reset while earlier closes are still being processed; a
graceful client close is not an admission barrier for a different client.
The 32-client workload therefore uses its own manager and asserts progress
for admitted clients without promising a 33rd concurrent connection.

For parallel fixtures, disable psycopg automatic preparation with
`prepare_threshold=None`, including in SQLAlchemy `connect_args`, and set
`statement_cache_size=0` for asyncpg. Complete an implicit SQLAlchemy
transaction before another client needs the queue. Give each worker a
separate manager when independent session state is required.

## Reproduce

Run `uv run pytest -n 0 tests/test_wire_conformance.py
tests/test_asyncpg_reconnect.py` for the candidate. The Hypothesis properties
use `derandomize=True`, print a reproduction blob on failure, and exercise
bounded socket reads. The socket bridge workflow runs these tests with
pure Python psycopg on main and stacked pull requests. Run `make test` for
the full tests directory.

The graceful-close regression was red on the pinned upstream bridge:
`asyncpg.Connection.close()` timed out on Unix and TCP. The version-specific
adapter watches complete Terminate frames and closes after pending
ReadyForQuery replies are written. Split Terminate and a coalesced 1 MB
query-plus-Terminate, a coalesced extended query-plus-Terminate, and an SSL
refusal followed by Terminate are independent regressions. The adapter
checks the pinned server's runtime shape during startup, so a changed
upstream API fails instead of silently losing this close behaviour.

## Local candidate profile

One TCP run on Python 3.13.11 and Node 26.13.0, using the same pinned bridge,
measured startup including npm installation at 4.229 seconds. For 100
autocommit psycopg queries with automatic preparation disabled, median
latency was 1.179 ms and p95 was 1.736 ms. A batch of 20 asyncpg clients
connecting, querying and gracefully closing took 0.025 seconds. These are
local observations, not CI thresholds or PostgreSQL performance claims.

## Mutation checks

Five disposable mutations were applied to the installed bridge in isolated
test work directories, without changing the pinned package in source. Each
targeted conformance test failed:

| Mutated behaviour | Detecting test | Observed failure |
| --- | --- | --- |
| Replace accumulated inbound frames with the latest chunk | Fragmented startup | Read timed out |
| Copy the backing buffer instead of the reply slice | Four delayed 1 MB replies | Invalid reply length |
| Omit rollback on owner disconnect | Abandoned transactions and survivor | Relation already exists |
| Let any client use the transaction owner's queue slot | Owner queue test | Other client answered before rollback |
| Disable Terminate adapter | Graceful asyncpg close | Close timed out |

The disposable mutation plugin and raw logs live in the Phlump issue #2
scratch evidence directory. The commands used `PHLUMP_MUTATION=<name>
PYTHONPATH=<scratch-evidence> uv run pytest -n 0 -x -p mutation_plugin
tests/test_wire_conformance.py::<target>[unix]`.

## Bound portal regression

The original upstream queue allows a second Bind to replace the unnamed
portal before the first Execute. With two distinct prepared statements,
the first client received the second client's value and the second failed
with SQLSTATE 34000. The regression forces that ordering on both transports.
The owner binds and waits for BindComplete. The competing client sends
Bind, Execute and Sync. Verify that the peer cannot execute until the owner
finishes or disconnects, then check both values independently. The pinned
queue adapter in `cycles.cjs` serializes that cycle. This does not provide
cross-session isolation for named statements or temporary tables.
