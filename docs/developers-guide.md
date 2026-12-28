# Bridge design and verification

Pin `@electric-sql/pglite` 0.5.17, `@electric-sql/pglite-socket` 0.2.20 and
`@electric-sql/pglite-pgvector` 0.0.18 together. The engine and bridge need
compatible protocol handling, and the vector extension now has its own
package. Requalify all three on a version change. The 32 sockets allow a
new client to arrive while another disconnects. They share one database
backend. Exercise parameterized queries with a different value per client
to detect exchanged results. Do not infer independent session isolation.

## Readiness and ownership

Keep polling separate from the manager so tests can supply a monotonic
clock, delay and probe through `ProbeSchedule`. The generated child writes
its PID and a per-start token after its listening event. Verify that signal
before connecting so an unrelated listener cannot satisfy the probe.
Reject an existing Unix socket before starting the child. A failed start
reaps its child and removes a socket only when a complete readiness marker
proves its identity. A crash between bind and marker publication may leave
an unverified socket. Leave it alone. Retry with a new manager, a fresh
private work directory and a new socket path. Retire the original private
directory only after verifying no process still owns it.

`wait_for_listener` checks the child before and after the connection attempt.
Limit the socket timeout to the remaining budget and reject late successes.
TCP connects to the configured host and port. Unix requires the socket path
and retries even after a connection refusal.
Every probe closes its socket. A successful connection establishes listener
readiness only. Consumers must verify SQL before publishing an endpoint.

Install the locked test dependencies with `uv sync --frozen --all-extras`.
Hypothesis generates probe schedules and interleavings of multiple clients.
Run `uv run pytest -n 0 tests/test_query_cycles.py` with Node installed.
The harness loads the packaged JavaScript, records the frames admitted to
the upstream queue and compares them with a Python ownership model.

The two-second test deadline admits four attempts at half-second intervals.
A generated schedule also varies deadlines, refusals and child exit. A
child exit reports bounded output. On expiry terminate a live child, wait
up to five seconds and escalate to kill if needed. Skip termination if the
child exited at the deadline. Logs identify endpoint, attempts and elapsed
time. The deadline warning includes the last refusal. Each manager owns
its logger and passes it to the probe schedule. Enable debug logging to
inspect individual attempts.

Bound the wait after a kill to two seconds. If shutdown cannot be confirmed,
retain the child and marker until a subsequent stop observes exit. This
allows a late bind to publish its identity without changing the original
startup error. The manager owns the marker because the proof must outlive
a single poll schedule and remain tied to the child across cleanup retries.

Each manager owns one child. Never scan other processes to stop a test
server. Verify this with the peer-survival test in
`tests/test_enhanced_process_cleanup.py`. Run `make lint` and `make test`
with Node and npm available.

## Extended query ownership

The socket bridge queues individual messages. Two clients can bind different
values to the same unnamed portal before either executes it. Keep the pinned
executor and serialize message admission in `cycles.cjs`. Once Parse, Bind,
Describe, Close or Execute begins a cycle, queue other clients until Sync.
Keep transaction ownership across Sync while the database is in a transaction.
On disconnect, drop that client's waiting frames, finish the interrupted
cycle with Sync and ask the bridge to roll back before releasing ownership.
This uses the pinned server's internal queue. Recheck that contract on every
upgrade. It does not isolate session state or named prepared statements.

The library emits readiness logs only. Applications own metric and trace
export. Do not log connection credentials or query parameters.
