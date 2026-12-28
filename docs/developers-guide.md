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
clock, delay and probe. `wait_for_listener` checks child exit before each
eligible attempt. TCP connects to the configured host and port. Unix
requires the socket path and retries even after a connection refusal.
Every probe closes its socket. A successful connection establishes listener
readiness only. Consumers must verify SQL before publishing an endpoint.

The two-second test deadline admits four attempts at half-second intervals.
A generated schedule also varies deadlines, refusals and child exit. A
child exit reports bounded output. On expiry terminate a live child, wait
up to five seconds and escalate to kill if needed. Skip termination if the
child exited at the deadline. Logs identify endpoint, attempts and elapsed
time. Enable debug logging to inspect refused probes.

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
