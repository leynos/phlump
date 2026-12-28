# Phlump

Phlump is a fork of [py-pglite](https://github.com/wey-gu/py-pglite).
It keeps the distribution name `py-pglite` and the `py_pglite` import so
applications can pin a Git commit without changing their imports.

Read the [users' guide](docs/users-guide.md) for local connections,
shutdown and migration. See the [developers' guide](docs/developers-guide.md)
for the pinned bridge and its readiness contract.

See the [wire qualification](docs/wire-conformance.md) for the tested
client settings, transport regressions and shared-session limitations.

## Using the fork

Pin the reviewed Git revision in your test dependencies. Follow the
[installation and migration notes](docs/users-guide.md) before replacing
an existing test server. For upstream examples, see the
[original project](https://github.com/wey-gu/py-pglite).

Use private workers with fresh connections. The socket limit supports
reconnection during handover. A worker still has one shared database
backend. Keep independent writer tests on PostgreSQL.
