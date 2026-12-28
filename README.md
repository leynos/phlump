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

## Shared, pinned Node runtime

Phlump ships `src/py_pglite/node/package.json` and its transitive
`package-lock.json`. The first manager on a compatible host runs `npm ci
--ignore-scripts --no-audit --no-fund` in a private staging directory. A
verified tree is published atomically to the cache. Each manager retains its
own work directory and socket, with a link to the shared read-only modules.
The cache receipt records the pinned engine, socket bridge, extension and
client compatibility metadata, Node/npm versions, platform and file hashes.

Pre-provision before starting workers, then require cache hits:

```python
from pathlib import Path

from py_pglite import PGliteConfig, PGliteManager, provision_dependencies

cache = Path(".cache/pglite")
runtime = provision_dependencies(cache, timeout=120, retries=1)
print(runtime.key, runtime.receipt["dependencies"])

config = PGliteConfig(
    dependency_cache_dir=cache,
    dependency_offline=True,
    work_dir=Path(".work/worker-1"),
    socket_path=".work/worker-1/.s.PGSQL.5432",
)
with PGliteManager(config):
    pass
```

`dependency_offline=True` makes a missing or incompatible cache an immediate
error and never invokes the installer. The installer timeout and retry count
are set with `dependency_install_timeout` and
`dependency_install_retries`. A warm cache still checks every installed file;
it does not download or regenerate dependencies. An existing unverified
`node_modules` in a work directory is rejected. The older
`auto_install_deps=False` flag also requires a warm cache; the older
`node_modules_check` flag cannot disable integrity verification.

CI caches `~/.cache/py-pglite` using OS, architecture, Node major version and
the hashes of both pinned npm files. The receipt adds exact Node/npm versions
to the internal key, so a changed runtime cannot silently reuse old modules.
To update the lockfile, edit `src/py_pglite/node/package.json`, run
`npm install --package-lock-only --ignore-scripts --no-audit --no-fund` in
that directory, review the resolved versions and integrity fields, then run
the provisioning tests. Commit the manifest and lockfile together.

See [worker lifecycle and reset measurements](docs/worker-lifecycle.md) for
worker-scoped and ephemeral databases, leases and recycling.
