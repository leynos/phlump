# Bun qualification for Phlump #5

This spike keeps npm plus Node as the reference runtime. It compares Bun as a
package manager with Node still executing the server, then Bun as both package
manager and server runtime. It does not change Phlump's production defaults.

## Reproducible inputs

The experiment used Phlump's pinned PGlite 0.5.17, socket bridge 0.2.20 and
pgvector extension 0.0.18. The Bun adapter requires Bun 1.4.3 revision
`c6da4a4d3`; its measured Linux binary SHA-256 was
`7ce7d6b654eddeec20afddf2396317fba6dc19ab52788a27e894e1806bf8f24b`.
The comparison checks Node v26.13.0 and npm 11.20.0 before each run. The
`bun.lock` SHA-256 was
`4f1cb52150e6a97831db3327345b703536b43f33afa09addf62141296799f14a`.
[The harness](../benchmarks/bun/compare.py) compares all nine transitive
package versions **and integrity hashes** against Phlump's npm lockfile, then
checks the installed package versions. A changed lock or tool fails before a
comparison is reported.

Bun installation uses `--frozen-lockfile`, `--ignore-scripts` and
`--backend=copyfile`. The runtime adapter uses `bun --no-install`, and the
experiment checks the actual server executable through `/proc`. Phlump's
strict offline cache hit or miss never invokes a package installation. These
controls matter because Bun can
[auto-install imports](https://bun.sh/docs/runtime/auto-install).
Its [frozen installs](https://bun.sh/docs/pm/cli/install) and
[offline mode](https://bun.sh/docs/pm/cli/install#offline-installs)
have distinct behavior.
The experiment does not grant lifecycle-script trust; both installers skip
scripts. [PGlite's guide](https://pglite.dev/docs/) lists Bun as a supported
runtime, but that does not by itself qualify this socket
bridge and its client-capacity behavior.

Measurements ran on Linux 6.6.87.2 WSL2, x86-64, with eight CPUs pinned from
an AMD Ryzen Threadripper PRO 3955WX and 70 GiB available host memory.
Other jobs shared the host. The three repeats use fresh Phlump and installer
caches per pair, but registry latency and host load were not controlled. The
latest parity, reset and provisioning batches used the same #4 working-tree
source fingerprint, recorded in the [readiness candidate
record](../benchmarks/bun/results/candidate-readiness.json). All 72 selected
source, test and benchmark inputs remained unchanged throughout the run and
match published #4 commit `f23d35eb2a38f6a29eb482f2f1bd4e8a6316da38`
byte for byte. The measurements occurred before that commit, while the
readiness candidate was still uncommitted on top of
`a09cb26e373ce48b54d0d23265f263b2a72ed46c`.

The earlier [immutable candidate
record](../benchmarks/bun/results/candidate-final.json) matches all 71
fingerprinted files to `a09cb26e373ce48b54d0d23265f263b2a72ed46c`
exactly. Its raw results remain in this
branch so the readiness change can be compared without conflating samples.
The [initial](../benchmarks/bun/results/provisioning-initial.jsonl) and
[post-pin](../benchmarks/bun/results/provisioning-pinned.jsonl) records remain
available for comparison. See the
[environment record](../benchmarks/bun/results/environment.json) and
[readiness provisioning
records](../benchmarks/bun/results/provisioning-readiness.jsonl).

## Measured results

Each cell is the median of three runs, with the observed range in parentheses.
Times are seconds. Cold covers installation and Phlump's verified publication;
warm and offline cover version checks and full tree verification. The first
query starts after provisioning and includes the worker's server startup and
`SELECT 1` probe.

| Installer / runtime | Cold | Warm | Offline hit | First query |
| --- | ---: | ---: | ---: | ---: |
| npm / Node | 1.892 (1.813–1.982) | 0.191 (0.185–0.192) | 0.196 (0.168–0.244) | 2.742 (2.695–3.203) |
| Bun / Node | 0.703 (0.702–1.668) | 0.071 (0.071–0.086) | 0.076 (0.070–0.084) | 2.593 (2.589–2.613) |
| Bun / Bun | 0.735 (0.710–1.147) | 0.083 (0.076–0.209) | 0.081 (0.076–0.184) | 3.113 (2.600–4.754) |

The median cold provisioning time with Bun plus Node was 2.69 times shorter
than npm plus Node in this small, shared-host sample. This is a package-manager
result; changing the server runtime brought no persuasive first-query gain.
The offline-miss check rejected all three pairs before installation. Median
receipt-free partial-cache recovery was 1.531 s for npm/Node, 0.305 s for
Bun/Node and 0.312 s for Bun/Bun. Four concurrent cold callers published one
compatible tree in every mode; median wall times were 1.612, 0.534 and
0.538 s respectively. The harness uses threads for this measurement;
Phlump #3 separately tests cross-process locking.

The earlier immutable #4 run recorded 2.054, 0.774 and 0.738 s median cold
provisioning, respectively. Its [raw provisioning
records](../benchmarks/bun/results/provisioning-final.jsonl) remain available.

The same pinned engines completed 2,100 schema resets, with six database
starts and a recycle budget of 400. The raw results for
[npm/Node](../benchmarks/bun/results/schema-reset-readiness-npm-node.jsonl),
[Bun/Node](../benchmarks/bun/results/schema-reset-readiness-bun-node.jsonl) and
[Bun/Bun](../benchmarks/bun/results/schema-reset-readiness-bun-bun.jsonl)
include RSS at 100-reset intervals and process peak RSS.

| Installer / runtime | Median reset ms | P95 reset ms | Peak RSS MiB |
| --- | ---: | ---: | ---: |
| npm / Node | 42.30 | 58.85 | 1,052 |
| Bun / Node | 38.95 | 60.02 | 1,042 |
| Bun / Bun | 46.52 | 68.08 | 2,443 |

The earlier
[npm/Node](../benchmarks/bun/results/schema-reset-final-npm-node.jsonl),
[Bun/Node](../benchmarks/bun/results/schema-reset-final-bun-node.jsonl) and
[Bun/Bun](../benchmarks/bun/results/schema-reset-final-bun-bun.jsonl) reset
records remain available. This is a direct engine workload, not a full
downstream test suite. The parity slice below took 54.82 s for npm/Node,
55.71 s for Bun/Node and 58.74 s for Bun/Bun; shared-host load and Bun/Bun's
two failures prevent interpreting those durations as a suite speedup.

Ghillie #272 ran its full behavioural suite against the earlier immutable #4
candidate, with four xdist workers pinned to CPUs 0–15. Each measured run
passed 1,763 tests, skipped 19 and reported eight warnings. The six PGlite
child processes per run all emitted exit events, including the two deliberate
isolated workers. See the
[downstream receipt](../benchmarks/bun/results/ghillie-downstream.json) and
its linked raw pytest logs and process traces.

| Installer / runtime and cache | Suite s | Peak RSS MiB | Peak JS heap MiB |
| --- | ---: | ---: | ---: |
| npm / Node, strict cold | 99.73 | 695 | 50.1 |
| npm / Node, warm offline | 102.09 | 744 | 62.1 |
| Bun / Node | 105.37 | 728 | 52.6 |

The Bun installer did not shorten this downstream suite in the measured runs.
The variation between the two npm/Node runs and shared-host load limit any
timing conclusion beyond these observations. Episodic's full suite was not
measured here.

## Protocol and lifecycle parity

The targeted conformance slice covers Unix and TCP sockets, fragmented and
coalesced protocol messages, cancellation and reconnect paths, psycopg and
asyncpg, extensions, terminate frames and peer survival. The
[npm/Node](../benchmarks/bun/results/parity-readiness-npm-node.log) and
[Bun/Node](../benchmarks/bun/results/parity-readiness-bun-node.log) runs each
passed 57 tests with four expected failures. The
[Bun/Bun](../benchmarks/bun/results/parity-readiness-bun-bun.log) run passed
55, had four expected failures, and failed both 32-client asyncpg capacity
cases. The actual Bun executable was verified, so these results cannot be
explained by a Node fallback.

An earlier [small capacity probe](../benchmarks/bun/capacity_probe.py)
narrowed the Bun runtime result on the immutable #4 candidate. On Unix
sockets, 20, 24, 28, 30 and 31 simultaneous clients connected and queried
successfully; at 32, 31 connected and queried
and one received `ConnectionDoesNotExistError`. TCP sockets reproduced the
31-pass/32-fail boundary. See the raw
[Unix](../benchmarks/bun/results/capacity-unix.jsonl) and
[TCP](../benchmarks/bun/results/capacity-tcp.jsonl) records. The configured
bridge cap is 32, and both Node-runtime pairs passed its 32-client cases.
Three repetitions of the 32-client probe after a 0.5 s pause following
`manager.start()` allowed all 32 clients to connect and query over
[Unix](../benchmarks/bun/results/capacity-settle05-unix.jsonl) and
[TCP](../benchmarks/bun/results/capacity-settle05-tcp.jsonl). This is a
timing-sensitive failure at the readiness boundary, not evidence of a
permanent 31-client limit. A delayed release of a readiness-probe connection
is plausible, but the probe did not establish its cause. The child-specific
listening marker in the later candidate did not resolve the immediate
32-client failures. A fixed pause would hide the issue rather than provide a
reliable readiness contract.

An earlier single-repeat smoke under heavier host load needed the worker's
bounded force-kill path in all three modes. Both later candidates' nine
first-query runs all stopped gracefully. The earlier [raw
records](../benchmarks/bun/results/provisioning-pinned.jsonl) and corresponding
console output are retained as scratch evidence; they do not isolate a
Bun-specific shutdown defect.

## Recommendation

Keep npm plus Node as the supported default. A separately scoped **optional
Bun installer with Node runtime** is worth considering after a CI qualification
run, because it preserved the tested protocol behavior and reduced measured
cold provisioning time. It adds a second lockfile, tool pin and adapter to
maintain, and the measured Ghillie suite showed no end-to-end time gain. Do
not select Bun as the server runtime yet: immediate post-start
32-client conformance failed on both transports, and its reset-workload peak
memory was much higher. A Bun runtime follow-up should establish why a
post-start pause changes capacity and provide a bounded readiness or slot
release contract, then rerun the full wire and downstream suites under
controlled host load. These measurements do not authorize a default migration.

## Repeat the experiment

Use a branch containing Phlump #2, #3, #4 and this spike. Install the pinned
Node/npm and Bun versions above. Keep test sockets outside `/tmp` when its
small tmpfs is shared with other jobs:

```sh
export TMPDIR="$(mktemp -d /var/tmp/phlump-bun.XXXXXX)"
uv run --frozen python benchmarks/bun/compare.py --repeats 3 \
  > "$TMPDIR/provisioning.jsonl"
```

The comparison checks the Bun/npm transitive lock parity before running and
prints one JSON record per pair and repeat. To run the targeted parity slice,
set `PHLUMP_EXPERIMENT` to a disposable private directory and choose each
`PHLUMP_PAIR` from `npm-node`, `bun-node` and `bun-bun`:

```sh
export PYTHONPATH=benchmarks/bun
export PHLUMP_EXPERIMENT="$TMPDIR/parity"
export PHLUMP_PAIR=bun-node
uv run --frozen pytest -p qualify_runtime -o addopts= -q \
  tests/test_wire_conformance.py tests/test_asyncpg_reconnect.py \
  tests/test_extensions.py tests/test_worker_clients.py \
  tests/test_enhanced_process_cleanup.py::test_sqlalchemy_shutdown_preserves_peer_server
```

`qualify_runtime` is an opt-in test plugin. It changes configuration only for
that pytest process and checks the executable after each manager starts. It
should not be loaded for unrelated unit tests that mock process creation.
The `capacity_probe.py` command accepts `--mode`, `--transport`, repeated
`--count` values, `--settle-seconds` and `--cache-root` pointing to a
provisioned Phlump cache.
The schema-reset workload is `benchmarks/schema-reset.mjs` from #4.
