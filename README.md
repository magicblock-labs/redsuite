<h1 align="center">RedSuite</h1>

<p align="center">
  <b>Performance, correctness, and adversarial testing for MagicBlock Validator.</b>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Rust-test_harness-orange?logo=rust" alt="Rust test harness">
  <img src="https://img.shields.io/badge/platform-Linux_%7C_macOS-blue" alt="Linux and macOS">
  <img src="https://img.shields.io/badge/testing-black--box-6d4bd6" alt="Black-box testing">
</p>

<p align="center">
  <a href="#-what-you-can-validate">Capabilities</a> ·
  <a href="#-get-started">Get started</a> ·
  <a href="#-results-and-diagnostics">Results</a>
</p>

---

RedSuite tests [MagicBlock Validator](https://github.com/magicblock-labs/magicblock-validator)
against a live Solana base chain and Ephemeral Rollups (ERs). It submits
transactions, queries JSON-RPC, follows WebSocket updates, and reads Prometheus
metrics to check externally observable behavior.

Use it to validate validator changes, reproduce failures across the base-chain
and rollup boundary, or generate bounded traffic. Redshift and Redhat manage a local stack;
Redline attaches to services you already run.

## ✨ What you can validate

| Family | Purpose | Result |
| :-- | :-- | :-- |
| **Redline** | Generate bounded traffic and smoke-test an existing ER. | Request counts and public state-transition verdicts. |
| **Redshift** | Check observed state and behavior against expected outcomes. | Pass/fail verdicts with diagnostics. |
| **Redhat** | Exercise ownership, authorization, and fee rules with adversarial transactions. | Required rejections and state-integrity checks. |

The families cover complementary parts of the validator's behavior:

- **Execution and client APIs:** transaction admission, simulation, retries,
  conflicting workloads, RPC responses, and live notification delivery.
- **Account lifecycle and settlement:** cloning and freshness, delegation,
  commits, undelegation, program upgrades, and sponsored ephemeral accounts.
- **Recovery and replication:** restarts, interrupted settlement, checkpoint
  recovery, retained history, and leader/verifier recovery.
- **Application services:** recurring tasks and base-chain actions with callbacks.

Redhat checks specific adversarial behaviors; it is not a comprehensive security
assessment of the validator.

## 🧩 How it works

**Scenario → public APIs → base chain and ER → observations and checks**

The managed harness boots the base chain on demand, loads the required programs, and
allocates ports and funded identities. Scenarios use real transactions and
client-facing interfaces rather than calling validator internals. Client-side
observations establish behavior; validator metrics provide additional context.

### Managed execution and isolation

The runner reuses compatible rollups within a run. Scenarios declare whether
that access can be shared, must be exclusive, or needs a separate topology.
Fresh keys isolate scenario-owned accounts; checks involving global balances or
process-wide changes require exclusive access. Scenarios can also manage a
leader with independently restartable verifiers.

Compatible functional checks run concurrently. Benchmarks run sequentially.
Group rollups are reused for the run without automatic recovery after failures.
The runner stops the rollups it owns when their lane finishes.
The base chain normally remains available for later runs.

`replicated_runtime` uses controlled HTTP fixtures for lower rent and account
funding, then checks real base updates. It compares account images, modes and
transaction results using copies of stopped follower storage. Storage inspection
uses Engine 0.28.0 codecs.

### Controlled failures, real traffic

Fault scenarios can delay, drop, reject, or disconnect the rollup's base-chain
HTTP and WebSocket traffic. The proxies forward real traffic; controlled response
rewrites let scenario fixtures replace account contents, including Rent data.
A separate base-chain client lets the scenario check what actually executed, and
a requested interception must fire for its check to succeed. Proxy faults are
cleared between scenarios.

## 🚀 Get started

Use a prebuilt runner for **macOS Apple Silicon** or **Linux x86-64 (GNU)**,
or build the runner from source. The wrappers fetch missing components and cache
the runner, fixtures, and Agave/Yellowstone runtime independently. The MagicBlock leader, verifier,
and committor remain user-supplied.

Runtime and fixture releases are pinned in [the component manifest](shared/components.toml).
They are reused across runner releases until explicitly updated; see
[component releases](packaging/README.md).

### Prepare the validator under test

Use a [MagicBlock Validator checkout](https://github.com/magicblock-labs/magicblock-validator)
for the build under test. Existing binaries can be reused when they match that
checkout's changes. To build them using RedSuite's pinned SBF tools, run from
the RedSuite checkout (adjust `../mbv` if needed):

```bash
cargo build --locked -p xtask
redsuite_dir="$PWD"
validator_dir=$(cd ../mbv && pwd)
(
  cd "$validator_dir"
  cargo build --release --locked -p magicblock-validator -p magicblock-verifier -p magicblock
  "$redsuite_dir/target/debug/xtask" runtime exec --runtime-only -- \
    cargo build-sbf --manifest-path programs/committor-program/Cargo.toml \
    --sbf-out-dir target/deploy
)
export MAGICBLOCK_VALIDATOR_BIN="$validator_dir/target/release/magicblock-validator"
```

The verifier is needed for replication checks and is discovered beside the
leader binary, then on `PATH`; `MAGICBLOCK_VERIFIER_BIN` overrides discovery.
Use a validator build that matches Redshift's storage codecs and exposes the
current Engine metrics, including operation histograms in seconds. Fresh verifiers
can replay from genesis before the first snapshot; imported leader state requires
a snapshot before verifiers start.
The harness loads `magicblock_committor_program.so` from `../deploy` relative
to the leader binary's directory (normally `target/deploy`). Preserve that
layout when moving a build; a host build alone does not produce the committor.

RedSuite uses the matching `magicblock` CLI beside the leader to provision
leaders on its managed base chain. It does not provision attached environments.

`snapshot_bootstrap` also requires `v42_calculator_program.so` in `target/deploy`. Build
`programs/v42-calculator-program` in the matching Engine checkout with
`cargo build-sbf --arch v3` and place its ELF there. `MAGICBLOCK_BIN` and
`MAGICBLOCK_CALCULATOR_SO` override these paths. The scenario runs normally and
fails when either artifact is missing.

### Run a prebuilt runner

Install Rust through `rustup`, then run from the RedSuite checkout:

```bash
./scripts/redsuite redshift list
./scripts/redsuite redshift run
```

Only the small bootstrap tool is compiled locally. The runner is downloaded for
the checkout's workspace version; Agave/Yellowstone and fixtures come from their
independently pinned releases. Installed components are reused without hashing
or redownloading them. State, logs, and reports use the working directory.

### Develop RedSuite using cached dependencies

Install Rust through `rustup`. In the RedSuite checkout, using the same shell:

```bash
./scripts/with-runtime cargo run --locked -p redsuite -- redshift list
./scripts/with-runtime cargo run --locked -p redsuite -- redshift run
```

The wrapper caches the pinned runtime and release fixtures separately, then
executes your command unchanged. It reports the selected runtime and fixture
paths at `debug` and neither builds nor substitutes MagicBlock.
Runtime and fixture archives come from their independently pinned releases. When developing packaging
recipes before their assets are published, use `REDSUITE_ASSETS_DIR` with
[locally assembled archives](packaging/README.md#assemble-locally); ordinary
scenario work does not need archive assembly. Missing assets fail with the exact
pinned name rather than substituting another release.

Commands in the rest of this guide use `redsuite` as shorthand for
`./scripts/redsuite`. For a source run, use `./scripts/with-runtime cargo run --locked -p redsuite --` in its
place.

### Rebuild fixture programs

After editing fixture programs, build and explicitly select your local artifacts:

```bash
export REDSUITE_FIXTURES_DIR="$PWD/target/deploy"
./scripts/with-runtime cargo xtask programs
./scripts/with-runtime cargo run --locked -p redsuite -- stack down
./scripts/with-runtime cargo run --locked -p redsuite -- redshift run
```

The explicit directory avoids downloading release fixtures while rebuilding
your own; unset `REDSUITE_FIXTURES_DIR` to return to cached release fixtures.
The stop step discards the running stack so its next boot loads the rebuilt
programs. Host interfaces and fixtures must be rebuilt together after schema
changes. SBF platform-tools download only for fixture builds; ordinary runner
changes retain Cargo's incremental caching. See the [fixture reference](programs/README.md)
for program contracts.

For a manual source setup without the runtime wrapper, install the components
selected by the manifest, put `solana-test-validator` and `cargo-build-sbf` on
`PATH`, and select the pinned plugin as described in [gRPC setup](#grpc-setup).

The first base-chain boot needs access to an RPC endpoint to clone its programs;
this defaults to mainnet-beta. Later runs reuse the local base. Stop the stack
when finished with `redsuite stack down`.

## 🛠️ Choose a run

| Task | Command |
| :-- | :-- |
| Discover a family's scenarios | `redsuite redshift list` |
| Preview a selection | `redsuite redshift list rpc_` |
| Run correctness checks (Redshift) | `redsuite redshift run` |
| Run security checks (Redhat) | `redsuite redhat run` |
| Soak managed checks on one ER | `redsuite continuous` |
| Generate traffic or smoke-test an existing ER | [Redline](#redline-on-an-existing-er) |
| Reduce concurrent storage use | `redsuite redshift run --serial` |
| Stop the stack after a run | `redsuite redshift run --cleanup` |
| Inspect processes, endpoints, and logs | `redsuite stack status` |

Selections accept full or short scenario names and name prefixes within the
chosen family. Multiple selections run together without repeating scenarios;
an exact name takes precedence over prefix matches. Omit selections to run the
whole family. Use the family's `list` command to preview selections.

`redshift run` and `redhat run` accept `--seed <U64>` to set the run seed,
for example `redsuite redhat run --seed 12345`. When omitted, a random seed
is generated. The chosen seed is logged at `debug` before stack startup and
included in scenario failure logs.

`redsuite continuous` repeats Redshift and Redhat checks that use the default
ER until a check fails or you press Ctrl+C. Each round shuffles the scenarios.
Exclusive checks wait for other work to finish. Shared checks can run
concurrently, bounded by `--shared-concurrency`.

At `debug`, each round logs its derived seed and the scenarios log as they
start. Pass the suite's run seed to `--seed` on a fresh stack
(`redsuite stack down`) to replay the same orders; a stack rejects seeded
fixtures it has already created. Scenario timing and interleaving are not reproduced.

The [coverage limits](docs/scenario-gaps.md) distinguish existing proofs from
deferred scenarios and oracle improvements.

### Redline on an existing ER

Use the standalone runner binary. Redline doesn't need local validator binaries,
fixture ELF files, or private metrics. The Redline fixture and delegation
program must already be deployed on the target base chain, and the payer must
already be funded.

Save the matching HTTP and WebSocket endpoints in `redsuite.toml`:

```toml
[targets.dev]
base_rpc = "http://127.0.0.1:8899"
base_ws = "ws://127.0.0.1:8900"
er_rpc = "http://127.0.0.1:7799"
er_ws = "ws://127.0.0.1:7800"
payer = "keys/payer.json"
# er_payer = "keys/er-fee-payer.json"  # if different
```

```sh
redsuite redline list --json
redsuite redline prepare --target dev
redsuite redline status --target dev
redsuite redline load er-write --target dev --count 500 --json
redsuite redline load er-write --target dev --duration 1m --rate 100 --confirm
redsuite redline smoke mirror --target dev
redsuite redline smoke roundtrip --target dev --json
```

`prepare` pays for missing fixture accounts and reuses compatible ones. Reruns
do not recreate or fund compatible fixtures. `--accounts` sets the number of
write cells on pool creation (default 8). Use a different `--pool` to resize a
pool, get a new first-read mirror fixture, or run smoke and traffic concurrently.
The manifest lives under `target/redsuite-redline` beside the config by default;
use `--config` and `--state-dir` to choose other paths. Do not share a pool
between machines without sharing its lock. An interrupted roundtrip that leaves
its cell delegated must be inspected or run with a different pool; it is not reset.

A load count is the number of admitted operations, not successful executions.
Duration excludes setup and drain. With `er-write`, the default verdict is RPC
acceptance; `--confirm` also requires confirmed execution. A smoke checks public behavior
at confirmed commitment; `mirror` requires a watched update, while `roundtrip`
requires base settlement and a subsequent base-to-ER update.

For sustained handoffs, prepare a lifecycle pool with the rebuilt Redline
fixture deployed on base:

```sh
redsuite redline prepare --target dev --pool lifecycle --lifecycle-cells 4
redsuite redline load lifecycle --target dev --pool lifecycle --duration 5m --rate 2
redsuite redline load lifecycle --target dev --pool lifecycle --count 12 --json
```

Here `--rate` means lifecycle starts per second (default 1), not transactions
per second. Each cell cycles through watched base writes, delegation with or
without an activation action, ER writes, optional commits with or without an
action, and both undelegation routes. A healthy count of 12 covers the full
rotation. Use a funded ER payer for settlement and action fees.

When a run stops, it drains active cycles for a bounded time. `status` shows any
unfinished cells. The next `load lifecycle` reconciles them from confirmed
evidence before starting new cycles; it won't replace an unresolved send.
It retries a confirmed failure or an expired, absent transaction only after
checking that the previous state still holds. Recovery isn't counted as load.
Event rates include the drain interval.

For automation, `--json` emits one versioned result on stdout after a valid
invocation, including failures. Exit codes are 0 (success), 1 (setup, check, or
operation failure), 2 (invalid input), and 130 (interrupted). Retain the result
to correlate accounts and signatures if a run fails.

## 📊 Results and diagnostics

At the default `info` level, the suite prints its selection and seed, then a
summary with elapsed time on success. Set `RUST_LOG=debug` for per-scenario
timings, workload progress, and observations that help explain a failure.
Redshift and Redhat return console verdicts without persisting benchmark reports.
Stage errors retain method context and scenario failures include their replay seed.
Failures identify the relevant local validator logs. At `debug`, they also
include up to eight recent WARN/ERROR lines per validator from current or
previous-boot logs. These excerpts can include earlier scenarios.
`RUST_LOG` also applies to launched validators. A failed run returns a nonzero
exit status.

### Troubleshooting a managed run

Start with `redsuite stack status` to locate processes, endpoints, and logs.
Use the error and the relevant process log together; `RUST_LOG=debug` adds
progress details without changing the run's checks.

| Symptom | Action |
| :-- | :-- |
| A fixture is missing or an edited program is not loaded | Follow the [rebuild workflow](#rebuild-fixture-programs), select the intended fixture directory, and stop the old stack before rerunning. |
| The committor is missing | Build its SBF artifact as described in [validator preparation](#prepare-the-validator-under-test), preserving its location relative to the leader. |
| Yellowstone fails to load or the base does not become ready | Inspect the base log and [plugin selection](#grpc-setup). Use the Agave/Yellowstone pair pinned by this RedSuite checkout. |
| A pinned archive is unavailable | Use the exact release asset named by the error, or [assemble local assets](packaging/README.md#assemble-locally). |
| Concurrent validators exhaust disk space | Check the [storage guidance](#host-and-storage-considerations), reduce concurrency with `--serial`, and use `stack down` when the stack is no longer needed. |

## ⚙️ Configure the environment

| Variable | Use |
| :-- | :-- |
| `MAGICBLOCK_VALIDATOR_BIN` | Select the validator under test; otherwise discover `magicblock-validator` on `PATH`. |
| `MAGICBLOCK_VERIFIER_BIN` | Select a verifier; otherwise discover it beside the leader binary, then on `PATH`. |
| `MAGICBLOCK_BIN` | Select the matching operator CLI for local leader provisioning and healthchecks; defaults to `magicblock` beside the leader binary. |
| `MAGICBLOCK_CALCULATOR_SO` | Select the calculator ELF; defaults to `../deploy/v42_calculator_program.so` relative to the leader binary. |
| `REDSUITE_ROOT` | Set the resource/output root; the runner and runtime wrappers default to the working directory. |
| `REDSUITE_FIXTURES_DIR` | Select compiled fixtures independently; defaults to the resource root's `target/deploy`. |
| `REDSUITE_STACK_DIR` | Place ledgers, stack state, and logs on another disk; defaults to `target/redsuite-stack` under the resource root. |
| `REDSUITE_ACCOUNTSDB_DIR` | Place rollup and verifier accounts databases separately from their ledgers. |
| `REDSUITE_CLONE_URL` | Choose the RPC endpoint used to acquire base-chain programs on a cold boot. |
| `RUST_LOG` | Log filter for RedSuite and launched validators; defaults to `info`. Use `debug` for passing-run details. |

### gRPC setup

The wrappers select the packaged Yellowstone plugin automatically.
Manual setups must use the same pinned pair; RedSuite does not negotiate
versions. Plugin setup or startup failures stop the run; the harness does not
retry without gRPC.

Automatic acquisition uses upstream binaries for **x86_64 Linux**. On other
hosts, set `REDSUITE_YELLOWSTONE_PLUGIN` to a local build of the pinned plugin.
`REDSUITE_YELLOWSTONE_DIR` controls the download cache. Rollups receive the feed
only when their scenario explicitly requests it.

## 🦀 Extend the suite

Add a scenario to the family that owns its outcome. The harness provides process
management, clients, funding, and fixtures; the scenario defines its workload
and checks. Correctness and adversarial scenarios return `Result<()>`.

Start with the [example scenario](redshift/src/scenarios/harness/example.rs),
then register the scenario in its family's catalog with its
fixtures and execution contract. Declare shared, exclusive, or fresh execution
according to the state and topology the check needs. The CLI runs scenarios;
Cargo tests do not run the suite.

For on-chain fixture instructions and compatibility contracts, see the
[fixture reference](programs/README.md). Use the [rebuild workflow](#rebuild-fixture-programs)
when changing fixture code or its host interfaces.
