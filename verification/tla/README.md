# Formal protocol verification

These are bounded models plus model-generated tests against real Rust/RocksDB
storage. They are not a formal refinement proof of the service, and they do not
replace release-binary or independent-host verification.

| Model | Coverage | Exploration |
| --- | --- | --- |
| [RetentionLeases](RetentionLeases.md) | Lease protection, clock uncertainty, renewal/expiry, monotone floors, eventual reclamation | Exhaustive reachable interleavings within the selected finite bounds |
| `LeaseCommands.tla` | Receipts, rejected-command side effects, budget accounting, overlapping leases, bounded maintenance, stale cursors, export fences | All prefixes of finite scenario families; terminal histories become Rust tests |
| `SnapshotOwnership.tla` | Raft and bank ownership, purge, staging batches, verification, snapshot publication, cleanup, crash/retry | Exhaustive reachable interleavings over two payloads and two banks |
| `VoterReplacement.tla` | Two groups, effective/committed membership, delayed commits, cancellation, leader changes, retirement/activation, restart | Exhaustive reachable interleavings for one replacement and at most one crash |

Production behavior and Rust dependencies are unchanged. The only Rust addition
is a test module under `crates/light-stream-storage/src/tests/`.

## Reproducible gate

Use Python 3.12+, Java 21, and the repository's Rust/native storage build tools.
From the repository root in PowerShell:

```powershell
python -m unittest scripts.test_check_tla scripts.test_tla_traces
$Run = Join-Path $env:TEMP ('light-stream-formal-' + [guid]::NewGuid())
python -m scripts.check_tla --profile smoke `
    --cache (Join-Path $env:TEMP 'light-stream-tlc') --artifacts $Run
if ($LASTEXITCODE -ne 0) { throw 'Formal gate failed; inspect TLC logs' }
$env:LIGHT_STREAM_TLA_TRACES = Join-Path $Run 'lease-traces.json'
cargo test -p light-stream-storage --lib model_trace
if ($LASTEXITCODE -ne 0) { throw 'Rust/model correspondence failed' }
Remove-Item Env:LIGHT_STREAM_TLA_TRACES
```

`--java` accepts an explicit Java executable path. The runner copies the
[vendored official TLA+ build](tools/README.md) to an external cache, verifies its
pinned SHA-256 on every run (including cache hits), and rejects an existing
evidence directory. Tool bootstrapping needs no network access and does not
depend on upstream's replaceable `v1.8.0` rolling release.
Use `--profile full` for the larger original retention model. The other models
and all negative controls run in both profiles.

Evidence includes the Java version, pinned tool identity, copied model/config
inputs, their hashes, exact commands, exit codes, complete TLC logs, state files,
and exported traces. `SUCCESS` means all TLC cases completed as expected, not that
the separate Rust replay passed. Unexpected counterexamples, missing expected
violations, parsing failures, and interrupted searches fail the gate.
Keep the cache and evidence directories outside the checkout.

`.github/workflows/formal.yml` runs smoke checks and fresh Rust trace replay for
relevant PRs and main pushes, and the full profile weekly. It uploads evidence
even on failure. Manual dispatch selects either profile.

## Rust correspondence: observable state, not just parsing

`LeaseCommands` prints a JSON history at every terminal model state.
The exporter requires all distinct terminal histories, sorts them deterministically,
and binds the corpus to SHA-256 hashes of the checked model and configuration.
Only the internal receipt representation is omitted from exported state.

The storage tests execute each generated command through the real
`GroupDb::apply_entry` path using the existing storage test helper and real
RocksDB synchronous writes. They bootstrap a partition with two arbitrary byte
payloads of lengths one and two. The model never calls Rust state-machine helpers.

After **every** command, Rust compares:

- The application result category; exact duplicate requests must additionally
  return the original complete `ApplyResult`, including after state changes and
  reopen.
- Retention floor and maintenance cursor, actual record-index presence, persisted
  clock bounds, reserved bytes and active-lease count.
- Each lease's range, lifecycle, generation, deadlines, and protected bytes.
- The export-fence state and deferred reclaim hint.

One test replays explicit model restart steps. A second closes and reopens every
store handle after **each** durable command. This tests completed-write durability,
not power failure during a write or real Raft elections.

Ordinary `cargo test -p light-stream-storage --lib model_trace` uses the committed
`lease-traces.json` fixture. CI checks both it and the freshly generated corpus.
Both reject stale model/config hashes rather than silently skipping replay.
The local `.gitattributes` keeps hashed inputs LF-normalized across checkouts.
After changing `LeaseCommands`, regenerate the fixture from a successful gate:

```powershell
Copy-Item (Join-Path $Run 'lease-traces.json') .\verification\tla\lease-traces.json
```

### Command model correspondence and limits

| Model operation | Rust boundary |
| --- | --- |
| `Expire`, `Mutate` | `expire_due_leases`, `apply_admit_replay_lease`, `apply_renew_replay_lease`, `apply_release_replay_lease` |
| `Apply` receipt lookup | `prior_mutation_result`, `store_mutation_result`, and retention receipts |
| `Scan` | `apply_maintain_retention`: whole-range skips, missing-index accounting, record/byte budgets, and oversized-first-record progress |
| `fence`, `unfence`, `hint` | `apply_acquire_export_fence`, `apply_release_export_fence`, `resume_deferred_reclaim` |

These functions live in `crates/light-stream-storage/src/lib.rs`.
The command model uses production duration/lifetime limits. Two leases over
three total bytes can exercise accounting and per-request byte-limit rejection,
but cannot reach the production 4 GiB group-byte cap or 256-lease cap.
It does not claim coverage of those saturation boundaries.

The scenario families cover successful and rejected retries, request-body
conflicts, expiry side effects of rejection while a fence is held, overlapping
leases, renewal, inconsistent clock observations, stale maintenance cursors,
record budgets of one/two, byte budgets of one/three, and release/resume.
A rejected lease command can expire other leases without
persisting the new clock: the model deliberately preserves that distinction.
These are finite selected histories, not exhaustive arbitrary command sequences.
The separate original retention model still explores arbitrary action orderings.
Receipt eviction, principal checks, invalid wire inputs, clock overflow,
multi-partition byte limits, and full export-protocol orchestration remain outside
the correspondence model.

## Snapshot and payload ownership

The snapshot model maps to `PayloadOwners::{reachable, set_applied_in}`,
`GroupDb::{build_snapshot, install_snapshot}`, the active-bank metadata boundary,
and `SnapshotCatalog` in `crates/light-stream-storage/src/`.

`banks` represent independent applied-bank roots; `raft` is a separate root.
The snapshot artifact contains independent payload copies, not references into
the live payload column family. Installation copies payloads and record
references into the inactive bank in atomic batches. Verification precedes one
atomic active-bank/descriptor publication. Crash discards volatile transfer state
but preserves every completed durable batch, including inactive-bank roots.
Cleanup and garbage collection are separate steps.

The invariants require all bank/log references to resolve to payload bytes,
verification to imply a complete staged bank, and publication to record the
complete verified artifact. The model includes retention and purge before and
after crash/install, and retries staging after a crash.

This abstracts RocksDB atomicity and verified artifact construction as assumptions.
It does not model filesystem fsync correctness, corrupt checksums, torn files,
concurrent appends, vote/index ordering, resumable chunk offsets, or multi-snapshot
catalog migration. Snapshot sources are authoritative by assumption; it does not
prove rejection of stale snapshots. This is a separate safety model, not Rust
trace replay or a liveness proof for the complete snapshot implementation.

## Multi-group voter replacement

The membership model maps to `reconcile_administration`,
`reconcile_replacement_group`, `reconcile_membership_target`, and
`membership_is_exact` in `crates/light-stream-server/src/runtime.rs`, plus the
durable administration transitions in storage's `src/lib.rs`.

One control and one data group replace voter 3 with learner/voter 4.
Each group independently exposes effective and committed configurations.
An in-flight membership command may commit **after** cancellation; effective
membership already exposes that pending command. Cancellation restores the
desired voter set but retains the operation until both groups have no learners
and both configurations are exact. Restart preserves the pending operation and
durable state. Leaders can change, including away from the outgoing voter.

Safety checks require completed replacement to have exact target membership
everywhere plus retirement/activation acknowledgment, and completed cancellation
to have exact original membership everywhere without stray learners.
Progress checks require eventual completion or completed cancellation.

Progress assumes no permanent quorum/transport failure, an eventual restart after
the single allowed crash, weak fairness of commits and reconciliation stages,
and **strong fairness** of group proposals/leadership transfer when elections
repeatedly interrupt them. Weak proposal fairness alone permits an election
livelock; it is not sufficient to establish progress.

Openraft joint consensus, quorum intersection, message duplication, term
fencing, fresh-metrics guarantees, manifest reconciliation, multiple operations,
and actual peer retire/activate RPCs are abstracted, not independently verified.
Delayed work is modeled after admission to effective membership, not arbitrary
RPCs that have yet to enter Raft; that earlier race requires a transport-level
model or targeted service test.
In particular, this model does not prove that retiring a node is safe if a
concurrent cancellation later restores it as a desired voter. The `retired`
flag models an acknowledgment required for successful completion, not the
serving eligibility of a restored node.

## Fault controls

Every listed incorrect variant must fail with its specific property and exit code;
a generic TLC error does not count as a successful negative control.

| Incorrect configuration | Required counterexample |
| --- | --- |
| `IgnoreLeaseProtection` | Exit 12, `ActiveLeaseRecordsPresent`: deletes a still-protected record |
| `SkipCursorRewind` | Exit 13, `ReclamationProgress`: expired skipped data is never revisited |
| `LostReclaimHint` | Exit 12, `ReclaimReachable`: fenced cleanup loses the only route back to skipped data |
| `CollectStagingPayload` | Exit 12, `ReferencedPayloadsExist`: collection ignores inactive-bank roots |
| `PublishIncompleteSnapshot` | Exit 12, `PublicationComplete`: publishes before staging/verification completes |
| `IgnorePendingLearner` | Exit 12, `AbortIsClean`: cancellation finishes while a learner remains |

All switches are model-only. These controls demonstrate sensitivity to injected
defects, not the existence of corresponding Rust bugs.

## Recorded local results

On 2026-12-09, pinned TLC on Java 21 completed these searches on Windows:

| Baseline | Distinct reachable states | Result |
| --- | --- | --- |
| Retention smoke | 13,210 | All safety/temporal checks passed |
| Retention full | 996,686 | All safety/temporal checks passed |
| Lease command families | 147 | All checks passed; 17 complete histories exported |
| Snapshot ownership | 485 | All safety checks passed |
| Voter replacement | 3,450 | All safety/progress checks passed |

All six deliberately incorrect variants produced their named counterexamples.
Both Rust replay tests passed against the generated corpus, including the
reopen-after-every-command variant. The six Python runner/exporter unit tests
passed. These are local results; the newly added hosted CI workflow has not yet
executed. Input hashes and raw evidence are generated afresh by each gate run.

## Interpretation

A successful gate supports the stated properties within each model's finite
scope and assumptions, with TLC's reported fingerprint-collision risk.
Rust replay checks selected implementation histories; it is not a general
refinement proof. Increase bounds thoughtfully, and turn any counterexample
that maps to a real implementation defect into a Rust regression test.
