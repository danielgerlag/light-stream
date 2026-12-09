# Retention and replay leases: TLA+ model

This page describes the original abstract model only. The
[formal verification suite](README.md) adds command-level Rust correspondence,
snapshot/ownership checks, membership checks, and CI.

This is a bounded protocol model, not a proof of the Rust implementation.
It supplements, and does not replace, the release-binary verification contract.
No production behavior or Rust dependencies are changed.

## Model and implementation mapping

`RetentionLeases.tla` models one partition with a fixed committed tail.
Records are identified by their offsets; `retained` represents readable record
indexes, not physical payload objects. All commands are serialized and atomic,
as if committed and applied by the partition's data group.

| Model | Rust implementation |
| --- | --- |
| `Lower`, `Upper`, `Observations` | `SafeLeaseClock::advance` and `ClockObservation` in `crates/light-stream-storage/src/retention.rs` |
| `AdvanceFloor` | `advance_floor` in that module and `apply_advance_retention` in storage's `src/lib.rs` |
| `Admit`, `Active` | `admit`, `lease_is_effectively_active`, and `apply_admit_replay_lease` |
| `Renew` | `apply_renew_replay_lease` and `ReplayLease::renewed` in `crates/light-stream-core/src/replay.rs` |
| `Release`, `ExpiredLeases`, `Rewound` | `apply_release_replay_lease` and `expire_due_leases` |
| `Maintain` | `apply_maintain_retention`: skip protected offsets, delete eligible indexes, and advance the durable cursor |
| `ChangeLeader` | An abstract handoff that preserves the committed state, including clock bounds and leases |

The retention floor may advance past an active lease. This makes ordinary
cursors expire but does not permit reclamation of that lease's protected range.
Expiry and release rewind the maintenance cursor so skipped ranges are revisited.
Renewal must strictly extend the deadline without exceeding the original hard
deadline.

Each clock-bearing command chooses an observation whose interval contains
abstract real time `now`, with endpoint error at most `ClockError`.
Successive observations can regress, including across leader changes.
Persisted lower and upper bounds take the maximum of the old and observed bound.
Expiry uses the lower bound; admission and renewal use the upper bound.

## Checked properties

| Property | Meaning |
| --- | --- |
| `TypeOK` | State, cursor, offsets, and deadlines remain within their declared domains |
| `ClockSound`, `ClockOrdered` | The lower bound does not exceed real time; the upper bound is no more than the permitted error ahead of real time; persisted bounds stay ordered |
| `UnexpiredRecordsPresent` | No record at or above the retention floor is reclaimed |
| `ActiveLeaseRecordsPresent` | Every effectively active lease retains its entire range, including below the floor |
| `NoEarlyExpiry` | A lease is never marked expired before its deadline in abstract real time |
| `LeaseDeadlinesBounded` | Admitted ranges are nonempty and renewal cannot exceed hard expiry |
| `FloorMonotone`, `ClockMonotone` | The retention floor and persisted clock bounds never decrease |
| `ReclamationProgress` | Every retained record below the floor is eventually reclaimed |

Progress assumes weak fairness for time advancement and maintenance: continuously
enabled work eventually runs. It assumes an available leader, not availability
through arbitrary permanent partitions or crashes.

`RetentionLeases.cfg` explores two records, two lease identities, two leaders,
clock error one, duration one, and hard lifetime two. Admission stops after time
one, and time advances through five. The required bound
`MaxTime >= LastAdmission + 2 * ClockError + HardLifetime` lets even the latest
admitted lease expire despite the most conservative clock observations.
This closes the finite model without assuming leases simply disappear.
There are no state constraints, symmetry reductions, or randomized simulation.

## Run with TLC

Use Java 21 and the official TLA+ tools release
[`v1.8.0`](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0).
The `tla2tools.jar` SHA-256 is
`28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b`.
Keep Java, the JAR, logs, and TLC state outside the checkout.

From the repository root in PowerShell, with Java on `PATH`:

```powershell
$TlcJar = Join-Path $env:TEMP 'tla2tools-1.8.0.jar'
Invoke-WebRequest 'https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar' -OutFile $TlcJar
if ((Get-FileHash $TlcJar -Algorithm SHA256).Hash -ne '28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b') {
    throw 'TLC checksum mismatch'
}
$Run = Join-Path $env:TEMP ('light-stream-tla-' + [guid]::NewGuid())
New-Item -ItemType Directory $Run | Out-Null
java -XX:+UseParallelGC -Xmx2g -cp $TlcJar tlc2.TLC `
    -workers 2 -noGenerateSpecTE -metadir (Join-Path $Run 'baseline') `
    -config .\verification\tla\RetentionLeases.cfg `
    .\verification\tla\RetentionLeases.tla 2>&1 |
    Tee-Object (Join-Path $Run 'baseline.log')
if ($LASTEXITCODE -ne 0) { throw 'Retention model failed; inspect baseline.log' }
```

Success requires exit code zero, a completed search with no states left on the
queue, and completed temporal-property checking. A progress report, timeout,
or successful parse alone is not a pass.

### Counterexample controls

Two intentionally incorrect configurations demonstrate that the properties
detect both premature deletion and stalled reclamation. These use one record,
one lease, one leader, and an exact clock for small witnesses.
The switches exist only in the model, not in product code.

```powershell
$Cases = @{
    IgnoreLeaseProtection = 12
    SkipCursorRewind = 13
}
foreach ($Case in $Cases.Keys) {
    java -XX:+UseParallelGC -Xmx2g -cp $TlcJar tlc2.TLC `
        -workers 2 -noGenerateSpecTE -metadir (Join-Path $Run $Case) `
        -config ".\verification\tla\$Case.cfg" `
        .\verification\tla\RetentionLeases.tla 2>&1 |
        Tee-Object (Join-Path $Run "$Case.log")
    if ($LASTEXITCODE -ne $Cases[$Case]) {
        throw "Expected counterexample missing or TLC failed unexpectedly: $Case"
    }
}
```

Inspect the named violation as well as the exit code:

- `IgnoreLeaseProtection.cfg` must violate `ActiveLeaseRecordsPresent`:
  admit a lease, advance the floor past its record, then reclaim the still-leased
  record without advancing time.
- `SkipCursorRewind.cfg` must violate `ReclamationProgress`:
  skip a protected record, let the lease expire, then stutter forever with the
  cursor at the floor and the expired record still retained.

These are deliberately injected model defects, not discovered Rust bugs.

## Recorded check

On 2026-12-09, TLA+ tools `v1.8.0` (TLC build `2026.12.06.053005`,
revision `ee917f6`) with Temurin Java 21 and two workers produced:

| Configuration | Observed result |
| --- | --- |
| `RetentionLeases.cfg` | Exit 0; 12,626,060 generated states, 996,686 distinct states, depth 16, queue empty; all invariants and temporal properties passed |
| `IgnoreLeaseProtection.cfg` | Exit 12; `ActiveLeaseRecordsPresent` violated |
| `SkipCursorRewind.cfg` | Exit 13; `ReclamationProgress` violated |

The full baseline search took approximately eleven minutes with a 2 GiB heap.
TLC's calculated optimistic fingerprint-collision estimate was `6.3E-7`;
the search is not a collision-free proof.
The SHA-256 digests of the checked inputs are:

```text
RetentionLeases.tla  367e94c50b2b00a83b2aca1bd10ee1e142d9c6a1f3194f000bb02718e1aacb62
RetentionLeases.cfg  ca8b697fe7fb3d14604193d1be73e0938376a4789f793e0dc6b2a66d72ceaa59
```

## Scope and limitations

- Each lease identity is admitted at most once; there is no unbounded stream of
  new records or leases. Change the constants to explore larger finite bounds.
- Commands model successful admission, renewal, release, and floor advancement.
  Failed requests, their possible expiry cleanup, duplicate receipts, generation
  numbers, byte budgets, authentication, and export fences are not modeled.
- Maintenance examines one offset per command instead of the implementation's
  bounded loop and whole-range skips. This exposes interleavings at a finer
  granularity; no formal refinement relation to that loop is claimed.
- Clock observations are assumed sound. The model does not establish that a
  machine's clock meets the configured error bound, or cover observations that
  the implementation rejects as inconsistent.
- Leader changes preserve all committed state by assumption. Elections, quorum,
  transport, uncommitted proposals, storage write failures, and interrupted
  RocksDB batches are outside the model.
- Reclamation means record-index deletion. Raft payload ownership, physical
  garbage collection, snapshots, bank switching, and multi-group membership
  require separate models.

A passing bounded search supports these protocol properties under these
assumptions. It is not an unbounded mathematical proof or evidence that arbitrary
Rust executions refine the specification. Any counterexample that maps to a
real implementation defect should also become a focused Rust regression test.
