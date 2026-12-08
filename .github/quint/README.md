# Release path model (Quint)

`release_path.qnt` models the release path: the version pull request, the merge, the release gate, the tag, the publish target, the checks after publishing and the GitHub release. `release_path_test.qnt` runs fixed paths through the model.

The model was written for the release path design of the event-store-adapter repositories (the js shape of j5ik2o/event-store-adapter-js#1158 applied to java, kotlin, scala, rs and go). This repository is event-store-adapter-go. The model is synced with j5ik2o/event-store-adapter-rs (`.github/quint/` at `f3273c4d`, including `rs#399` and `rs#401`) with the go changes of R7 added. The new constants default to the old behaviour, so the instances of the other languages keep their behaviour:

- `PROXY_PRECHECK`: the gate reads the proxy list (`@v/list`). `gateLatest` (the greatest version the gate compares with) is the greater of the greatest remote release tag and the greatest version the proxy lists, so deleting a tag does not lower it.
- `TAG_DELETION`: tags may be deleted (0: never, 1: only after the proxy shows the version, 2: at any time). `everTagged` keeps every tag that was ever pushed, and I1, I5, `legacyFromItsTag` and I8b read it.
- `EXISTS_RESUMES`: when the tag already points at the commit, the gate returns `exists` and the run goes on to the confirmation and the release (`false` is the rs shape, which does nothing).
- `tagJobAt(id, d, crashAfterPush)`: the tag job can fail after it pushed the tag (for go, after it published). The guards `canPoll`, `canRerunConfirm` and `releaseReady` are predicates, and the go invariants I8d `goReleaseRecoverable` and I8e `goUnconfirmedTagResumes` use the same predicates.
- `TARGET_REFUSES_REPUBLISH` (`rs#401`): when `true`, a duplicate `submit` on an already `Processing` or `Published` version records the version in `publishFailed` (modeling targets such as npm that reject republishing the same version and fail the job; `LEGACY` and `TAG_IS_PUBLISH` are excluded). Existing instances (including `go`) keep `false`. For synchronous targets (`ASYNC_PORTAL = false`), `publishJobAt` records `jobOk` upon normal completion without failure or duplicate refusal; for asynchronous portals (`ASYNC_PORTAL = true`), `publishFailed` on `Failed` is recorded when `confirmPoll` observes `Failed` and transitions `confirm[v]` to `Rejected`.

The go instances have the shape of `release.yml`:

- `TAG_IS_PUBLISH = true`: pushing the tag publishes the version; there is no publish job.
- `RELEASE_AFTER_CONFIRM = true`: the GitHub release is created only after the proxy serves the version (I17).
- `CONFIRM_ATTEMPTS = 8`, at most 7 checks of delay: `go-proxy.py confirm` starts the k-th check at t0 + 5k minutes (k = 0 to 7), so the last check starts 35 minutes after the first, after the 30 minutes the proxy may remember a miss. The script stops at 42 minutes (its deadline), before the job limit of 45 minutes.

`go`, `goTagDeleted` and `goSlowProxy` are expected to have no violation. `goManualTags` (a tag pushed by hand; the remaining risk that CONTRIBUTING forbids), `goNoProxyPrecheck`, `goDeleteBeforeVisible` (a tag deleted before the proxy shows it; the gate cannot see it), `goReleaseNotGated`, `goShortConfirm` (a wait shorter than the proxy delay, as in js#1161), `goNoRerunConfirm` and `goExistsStops` are expected to violate an invariant. `goPathsTest` runs the fixed go paths: the release waits for the confirmation, a timeout is recovered by re-running only the confirmation, a tag job that fails after the push goes on through `exists` without tagging twice, and a deleted tag does not lower the greatest version.

Outside the model (the tests in `.github/test_*.py` check them): the bytes of `version` and `go.mod`, `Origin.Hash` of the proxy, broken proxy responses, and the deadlines of the requests.

## Legacy wait-timeout design (`rs#390`, `scala#937`, `rs#385`)

Pre-migration versions (`LEGACY`, e.g. `v5.2.0` in kotlin and scala) are published by re-running the old release workflow (`publishLegacy`) under manual procedure R3 (verify no `Processing` or `Published` deployment exists on Central Portal before re-running). They do not run the new `publishJob` / `resumePublishJob` workflow.

- **State on `confirmPoll` wait timeout (`waitTimedOut`)**: For `LEGACY` versions, `confirmPoll` does not delete `confirm[v]` and does not add `v` to `publishFailed` (matching `portalResolveAt`'s `Failed` branch). Instead, it marks `confirm[v]` as `TimedOut` with `whileProcessing: true`.
- **Recovery paths**:
  - While `Processing` or after `Published` (with reflection delay `d > 0`): `rerunConfirm(v)` resets `confirm[v]` to `Waiting` (allowed for `LEGACY` even when `whileProcessing` is `true`, modeling the operator re-checking Central Portal / repo1), and `confirmPoll(v)` advances `clock` until `isVisible(s, v)` and `Confirmed` hold.
  - If Central Portal resolves to `Failed`: `publishLegacy(v)` can resubmit under R3.
- **No duplicate legacy publish**: Because `LEGACY` versions never enter `publishPending`, `publishFailed`, or `publishSkipped`, `rerunPublishJob` / `publishJob` (including `OLD_PUBLISH` in `scalaBeforeR5`) can never run on a `LEGACY` version or race with manual `publishLegacy`. This fixes `rs#385`, so `scalaBeforeR5` now runs under full `safety` in `run-quint.sh full`.
- **Invariant and witness**: `I8d` (`legacyRecoverable`, included in `safety`) asserts that `LEGACY` versions never enter `publishPending`/`publishFailed`/`publishSkipped` and always keep a recoverable `confirm` entry while `inFlightOrDone` and not yet visible. `wLegacyWaitTimedOut` witnesses reachability of the `LEGACY` wait-timeout state, and `legacyTimeoutTest` exercises the `scala#937` path end to end.
- **Scope and limits**: `confirmPoll` polls at the current `clock` (`t0`) first and advances `clock` by 1 only when waiting for the next poll (`rs#386` / `rs#399`), so the `k`-th poll runs at `t0 + (k - 1)` matching the implementation's sleep position. Time is abstracted as discrete `confirmPoll` ticks; wall-clock drift and out-of-band workflow edits outside the modeled actions are not modeled.

## Running

```sh
bash .github/quint/run-quint.sh ci          # what CI runs: typecheck (including dynamodb_occ_mbt.qnt), every quint test (release_path + dynamodb_occ), positive and negative instances with 500 samples
bash .github/quint/run-quint.sh full 3000   # every instance (release_path + dynamodb_occ + dynamodb_occ_mbt); run it locally when a model changes and put the result in the pull request
```

The script uses `quint` from `PATH`, or the command in `QUINT` (CI uses `npx --yes @informalsystems/quint@0.32.0`). It runs one check at a time.

quint fetches its Rust evaluator (`evaluator/v0.6.0`) from the GitHub API without authentication when `$QUINT_HOME/rust-evaluator-v0.6.0/quint_evaluator` is missing (`QUINT_HOME` defaults to `~/.quint`). That API allows 60 requests an hour per IP, which shared runners often have used up. CI therefore runs `fetch-evaluator.sh` first: it downloads the evaluator with `gh` and the job's token, checks its SHA-256, and puts it in `$QUINT_HOME`.

When `release-gate.py` or `go-proxy.py` changes what it decides, change the model first, then the code.

---

# DynamoDB EventStore OCC model (`dynamodb_occ.qnt`)

`dynamodb_occ.qnt` is a clean-room Quint specification of the runtime DynamoDB EventStore protocol implemented in `event-store-adapter-go`: optimistic concurrency control (OCC), monotonic contiguous `seq_nr`, snapshot/event consistency, concurrent conflict-and-retry, and non-atomic `BatchGetItem` snapshot reads with replay consistency. `dynamodb_occ_test.qnt` executes deterministic paths, witness reachability tests, and negative control tests against the model.

Unlike dynamic-range specs that fail Apalache's constant-bound requirement (`Expected a constant integer expression`), `dynamodb_occ.qnt` is designed for both random simulation (`quint run`) and Apalache symbolic bounded model checking (`quint verify`) by using static constant bounds (`1.to(MAX_SEQ)`), flat integer event keys (`a * (MAX_SEQ + 1) + seqNr`), fixed-width `SeqBits` bitvectors (`MAX_SEQ <= 5`), independent `var` state variables (enabling Apalache `UNCHANGED` frame pruning), and `overlapsBits` / `loadedHasDuplicate` to detect duplicate event replay.

## Criterion 1: Real-System Correspondence

`event-store-adapter-go` exposes `eventstore.EventStore[E, A]` (`event_store.go`) via `dynamodb.New[E, A]` (`dynamodb/new.go`) and `eventstore.NewOperationEntry` (`operation_entry.go`), backed by `dynamodb.opened` (`dynamodb/open.go`). Write preparation and `TransactWriteItems` construction live in `dynamodb/persist_event.go` and `dynamodb/persist_event_and_snapshot.go`, error classification in `dynamodb/write_errors.go`, journal queries in `dynamodb/get_events.go`, snapshot reads in `dynamodb/get_snapshot.go`, item decoding in `dynamodb/read_items.go`, and input validation in `operation_entry.go`, `seq_nr.go`, `event_envelope.go`, and `snapshot_envelope.go`. The wire protocol is verified by `conformance/dynamodb/*.json`.

### State Variables

| Model State Variable | Real DynamoDB / Go Implementation Correspondence |
|---|---|
| `journal: int -> int` (`eventKey(aid, seq_nr) -> eventId`) | `journal` table (`PK=aid (S)`, `SK=seq_nr (N)`): `eventWrite` Put (`dynamodb/persist_event.go`), `opened.GetEventsByIDSinceSeqNr` Query (`dynamodb/get_events.go`, `conformance/dynamodb/layout.json`) |
| `headSeq: aid -> int`, `headLastEventId: aid -> int` | `head` table (`PK=aid (S)`, `seq_nr (N)` serves as both current head and OCC version token, `events (L)`): `eventWrite` Put/Update (`dynamodb/persist_event.go`, `0` = absent) |
| `snapSeq: aid -> int`, `snapBits: aid -> SeqBits` | `snapshot` table current item (`PK=aid (S)`, `SK=skey (N)=0`, `seq_nr (N)`, `payload (B)`): `opened.persistPreparedEventAndSnapshot` Put (`dynamodb/persist_event_and_snapshot.go`), `opened.GetLatestSnapshotByID` BatchGetItem (`dynamodb/get_snapshot.go`, `0` = absent) |
| `writers: w -> WriterState` | Concurrent callers holding `eventstore.EventStore[E, A]` and `eventstore.SnapshotRead[A]{Snapshot, HeadSeqNr}` (`event_store.go`) |
| `commitLog`, `commitCount`, `nextEventId`, `flags` | Ghost / specification history variables and witness flags used only by invariants and witnesses |

### Actions and DynamoDB Condition Expressions

| Model Action | Go Method & DynamoDB Request | Guard / `ConditionExpression` |
|---|---|---|
| `readHeadFirst` → `readSnapshotSecond` | `opened.GetLatestSnapshotByID` (`dynamodb/get_snapshot.go`, `BatchGetItem`, `ConsistentRead=true`) | Non-atomic across `head` and `snapshot(skey=0)`; concurrent commits may interleave (`R-8`: `Snapshot.SeqNr() > HeadSeqNr`). If `head` is absent, returns `(nil, nil)` (`R-1`). |
| `readSnapshotFirst` → `readHeadSecond` | Same `BatchGetItem` with opposite item arrival order | Models `head` advancing ahead of `snapshot(skey=0)` (`HeadSeqNr > Snapshot.SeqNr()`) and `R-1` when `head` is absent. |
| `readEventsSince` | `opened.GetEventsByIDSinceSeqNr` (`dynamodb/get_events.go`, `Query`, `aid = :aid AND seq_nr >= :seq_nr`, `ConsistentRead=true`, `ScanIndexForward=true`) | Replays from `Snapshot.SeqNr() + 1` (or `1` when `SnapshotRead` or `SnapshotRead.Snapshot` is `nil`), matching the `SnapshotRead` contract. Tracks duplicate overlap via `overlapsBits` / `loadedHasDuplicate`. |
| `persistEvent` | `EventStore.PersistEvent` → `opened.persistPreparedEvent` / `eventWrite` (`dynamodb/persist_event.go`, `TransactWriteItems`: `journal` Put + `head` Put/Update) | `journal` (`journalAction=0`): `attribute_not_exists(aid)` (composite key `(aid, seq_nr)`). `head` (`headAction=1`, `seq_nr == 1`): `attribute_not_exists(aid)` (`ReturnValuesOnConditionCheckFailure=ALL_OLD`). `head` (`seq_nr > 1`): `seq_nr = :prev` (`:prev = seq_nr - 1`, `ALL_OLD`). |
| `persistEventAndSnapshot` | `EventStore.PersistEventAndSnapshot` → `opened.persistPreparedEventAndSnapshot` (`dynamodb/persist_event_and_snapshot.go`, `TransactWriteItems`: `journal` Put + `head` Put/Update + `snapshot(skey=0)` Put) | Same `journal` and `head` conditions + `PrepareEventAndSnapshot` (`operation_entry.go`, `W-9`: `event.seqNr == snapshot.seqNr`). `snapshot(skey=0)` Put has no condition of its own and relies on `TransactWriteItems` atomicity. |
| `retryAfterConflict` | Caller retry loop after `*eventstore.OptimisticLockError` (`classifyWriteError` in `dynamodb/write_errors.go` on `TransactionConflict`, `headAction` `ConditionalCheckFailed` with `seqNr == 1` or `seqNr <= headSeqNr`, or `journalAction` `ConditionalCheckFailed`) | Reloads via `GetLatestSnapshotByID` + `GetEventsByIDSinceSeqNr` before re-attempting write. |
| `attemptGapWrite` | `PersistEvent` with `seq_nr = head + 2` | Rejected by `head` condition (`seq_nr = :prev` / `attribute_not_exists(aid)`); classified by `classifyWriteError` as `*eventstore.ContractViolationError{Rule: "W-8"}` when `seqNr > headSeqNr + 1`. |
| `attemptZeroSeqWrite` | `PersistEvent` with `seq_nr = 0` | Rejected before DynamoDB call by `EventEnvelope.Validate` / `SeqNr.ValidateAsEventSeqNr` (`seq_nr.go`, `W-6`). |
| `attemptMismatchedSnapshotWrite` | `PersistEventAndSnapshot` with `snapshot.seq_nr != event.seq_nr` | Rejected before DynamoDB call by `PrepareEventAndSnapshot` (`operation_entry.go`, `W-9`). |

## Criterion 2: Assumptions, Bounds, and Out-of-Scope Boundaries

- **Model bounds**:
  - `dynamodbOcc`: `AGGREGATES = 1.to(2)`, `WRITERS = 1.to(3)`, `MAX_SEQ = 4`.
  - `dynamodbOccHighContention`: `AGGREGATES = Set(1)`, `WRITERS = 1.to(3)`, `MAX_SEQ = 5`.
  - `dynamodbOccVerify`: `AGGREGATES = Set(1)`, `WRITERS = 1.to(2)`, `MAX_SEQ = 3`, using `init` + `stepCore` (protocol read/write/retry transitions without store-no-op invalid-input rejections, registered in `quint-verify.json` for Apalache `quint verify --max-steps=5 --invariant=safety` to cover initialization and first writes).
  - `dynamodbOccContentionVerify`: Same constants, using reachable `initSeeded` (after `e1+s1` committed and both writers loaded `seq=1`) + `stepCore`, registered in `quint-verify.json` (`--max-steps=4 --invariant=safety`) to reach concurrent stale-writer conflicts (2 steps) and non-empty replay after a committed event (4 steps).
  - `dynamodbOccRetryVerify`: Same constants, using reachable `initAfterConflict` (after `w1` committed `e2` and `w2` hit `OptimisticLock` into `Conflict`) + `stepCore`, registered in `quint-verify.json` (`--max-steps=4 --invariant=safety`) to reach non-empty replay (3 steps) and post-conflict retry commit success (`wConflictThenRetrySucceeded`, 4 steps).
  - Random exploration: `STEPS = 30`, `SEED = 7`, `500` samples in `run-quint.sh ci`, `3000` samples in `run-quint.sh full`.
- **Assumptions**:
  - Single-item reads (`head`, `snapshot(skey=0)`) and `journal` queries use `ConsistentRead = true` (matches `DY-9`, `DY-10`, `DY-11`).
  - `TransactWriteItems` provides serializable all-or-nothing atomicity across `journal`, `head`, and `snapshot(skey=0)` in the positive instances.
  - Event payloads are abstracted as unique monotonic integer IDs in `journal` / `commitLog`; snapshot and restored writer coverage is tracked as exact `SeqBits` bitvectors over `1..MAX_SEQ` (`MAX_SEQ <= 5`) with `overlapsBits` duplicate detection so any missing, skipped, or replayed-twice sequence is immediately observable.
- **Intentionally unmodeled (out of scope)**:
  - **Snapshot retention and TTL** (`opened.retainHistory` / `deleteHistory` / `markHistory` in `dynamodb/retention.go`, `skey = seq_nr` history items, `active_history_seq_nr` GSI, `ttl`): Runs best-effort after transaction commit and cannot alter commit outcome or `skey = 0` current snapshot state (`conformance/dynamodb/retention.json`).
  - **Network partitions / indeterminate commit outcomes** (timeout after server commit, SDK transport retries): `classifyWriteError` maps non-cancellation transport failures directly to `*eventstore.StorageError` without client-side idempotency tokens.
  - **Item size limits (`itemSizeUpperBound` / `D-7` 400KB in `dynamodb/item_size.go`), `Query` pagination (`LastEvaluatedKey`), `BatchGetItem` retry backoff (`waitForSnapshotRetry`), `__config__` initialization (`dynamodb/configuration.go`), `occurred_at` wall-clock timestamps, and serializer failures**: Orthogonally covered by `conformance/dynamodb/{configuration,item-shapes,read,write-errors}.json`.

## Criterion 3: Positive Invariants, Negative Mutations, and Witness Reachability

### Positive Invariants (`safety`)

1. `seqNrMonotonicAndContiguous` (I1): `headStepBroken == false`; when `headSeq[a] > 0`, `headSeq[a] <= MAX_SEQ` and `journal` keys for `a` equal `1..headSeq[a]` (no gaps, no orphans). When `headSeq[a] == 0`, `journal` and `snapshot` for `a` are empty.
2. `noDuplicateOrOverwrite` (I2): `journalOverwritten == false`, and every stored `journal[eventKey(a, k)]` matches the immutable `commitLog[eventKey(a, k)]`.
3. `snapshotConsistentWithJournal` (I3): `snapMonoBroken == false`; when `snapSeq[a] > 0`, `headSeq[a] > 0`, `snapSeq[a] <= headSeq[a]`, and `snapBits[a]` equals `prefixBits(snapSeq[a])` and is a subset of `journal` for `a`.
4. `headMatchesLatestJournal` (I4): `headSeq[a] == maxJournalSeqOf(journal, a)` and `journal[eventKey(a, headSeq[a])] == headLastEventId[a]`.
5. `replayConsistency` (I5): Every writer in `ReadyToWrite` holds `not(loadedHasDuplicate)` and `loadedBits == prefixBits(loadedSeqNr)` with `0 <= loadedSeqNr <= commitCount[a]` (even after non-atomic `R-8` reads where `observedSnapSeq > observedHeadSeq`), and combining current `snapBits[a]` with `journal` from `snapSeq[a] + 1` has no overlap (`not(overlapsBits(baseBits, tailBits))`) and equals `prefixBits(commitCount[a])`.
6. `occLinearizable` (I6): `commitCount[a] == headSeq[a]` (no lost updates under concurrent writers).

### Negative Mutation Instances (Non-Vacuity Proofs)

| Negative Instance | Disabled Safeguard | Expected Violated Invariant |
|---|---|---|
| `noHeadOccCheck` | `CHECK_HEAD_OCC = false` (drops `head` `ConditionExpression`) | `seqNrMonotonicAndContiguous` |
| `noJournalNotExists` | `CHECK_HEAD_OCC = false`, `CHECK_JOURNAL_NOT_EXISTS = false` (drops `journal` `attribute_not_exists(aid)`) | `noDuplicateOrOverwrite` |
| `noSnapshotSeqCheck` | `CHECK_SNAPSHOT_SEQ_MATCH = false` (drops `W-9` check) | `snapshotConsistentWithJournal` |
| `nonAtomicWrite` | `ATOMIC_TX = false` (allows partial `journal` write when `head` fails) | `seqNrMonotonicAndContiguous` |
| `replayFromHeadBug` | `REPLAY_FROM_SNAP_PLUS_ONE = false` (replays from `HeadSeqNr + 1` instead of `Snapshot.SeqNr() + 1`) | `replayConsistency` |

### Witnesses and Path Tests (`dynamodb_occ_test.qnt`)

- `dynamodbOccPathsTest` exercises all actions and reaches all 8 witnesses (`wEventOnlyCommitted`, `wEventAndSnapCommitted`, `wConflictObserved`, `wConflictThenRetrySucceeded`, `wSnapAheadOfHeadObserved`, `wGapRejected`, `wInvalidInputRejected`, `wReplayCompleted`), including conformance scenarios `R-1`, `R-8` (`dynamodb-snapshot-ahead-of-head`), `W-6`, `W-8`, `W-9`, and `DY-19`.
- `dynamodbOccVerifyPathsTest` proves that `initSeeded` and `initAfterConflict` are exact reachable states from `init`, and verifies that concurrent conflict (2 steps), non-empty replay (4 steps), and post-conflict retry commit success (4 steps) are reachable within the `max_steps` bounds configured in `quint-verify.json`.
- `replayFromHeadBugTest` is a deterministic negative control proving that `REPLAY_FROM_SNAP_PLUS_ONE = false` triggers duplicate replay (`loadedHasDuplicate == true`) on the `R-8` (`headSeq=1`, `snapSeq=2`) path and violates `replayConsistency`.

## Criterion 4: CI Integration

- **Random simulation & path tests**: `.github/quint/run-quint.sh` executes `dynamodb_occ.qnt`, `dynamodb_occ_test.qnt`, and `dynamodb_occ_mbt.qnt` (`typecheck` in `ci`; `OCC_MBT_POSITIVE` simulation with `--step=stepMbt` in `full`) alongside `release_path.qnt`.
- **Apalache symbolic verification**: `quint-verify.json` registers `dynamodbOccVerify` (`max_steps: 5`, `timeout_sec: 300`), `dynamodbOccContentionVerify` (`max_steps: 4`, `timeout_sec: 300`), and `dynamodbOccRetryVerify` (`max_steps: 4`, `timeout_sec: 300`), executed by `.github/workflows/quint-verify.yml`.
- **Model-Based Testing against Go `EventStore` (`dynamodb_occ_mbt.qnt` + `internal/quintmbt/`)**: `dynamodb_occ_mbt.qnt` imports `dynamodb_occ` with a qualified alias (`as occ`) and replaces the two-phase non-atomic reads with atomic `readLatestSnapshot` and `retryReadLatestSnapshot` actions (`dynamodbOccMbt` and `dynamodbOccHighContentionMbt`). The `quint-mbt` job in `.github/workflows/ci.yml` runs `go test -tags quint_mbt -race -count=1 -v ./internal/quintmbt/...` with `@informalsystems/quint@0.32.0`, replaying ITF traces (`quint run --mbt --out-itf`) against both `memory` and `sqlite` implementations, verifying post-step store state (`headSeq`, `snapSeq`, `snapBits`, `journal`) and error classification, and checking 3 automated negative controls (`swallow_occ`, `drop_snapshot`, `misclassify_w8`) at the `EventStore` boundary. Regular `go test ./...` runs pure ITF parser and error-mapping unit tests without requiring the `quint` CLI.
