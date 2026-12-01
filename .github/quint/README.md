# Release path model (Quint)

`release_path.qnt` models the release path: the version pull request, the merge, the release gate, the tag, the publish target, the checks after publishing and the GitHub release. `release_path_test.qnt` runs fixed paths through the model.

The model was written for the release path design of the event-store-adapter repositories (the js shape of j5ik2o/event-store-adapter-js#1158 applied to java, kotlin, scala, rs and go). This repository is event-store-adapter-go. The model is the one of j5ik2o/event-store-adapter-rs (`.github/quint/` at `bde9f7f`) with the go changes of R7 added. The new constants default to the old behaviour, so the instances of the other languages keep their behaviour:

- `PROXY_PRECHECK`: the gate reads the proxy list (`@v/list`). `gateLatest` (the greatest version the gate compares with) is the greater of the greatest remote release tag and the greatest version the proxy lists, so deleting a tag does not lower it.
- `TAG_DELETION`: tags may be deleted (0: never, 1: only after the proxy shows the version, 2: at any time). `everTagged` keeps every tag that was ever pushed, and I1, I5, `legacyFromItsTag` and I8b read it.
- `EXISTS_RESUMES`: when the tag already points at the commit, the gate returns `exists` and the run goes on to the confirmation and the release (`false` is the rs shape, which does nothing).
- `tagJobAt(id, d, crashAfterPush)`: the tag job can fail after it pushed the tag (for go, after it published). The guards `canPoll`, `canRerunConfirm` and `releaseReady` are predicates, and the go invariants I8d `goReleaseRecoverable` and I8e `goUnconfirmedTagResumes` use the same predicates.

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
- **Scope and limits**: First-poll clock offset (`rs#386`) is out of scope. Time is abstracted as discrete `confirmPoll` ticks; wall-clock drift and out-of-band workflow edits outside the modeled actions are not modeled.

## Running

```sh
bash .github/quint/run-quint.sh ci          # what CI runs: typecheck, every quint test, 3 go and 9 negative go instances with 500 samples
bash .github/quint/run-quint.sh full 3000   # every instance; run it locally when the model changes and put the result in the pull request
```

The script uses `quint` from `PATH`, or the command in `QUINT` (CI uses `npx --yes @informalsystems/quint@0.32.0`). It runs one check at a time.

quint fetches its Rust evaluator (`evaluator/v0.6.0`) from the GitHub API without authentication when `$QUINT_HOME/rust-evaluator-v0.6.0/quint_evaluator` is missing (`QUINT_HOME` defaults to `~/.quint`). That API allows 60 requests an hour per IP, which shared runners often have used up. CI therefore runs `fetch-evaluator.sh` first: it downloads the evaluator with `gh` and the job's token, checks its SHA-256, and puts it in `$QUINT_HOME`.

When `release-gate.py` or `go-proxy.py` changes what it decides, change the model first, then the code.
