# Contributing to event-store-adapter-go

[日本語](./CONTRIBUTING.ja.md)

## Overview

This guide is for developers who change this repository. For how to use the library, see [README.md](README.md).

## Shared contract and decisions

This library follows the common contract shared by all implementations. The specification and the design decisions are kept in the hub repository:

- Specification: <https://github.com/j5ik2o/event-store-adapter/tree/main/docs/spec>
- Design decisions (ADR): <https://github.com/j5ik2o/event-store-adapter/tree/main/docs/adr>

Some files in this repository are copies of shared data, and CI checks them against SHA-256 values written in `.github/workflows/ci.yml` (the `lint` job):

- `conformance/manifest.json` (CI also runs `python3 tools/conformance/manifest.py verify`)
- `api-surface/surface.json` (to update it, follow [api-surface/README.md](api-surface/README.md))
- `user-docs/template.json` and `tools/user-docs/check.py`

## Local setup

- Go: `go.mod` declares `go 1.26.0` and `toolchain go1.27.3`. CI uses Go 1.27 (`actions/setup-go`).
- Python 3: CI uses Python 3.15 to run the scripts under `tools/` and the tests under `.github/`. `tools/user-docs/check.py` requires Python 3.10 or later.
- Node.js: CI uses Node.js 24 (`actions/setup-node`) for the `aislop` and `release-model` jobs.
- Docker: `make test` runs `./...`, which includes the tests in `internal/dynamodbtest`. They start DynamoDB Local in a container with testcontainers-go. The conformance runner for DynamoDB also uses a DynamoDB Local container. The SQLite tests (`sqlite/` and the SQLite part of the conformance runner) need no container: they use SQLite files in temporary directories and the pure Go driver `modernc.org/sqlite`, so no cgo or emulator is required. The Spanner tests (`spanner/`, `internal/spannertest` and the Spanner part of the conformance runner) start the Cloud Spanner emulator in a container with testcontainers-go. The image is pinned by digest in `internal/spannertest/environment.go`. A test never skips when the emulator does not start: it fails. The Bigtable tests (`bigtable/`, `internal/bigtabletest`, `internal/bigtableenvelope` and the Bigtable part of the conformance runner) start the Cloud Bigtable emulator the same way; the image is pinned by digest in `internal/bigtabletest/environment.go`, and the tests connect to it explicitly (they never set `BIGTABLE_EMULATOR_HOST`).
- Download the dependencies with `make prepare` (`go mod download`).
- Install the tools with `make install-tools` (staticcheck and goimports, both `@latest`) or with `bash setup.sh` (staticcheck `@latest`). CI pins staticcheck to `v0.8.2`.

## Checks

CI (`.github/workflows/ci.yml`) runs the following. Run the same commands locally before opening a pull request.

| CI job | Commands |
|---|---|
| `lint` | `python3 tools/conformance/manifest.py verify`, the SHA-256 checks of the shared files listed above, `python3 tools/user-docs/check.py`, `make vet` (`go vet ./...`), `go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...` |
| `test` | `make test` (`go test -race -v ./...`) |
| `release-checks` | `pip install -r .github/requirements-release.txt`, `python3 -m unittest discover -s .github -p 'test_*.py' -v`, a check that `python3 .github/release-gate.py module-path` prints the same module path as `go mod edit -json` (with `GOTOOLCHAIN=local`), `go install github.com/rhysd/actionlint/cmd/actionlint@v1.7.7` and `actionlint` |
| `release-model` | `bash .github/quint/run-quint.sh ci` with `@informalsystems/quint@0.32.0`, including `dynamodb_occ_mbt.qnt` typecheck (see [.github/quint/README.md](.github/quint/README.md)) |
| `quint-mbt` | `go vet -tags quint_mbt ./internal/quintmbt/...`, `staticcheck -tags quint_mbt ./internal/quintmbt/...`, and `go test -tags quint_mbt -race -count=1 -v ./internal/quintmbt/...` with `@informalsystems/quint@0.32.0` (replays Quint ITF traces against Memory and SQLite stores plus 3 negative controls) |
| `conformance` | `go test -count=1 -v ./internal/conformance/...` with the environment variable `CONFORMANCE_REPORT` set to the path of the report file (the test is skipped when it is not set). It runs the Memory, DynamoDB, SQLite, Spanner and Bigtable storages; `internal/conformance/required.json` lists the cases each storage must pass, and a listed case that is not executed fails the job |
| `aislop` | `npm ci`, `npm run check:aislop`, `npm run test:aislop` with Node.js 24 (`scripts/aislop-check-bootstrap.mjs` fetches the checker scripts pinned by ref and SHA-256 in `scripts/aislop-check-pin.json`) |

Other commands from the `Makefile`:

- `make fmt` runs `gofmt -s -w .` and rewrites files in place.
- `make check` runs `lint`, `vet`, `fmt`, and `test` in this order.
- The API surface check, `go test ./internal/apisurface/... -v`, is also covered by `make test`.

## Design history

[docs/design/next-major.md](docs/design/next-major.md) is the design record written while building v5. It is a record of that time, so check the README and the current code for the current behavior.

## Changes and releases

- Open pull requests against `main`. The `CI Success` job requires `lint`, `test`, `release-checks`, `release-model`, `quint-mbt`, `conformance`, and `aislop` to succeed.
- `main` is protected, so a release goes through a version pull request. Start it with the `Release` workflow (`.github/workflows/release.yml`, `workflow_dispatch` on `main`). Its inputs are `level` (`auto`, `patch`, `minor`, or `major`), `version` (an exact `X.Y.Z`; when set, `level` is ignored), `rehearsal` (opens a draft pull request titled "rehearsal, do not merge"), and `confirm_tag` (an existing release tag `vX.Y.Z`; when set, skips `version-pr`, verifies the tag against the release gate without pushing a tag, and runs `confirm` and `github-release`). Do not edit `version` by hand.
  1. The `version-pr` job checks the next version (greater than `version`, than the greatest release tag, and than the greatest version the Go module proxy lists; its major matches the module path in `go.mod`) and opens a pull request from `release/vX.Y.Z` that changes only `version`.
  2. Merge that pull request (squash) when the release should go out. To cancel, close it and delete the branch.
  3. The `tag` job checks the merged commit against the release gate (`.github/release-gate.py`) and pushes the tag `vX.Y.Z`. **Pushing the tag publishes the module**: the Go module proxy serves any tag of this repository.
  4. The `confirm` job waits until the proxy serves the version from the tagged commit (`.info`, `Origin.Hash`) and lists it (`@v/list`): 8 attempts, 5 minutes apart, 40 minutes in all.
  5. The `github-release` job creates the GitHub Release only after `confirm` succeeds, and marks the greatest release as latest.
- **Do not create, move, or delete `v*` tags by hand.** A tag pushed by hand is published without the release gate, and a deleted tag cannot be pushed again for the same version once the proxy has seen it.
- If `confirm` times out (the proxy was slow), re-run it with **Re-run failed jobs** on the workflow run. The `tag` job has succeeded, so it is not run again and the tag is not pushed twice; `confirm` and `github-release` run. Re-running all jobs is also safe: the gate sees that the tag already points at the commit and goes on to `confirm`. If the `tag` job failed after it pushed the tag, re-run it the same way. A `tag` job waiting in the `release-tag` concurrency group is cancelled when a newer one arrives; re-run the cancelled run. If a greater version has been tagged meanwhile, the gate refuses the older version and it is not released (the greater release contains its changes).
- If `confirm` fails because the proxy serves the version without `Origin.Hash` or from another commit, stop and check the proxy (`https://proxy.golang.org/<module>/@v/vX.Y.Z.info`) by hand. Do not create the GitHub Release.
- GitHub keeps re-runs for 30 days. After that, run the `Release` workflow (`workflow_dispatch` on `main`) with `confirm_tag=vX.Y.Z`. It verifies that `vX.Y.Z` exists on `origin` and points to an approved version-PR squash commit on `main`, never pushes a tag, runs `confirm` against the tagged commit, and then creates the GitHub Release (idempotently) and marks the greatest published `vX.Y.Z` release latest.
- To stop releasing, merge a pull request that sets `PUSH_RELEASE_TAG: 'false'` in `release.yml`. While it is `'false'`, the `tag` job writes the tag it would push to the job summary and pushes nothing.
- A new major version changes the module path. First merge a pull request that changes `go.mod` (for example to `/v6`) and every import, without changing `version`; then run the `Release` workflow with `level=major` or `version=6.0.0`.
- With `level=auto`, the bump is decided from Conventional Commits subjects: `feat` and `revert` give a minor bump, `!` after the type or a `BREAKING CHANGE:` or `BREAKING-CHANGE:` footer gives a major bump, and anything else gives a patch bump (`.github/semver-level.py`).
- Renovate opens dependency updates with the prefix `chore(deps):`. Minor, patch, pin, and digest updates are merged automatically (`renovate.json`).
