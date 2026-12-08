> この文書は [CONTRIBUTING.md](CONTRIBUTING.md) の日本語版です。英語版が正本で、食い違うときは英語版に従います。

# event-store-adapter-go への貢献

## 概要

この案内は、このリポジトリを変更する開発者向けです。ライブラリの使い方は [README.ja.md](README.ja.md) を参照してください。

## 共通の契約と判断

このライブラリは、すべての実装が共有する共通契約に従います。仕様と設計判断はハブのリポジトリにあります。

- 仕様: <https://github.com/j5ik2o/event-store-adapter/tree/main/docs/spec>
- 設計判断（ADR）: <https://github.com/j5ik2o/event-store-adapter/tree/main/docs/adr>

このリポジトリの一部のファイルは共通データの写しで、CI が `.github/workflows/ci.yml`（`lint` ジョブ）に書かれた SHA-256 と照合します。

- `conformance/manifest.json`（CI は `python3 tools/conformance/manifest.py verify` も実行します）
- `api-surface/surface.json`（更新の手順は [api-surface/README.md](api-surface/README.md) に従います）
- `user-docs/template.json` と `tools/user-docs/check.py`

## ローカルの準備

- Go: `go.mod` は `go 1.26.0` と `toolchain go1.27.3` を宣言しています。CI は Go 1.27 を使います（`actions/setup-go`）。
- Python 3: CI は Python 3.15 で、`tools/` 以下のスクリプトと `.github/` 以下の試験を実行します。 `tools/user-docs/check.py` は Python 3.10 以上が必要です。
- Node.js: CI は `aislop` と `release-model` のジョブで Node.js 24 を使います（`actions/setup-node`）。
- Docker: `make test` は `./...` を実行し、`internal/dynamodbtest` の試験を含みます。この試験は testcontainers-go で DynamoDB Local のコンテナを起動します。DynamoDB の適合の実行器も DynamoDB Local のコンテナを使います。SQLite の試験（`sqlite/` と適合の実行器の SQLite の部分）にコンテナは要りません。一時ディレクトリの SQLite ファイルと、cgo を使わない Go のドライバー `modernc.org/sqlite` を使うので、cgo もエミュレーターも不要です。Spanner の試験（`spanner/`、`internal/spannertest`、適合の実行器の Spanner の部分）は、testcontainers-go で Cloud Spanner エミュレーターのコンテナを起動します。イメージは `internal/spannertest/environment.go` で digest により固定しています。エミュレーターが起動しなくても試験は飛ばされず、失敗します。Bigtable の試験（`bigtable/`、`internal/bigtabletest`、`internal/bigtableenvelope`、適合の実行器の Bigtable の部分）は、同じ方法で Cloud Bigtable エミュレーターを起動します。イメージは `internal/bigtabletest/environment.go` で digest により固定し、試験は明示的に接続します（`BIGTABLE_EMULATOR_HOST` は設定しません）。
- 依存は `make prepare`（`go mod download`）で取得します。
- 道具は `make install-tools`（staticcheck と goimports。どちらも `@latest`）または `bash setup.sh`（staticcheck の `@latest`）で入れます。CI は staticcheck を `v0.8.2` に固定しています。

## 検査

CI（`.github/workflows/ci.yml`）は次を実行します。変更提案を出す前に、同じコマンドを手元で実行してください。

| CI のジョブ | コマンド |
|---|---|
| `lint` | `python3 tools/conformance/manifest.py verify`、上に挙げた共通ファイルの SHA-256 の照合、`python3 tools/user-docs/check.py`、`make vet`（`go vet ./...`）、`go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...` |
| `test` | `make test`（`go test -race -v ./...`） |
| `release-checks` | `pip install -r .github/requirements-release.txt`、`python3 -m unittest discover -s .github -p 'test_*.py' -v`、`python3 .github/release-gate.py module-path` が `go mod edit -json`（`GOTOOLCHAIN=local`）と同じモジュールの道筋を出すことの照合、`go install github.com/rhysd/actionlint/cmd/actionlint@v1.7.7` と `actionlint` |
| `release-model` | `@informalsystems/quint@0.32.0` で `bash .github/quint/run-quint.sh ci`（`dynamodb_occ_mbt.qnt` の型検査を含む、[.github/quint/README.md](.github/quint/README.md)） |
| `quint-mbt` | `@informalsystems/quint@0.32.0` で `go vet -tags quint_mbt ./internal/quintmbt/...`、`staticcheck -tags quint_mbt ./internal/quintmbt/...`、`go test -tags quint_mbt -race -count=1 -v ./internal/quintmbt/...`（Quint ITF トレースを Memory・SQLite 実装へ再生し負の対照 3 本を検証） |
| `conformance` | 環境変数 `CONFORMANCE_REPORT` に報告ファイルのパスを設定して `go test -count=1 -v ./internal/conformance/...`（未設定のときは試験が飛ばされます）。Memory、DynamoDB、SQLite、Spanner、Bigtable の保存先を実行し、`internal/conformance/required.json` が各保存先で成功すべきケースを挙げます。挙げたケースが実行されなければ、ジョブは失敗します |
| `aislop` | Node.js 24 で `npm ci`、`npm run check:aislop`、`npm run test:aislop`（`scripts/aislop-check-bootstrap.mjs` が `scripts/aislop-check-pin.json` の版と SHA-256 で固定した正本を取得して実行します） |

`Makefile` のその他のコマンド:

- `make fmt` は `gofmt -s -w .` を実行し、ファイルをその場で書き換えます。
- `make check` は `lint`、`vet`、`fmt`、`test` をこの順に実行します。
- API の公開形の検査 `go test ./internal/apisurface/... -v` は、`make test` にも含まれます。

## 設計の経緯

[docs/design/next-major.ja.md](docs/design/next-major.ja.md) は、v5 を作る際の設計の記録です。当時の記録なので、現在の振る舞いは README と現在のコードで確認してください。

## 変更とリリース

- 変更提案は `main` に向けて出します。`CI Success` ジョブは、`lint`、`test`、`release-checks`、`release-model`、`quint-mbt`、`conformance`、`aislop` のすべての成功を要求します。
- `main` は保護されているので、リリースは版上げの変更提案を通して行います。`Release` ワークフロー（`.github/workflows/release.yml`、`main` での `workflow_dispatch`）で始めます。入力は `level`（`auto`、`patch`、`minor`、`major`）、`version`（ちょうどの `X.Y.Z`。指定すると `level` は使いません）、`rehearsal`（題に「rehearsal, do not merge」と付けた下書きの変更提案を開きます）、`confirm_tag`（既存の正式版タグ `vX.Y.Z`。指定すると `version-pr` を飛ばし、タグを push せずに関門検証のうえ `confirm` と `github-release` だけを流します）です。`version` を手で編集しないでください。
  1. `version-pr` ジョブが次の版を確かめ（`version`、最大の正式版のタグ、Go のモジュールのプロキシの一覧の最大の版より大きく、major が `go.mod` のモジュールの道筋と合う）、`version` だけを変える変更提案を `release/vX.Y.Z` から開きます。
  2. リリースしてよいときに、その変更提案を（squash で）マージします。やめるときは、閉じて枝を消します。
  3. `tag` ジョブが、マージしたコミットをリリースの関門（`.github/release-gate.py`）にかけ、タグ `vX.Y.Z` を push します。**タグの push が公開です**。Go のモジュールのプロキシは、このリポジトリのどのタグも配ります。
  4. `confirm` ジョブが、プロキシがその版をタグのコミットから配り（`.info` の `Origin.Hash`）、一覧（`@v/list`）に出すまで待ちます。5 分おきに 8 回、全体で 40 分です。
  5. `github-release` ジョブは、`confirm` が通ったあとにだけ GitHub Release を作り、最大の版のリリースを latest にします。
- **`v*` のタグを手で作らない、動かさない、消さないでください。** 手で push したタグは、関門を通らずに公開されます。消したタグは、プロキシが一度見た版なら、同じ版で打ち直せません。
- `confirm` が時間切れで失敗したら（プロキシが遅かったら）、その実行の **Re-run failed jobs** で流し直します。`tag` ジョブは成功しているので再実行されず、タグを二度 push しません。`confirm` と `github-release` が動きます。全部のジョブの再実行でも安全です。関門は、タグがすでにそのコミットを指していることを見て、`confirm` に進みます。`tag` ジョブがタグの push のあとで失敗したときも、同じように再実行します。`release-tag` の concurrency で待っている `tag` ジョブは、新しいジョブが来ると取り消されます。取り消された実行を再実行してください。その間により大きい版が打たれていれば、関門は古い版を拒否し、その版はリリースされません（大きい版のリリースがその変更を含みます）。
- プロキシが `Origin.Hash` の無い版、または別のコミットの版を配って `confirm` が失敗したら、止めて、プロキシ（`https://proxy.golang.org/<module>/@v/vX.Y.Z.info`）を手で確かめてください。GitHub Release は作らないでください。
- GitHub の再実行は 30 日までです。過ぎたら、`Release` ワークフロー（`main` での `workflow_dispatch`）を `confirm_tag=vX.Y.Z` で起動します。`vX.Y.Z` が `origin` に存在し、`main` 上の版上げ変更提案の squash コミットを指すことを関門で検証し、タグの新規 push は一切行わずに、そのタグのコミットに対して `confirm` を流し、通過したあとに冪等に GitHub Release を作成して最大の公開済み `vX.Y.Z` リリースを latest にします。
- リリースを止めるときは、`release.yml` の `PUSH_RELEASE_TAG` を `'false'` にする変更提案をマージします。`'false'` の間、`tag` ジョブは打つはずのタグを job summary に書き、何も push しません。
- 新しい major はモジュールの道筋を変えます。先に `go.mod`（たとえば `/v6`）とすべての import を変える変更提案を、`version` を変えずにマージし、そのあとで `Release` ワークフローを `level=major` か `version=6.0.0` で起動します。
- `level=auto` のときは、Conventional Commits の件名から上げ幅を決めます。`feat` と `revert` は minor、型の後ろの `!` または `BREAKING CHANGE:` または `BREAKING-CHANGE:` のフッターは major、それ以外は patch です（`.github/semver-level.py`）。
- Renovate は、接頭辞 `chore(deps):` で依存の更新を出します。minor、patch、pin、digest の更新は自動でマージされます（`renovate.json`）。
