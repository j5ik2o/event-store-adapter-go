#!/usr/bin/env bash
# 関門 (release-gate.py check) にかける事実を、指定のディレクトリに書く。
# j5ik2o/event-store-adapter-rs の .github/release-gate-inputs.sh（bde9f7f）を写し、版のファイルを version に替え、
# go.mod（go-mod）とプロキシの一覧（proxy-list）を足したもの（設計 R7 v2 §2.2）。
# 使い方: release-gate-inputs.sh <コミット> <出力先>
# 環境変数: GH_TOKEN、GITHUB_REPOSITORY、PULLS_RETRY_SECONDS（既定 10。PR の照会を再試行する間隔）、
#           GO_PROXY_URL（go-proxy.py が読む。既定 https://proxy.golang.org）
# 親（またはコミット）に version が無いときは、parent-version（または version）を書かない。関門はそれを「無い」と読む。
# タグを打つ前なので、プロキシには版を名指しする照会（.info・.mod・.zip）をしない。読むのは @v/list だけ。
set -euo pipefail

sha="$1"
out="$2"
version_file=version
github="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$out"

git fetch --no-tags origin main
main="$(git rev-parse FETCH_HEAD)"
on_main=false
if git merge-base --is-ancestor "$sha" "$main"; then
  on_main=true
fi
echo "$on_main" > "${out}/on-main"
# 親の数。通常のマージ（親が2つ）は関門が拒否する
git rev-list --parents -n 1 "$sha" | awk '{print NF - 1}' > "${out}/parents"
if git cat-file -e "${sha}^:${version_file}" 2> /dev/null; then
  git cat-file blob "${sha}^:${version_file}" > "${out}/parent-version"
fi
if git cat-file -e "${sha}:${version_file}" 2> /dev/null; then
  git cat-file blob "${sha}:${version_file}" > "${out}/version"
fi
git diff --name-only "${sha}^" "$sha" > "${out}/changed-files"
git ls-remote --tags origin > "${out}/remote-tags"

# コミットの go.mod と、そこから読んだモジュールの道筋。読めなければ止まる（関門 6 を通らない形）
git cat-file blob "${sha}:go.mod" > "${out}/go-mod"
python3 "${github}/release-gate.py" module-path --file "${out}/go-mod" > "${out}/module"
# その道筋のプロキシの一覧。照会の失敗は止まる（「無い」と読まない）。
# コミットの版のタグがもうそのコミットを指すとき（打ち済みの再実行）は、関門が一覧を見ないので読まない
tag_args=()
if [[ -f "${out}/version" ]]; then
  tag_args=(--tag "v$(tr -d '\n' < "${out}/version")" --sha "$sha")
fi
python3 "${github}/go-proxy.py" list --module "$(cat "${out}/module")" --remote-tags "${out}/remote-tags" \
  --out "${out}/proxy-list" ${tag_args[@]+"${tag_args[@]}"}

# マージの直後は、コミットと PR の関連付けがまだ返らないことがある。一時的な失敗と空の応答だけを数回やり直す。
attempts=5
read_ok=false
for attempt in $(seq 1 "$attempts"); do
  if gh api "repos/${GITHUB_REPOSITORY}/commits/${sha}/pulls" > "${out}/pulls.json"; then
    read_ok=true
    if [[ "$(tr -d '[:space:]' < "${out}/pulls.json")" != "[]" ]]; then
      break
    fi
    echo "no pull request is associated with ${sha} yet (${attempt}/${attempts})"
  else
    read_ok=false
    echo "could not read the pull requests of ${sha} (${attempt}/${attempts})"
  fi
  if [[ "$attempt" -lt "$attempts" ]]; then
    sleep "${PULLS_RETRY_SECONDS:-10}"
  fi
done
if [[ "$read_ok" != true ]]; then
  echo "::error::could not read the pull requests of ${sha}; re-run the job"
  exit 1
fi
# 一覧の項目には head の SHA が無い。1つずつ読み直し、pull request の全体の差分（マージの基点から head まで）を git で求める。
# 関門は、その差分が version を替えることだけかを確かめる（rebase のマージでも）。head を取れなければ差分を書かない
numbers="$(python3 -c 'import json, sys; print(" ".join(str(p["number"]) for p in json.load(open(sys.argv[1]))))' \
  "${out}/pulls.json")"
details=()
for number in $numbers; do
  detail="${out}/pull-${number}"
  mkdir -p "$detail"
  gh api "repos/${GITHUB_REPOSITORY}/pulls/${number}" > "${detail}/pull.json"
  details+=("$detail")
  head="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["head"]["sha"])' "${detail}/pull.json")"
  if git fetch --no-tags origin "refs/pull/${number}/head" && [[ "$(git rev-parse FETCH_HEAD)" == "$head" ]]; then
    base="$(git merge-base "$head" "$main")"
    git diff --name-only "$base" "$head" > "${detail}/files"
    if git cat-file -e "${base}:${version_file}" 2> /dev/null; then
      git cat-file blob "${base}:${version_file}" > "${detail}/before"
    fi
    if git cat-file -e "${head}:${version_file}" 2> /dev/null; then
      git cat-file blob "${head}:${version_file}" > "${detail}/after"
    fi
  else
    echo "could not read the head ${head} of the pull request #${number}"
  fi
done
python3 - "${out}/pulls.json" ${details[@]+"${details[@]}"} <<'PY'
import json, os, sys

def text(path):
    if not os.path.exists(path):
        return None
    with open(path, 'rb') as file:
        data = file.read()
    try:
        return data.decode('utf-8')
    except UnicodeDecodeError:
        return None

pulls = []
for detail in sys.argv[2:]:
    with open(os.path.join(detail, 'pull.json')) as file:
        pull = json.load(file)
    pull.pop('whole_diff', None)   # 関門が読む差分は、ここで git から求めたものだけ
    files = os.path.join(detail, 'files')
    if os.path.exists(files):
        with open(files) as file:
            pull['whole_diff'] = {'files': [line for line in file.read().splitlines() if line],
                                  'before': text(os.path.join(detail, 'before')),
                                  'after': text(os.path.join(detail, 'after'))}
    pulls.append(pull)
with open(sys.argv[1], 'w') as file:
    json.dump(pulls, file)
PY
