#!/usr/bin/env python3
"""リリースの関門。版上げの PR を開く前（check-next）と、タグ打ち・既存タグ回復（check・resolve-tag）に確かめる。

標準ライブラリだけを使う（タグのジョブは書き込みの token を持つので、pip install をしない）。
サブコマンド: latest-tag / read-version / set-version / module-path / check-next / resolve-tag / check。
通らないときは理由を ::error:: で書いて終了コード 1 を返す。
"""

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from release_gate_parse import (  # noqa: E402
    GO_MOD as GO_MOD,
)
from release_gate_parse import (
    IDENTIFIER as IDENTIFIER,
)
from release_gate_parse import (
    LIST_LINE as LIST_LINE,
)
from release_gate_parse import (
    MODULE_LINE as MODULE_LINE,
)
from release_gate_parse import (
    MODULE_ROOT as MODULE_ROOT,
)
from release_gate_parse import (
    NUMERIC as NUMERIC,
)
from release_gate_parse import (
    VERSION as VERSION,
)
from release_gate_parse import (
    VERSION_FILE as VERSION_FILE,
)
from release_gate_parse import (
    GateError as GateError,
)
from release_gate_parse import (
    check_module as check_module,
)
from release_gate_parse import (
    expected_module as expected_module,
)
from release_gate_parse import (
    gate_latest as gate_latest,
)
from release_gate_parse import (
    latest_tag as latest_tag,
)
from release_gate_parse import (
    major as major,
)
from release_gate_parse import (
    module_path as module_path,
)
from release_gate_parse import (
    parse as parse,
)
from release_gate_parse import (
    parse_release_tag as parse_release_tag,
)
from release_gate_parse import (
    read_proxy_list as read_proxy_list,
)
from release_gate_parse import (
    read_version_text as read_version_text,
)
from release_gate_parse import (
    remote_tags as remote_tags,
)
from release_gate_parse import (
    resolve_tag as resolve_tag,
)
from release_gate_parse import (
    stable_tags as stable_tags,
)
from release_gate_parse import (
    version_text as version_text,
)


@dataclass(frozen=True)
class Candidate:
    """関門にかけるコミットと、その周りの事実。

    parent と current は版のファイルの中身（無ければ None）。go_mod はコミットの go.mod のバイト列（無ければ None）。
    proxy_list はプロキシの一覧の版の行（go-proxy.py list が読んで確かめたもの。新しい major の最初の版で一覧が
    無いときは空）。tags は {タグ名: コミット}。"""

    repository: str
    sha: str
    parent: Optional[str]
    current: Optional[str]
    changed_files: tuple
    pulls: tuple
    tags: dict
    on_main: bool
    go_mod: Optional[bytes]
    proxy_list: tuple
    parents: int = 1


# ---------------------------------------------------------------- PR


def merged_from(pull, candidate, branch):
    head = pull["head"]
    return (
        bool(pull["merged_at"])
        and pull["merge_commit_sha"] == candidate.sha
        and pull["base"]["ref"] == "main"
        and head["ref"] == branch
        and head["repo"] is not None
        and head["repo"]["full_name"] == candidate.repository
    )


def whole_pull_is_the_version(pull, after):
    """pull request の全体の差分（release-gate-inputs.sh が git で求めた、マージの基点から head まで）が、
    版のファイルを after に替えることだけか（rebase のマージで途中に別の変更を挟む PR を拒否する）。"""
    diff = pull.get("whole_diff")
    if not isinstance(diff, dict) or diff.get("files") != [VERSION_FILE]:
        return False
    before_text, after_text = diff.get("before"), diff.get("after")
    if not isinstance(before_text, str) or after_text != version_text(after):
        return False
    try:
        return read_version_text(before_text) != after
    except GateError:
        return False


# ---------------------------------------------------------------- 関門


def approved_release(candidate, before, after):
    """関門 1〜4・6（exists でも見る条件）。モジュールの道筋を返す。"""
    if parse(after) is None:
        raise GateError(f"{after} is not a release version (X.Y.Z)")
    if not candidate.on_main:
        raise GateError(f"{candidate.sha} is not reachable from main")
    if candidate.parents != 1:
        raise GateError(
            f"{candidate.sha} has {candidate.parents} parents; only a squash merge is released"
        )
    if list(candidate.changed_files) != [VERSION_FILE]:
        raise GateError(
            f"the commit must change only {VERSION_FILE}, but changes {list(candidate.changed_files)}"
        )
    if candidate.current != version_text(after):
        raise GateError(f"{VERSION_FILE} must be exactly {version_text(after)!r}")
    if parse(after) <= parse(before, release_only=False):
        raise GateError(f"{after} must be greater than the previous version {before}")
    branch = f"release/v{after}"
    if not candidate.pulls:
        raise GateError(
            f"no pull request is associated with {candidate.sha} yet; "
            "if it is the merge of a version pull request, re-run the job"
        )
    merged = [pull for pull in candidate.pulls if merged_from(pull, candidate, branch)]
    if len(merged) != 1:
        raise GateError(
            f"{candidate.sha} is not the squash merge of a pull request from {candidate.repository}:{branch} into main; "
            "restore the version with a pull request"
        )
    if not whole_pull_is_the_version(merged[0], after):
        raise GateError(
            f"the pull request #{merged[0].get('number')} as a whole must change only {VERSION_FILE} to {after}; "
            "restore the version with a pull request"
        )
    if candidate.go_mod is None:
        raise GateError(f"{candidate.sha} has no {GO_MOD}")
    return check_module(after, module_path(candidate.go_mod))


def check_candidate(candidate):
    """タグのモードの関門。None（何もしない）か (tag, state, module)。"""
    if candidate.parent is None:
        print(
            f"no release: the parent of {candidate.sha} has no {VERSION_FILE}",
            file=sys.stderr,
        )
        return None
    if candidate.current is None:
        raise GateError(f"{candidate.sha} has no {VERSION_FILE}")
    after = read_version_text(candidate.current)
    if parse(after) is None:
        print(f"no release: {after} is not a release version (X.Y.Z)", file=sys.stderr)
        return None
    before = read_version_text(candidate.parent)
    if before == after:
        print(f"no release: version unchanged ({after})", file=sys.stderr)
        return None
    tag = f"v{after}"
    module = approved_release(candidate, before, after)
    remote = candidate.tags.get(tag)
    if remote == candidate.sha:
        # 打ち済み（前の実行がタグを push したあとで落ちた、または全体の再実行）。公開は済んでいるので、
        # 後から新しいタグが増えても、確認とリリースを続ける（関門 5・8 は見ない）
        print(
            f"tag {tag} already points at {candidate.sha}; continue with the confirmation",
            file=sys.stderr,
        )
        return tag, "exists", module
    if remote is not None:
        raise GateError(f"tag {tag} already exists on another commit {remote}")
    newest = gate_latest(candidate.tags, candidate.proxy_list, tag)
    if newest and parse(after) <= newest[0]:
        raise GateError(
            f"{after} must be greater than the latest version {newest[1]} "
            "(the remote release tags and the proxy list)"
        )
    if tag in candidate.proxy_list:
        raise GateError(
            f"the Go module proxy already lists {tag} for {module}; a version is never tagged twice"
        )
    return tag, "new", module


def check_confirm_tag(candidate, expected_tag):
    """既存タグの回復モード（confirm-tag）の関門。(tag, 'exists', module) を返すか GateError。"""
    expected_version = parse_release_tag(expected_tag)
    remote = candidate.tags.get(expected_tag)
    if remote != candidate.sha:
        raise GateError(
            f"tag {expected_tag} does not point to {candidate.sha} on origin (remote: {remote or 'none'})"
        )
    if candidate.current is None:
        raise GateError(f"{candidate.sha} has no {VERSION_FILE}")
    after = read_version_text(candidate.current)
    if after != expected_version:
        raise GateError(
            f"tag {expected_tag} points to {candidate.sha}, whose {VERSION_FILE} is {after} "
            f"(expected {expected_version})"
        )
    result = check_candidate(candidate)
    if result is None:
        raise GateError(f"{candidate.sha} is not a version bump to {expected_version}")
    return result


def check_next(version, version_file_text, go_mod, tags, proxy_list):
    """次の版 version を確かめる（版上げの PR を開く前。下げる PR と、道筋の合わない PR を作らない）。"""
    if parse(version) is None:
        raise GateError(f"{version!r} is not a release version (X.Y.Z)")
    current = read_version_text(version_file_text)
    if parse(version) <= parse(current, release_only=False):
        raise GateError(
            f"{version} must be greater than the version {current} in {VERSION_FILE} "
            "(a version pull request may be merged but not tagged yet)"
        )
    check_module(version, module_path(go_mod))
    tag = f"v{version}"
    if tag in tags:
        raise GateError(f"the tag {tag} already exists")
    newest = gate_latest(tags, proxy_list, None)
    if newest and parse(version) <= newest[0]:
        raise GateError(
            f"{version} must be greater than the latest version {newest[1]} "
            "(the remote release tags and the proxy list)"
        )
    if tag in proxy_list:
        raise GateError(f"the Go module proxy already lists {tag}")
    return version


# ---------------------------------------------------------------- 入出力


def decode(data, name):
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise GateError(f"{name} is not UTF-8: {error}") from error


def read_bytes(path):
    try:
        with open(path, "rb") as file:
            return file.read()
    except OSError as error:
        raise GateError(f"could not read {path}: {error}") from error


def read_text(path):
    return decode(read_bytes(path), path)


def read_optional(path, binary=False):
    """release-gate-inputs.sh は、無いファイルを書かない。無ければ None。"""
    return (
        (read_bytes(path) if binary else read_text(path))
        if os.path.exists(path)
        else None
    )


def check(args):
    candidate = Candidate(
        repository=args.repository,
        sha=args.sha,
        parent=read_optional(args.parent_version),
        current=read_optional(args.version_file),
        changed_files=tuple(
            line for line in read_text(args.changed_files).splitlines() if line
        ),
        pulls=tuple(json.loads(read_text(args.pulls))),
        tags=remote_tags(read_text(args.remote_tags)),
        on_main=args.on_main == "true",
        go_mod=read_optional(args.go_mod, binary=True),
        proxy_list=read_proxy_list(read_text(args.proxy_list)),
        parents=int(read_text(args.parents)),
    )
    if args.mode == "confirm-tag":
        if not args.expected_tag:
            raise GateError("--expected-tag is required for --mode confirm-tag")
        return check_confirm_tag(candidate, args.expected_tag)
    return check_candidate(candidate)


# ---------------------------------------------------------------- コマンド


def command_latest_tag(args):
    tag = latest_tag([line.strip() for line in sys.stdin])
    if tag:
        print(tag)


def command_set_version(args):
    text = version_text(args.version)
    read_version_text(read_text(args.file))  # 今の中身が版のファイルの形であること
    with open(args.file, "wb") as file:
        file.write(text.encode("ascii"))


def command_check(args):
    result = check(args)
    if result:
        tag, state, module = result
        print(f"tag={tag}\nstate={state}\nmodule={module}")


COMMANDS = {
    "latest-tag": command_latest_tag,
    "read-version": lambda args: print(read_version_text(read_text(args.file))),
    "set-version": command_set_version,
    "module-path": lambda args: print(module_path(read_bytes(args.file))),
    "check-next": lambda args: check_next(
        args.version,
        read_text(args.file),
        read_bytes(args.go_mod),
        remote_tags(read_text(args.remote_tags)),
        read_proxy_list(read_text(args.proxy_list)),
    ),
    "resolve-tag": lambda args: print(
        resolve_tag(args.tag, remote_tags(read_text(args.remote_tags)))
    ),
    "check": command_check,
}


def main(argv):
    parser = argparse.ArgumentParser(prog="release-gate.py")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("latest-tag")
    commands.add_parser("read-version").add_argument("--file", default=VERSION_FILE)
    setter = commands.add_parser("set-version")
    setter.add_argument("version")
    setter.add_argument("--file", default=VERSION_FILE)
    commands.add_parser("module-path").add_argument("--file", default=GO_MOD)
    following = commands.add_parser("check-next")
    following.add_argument("version")
    following.add_argument("--file", default=VERSION_FILE)
    following.add_argument("--go-mod", default=GO_MOD)
    for flag in ("--remote-tags", "--proxy-list"):
        following.add_argument(flag, required=True)
    resolver = commands.add_parser("resolve-tag")
    resolver.add_argument("tag")
    resolver.add_argument("--remote-tags", required=True)
    gate = commands.add_parser("check")
    gate.add_argument("--mode", choices=("tag", "confirm-tag"), required=True)
    gate.add_argument("--expected-tag")
    for name in (
        "repository",
        "sha",
        "parents",
        "parent-version",
        "version-file",
        "changed-files",
        "pulls",
        "remote-tags",
        "go-mod",
        "proxy-list",
    ):
        gate.add_argument("--" + name, required=True)
    gate.add_argument("--on-main", choices=("true", "false"), required=True)
    args = parser.parse_args(argv[1:])
    try:
        COMMANDS[args.command](args)
    except GateError as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
