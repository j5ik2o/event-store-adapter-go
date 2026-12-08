#!/usr/bin/env python3
"""リリースの関門。版上げの PR を開く前（check-next）と、タグ打ち・既存タグ回復（check・resolve-tag）に確かめる。

標準ライブラリだけを使う（タグのジョブは書き込みの token を持つので、pip install をしない）。
サブコマンド: latest-tag / read-version / set-version / module-path / check-next / resolve-tag / check。
通らないときは理由を ::error:: で書いて終了コード 1 を返す。
"""
import argparse
import json
import os
import re
import sys
from dataclasses import dataclass
from typing import Optional

NUMERIC = r'0|[1-9][0-9]*'
IDENTIFIER = r'0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*'
# [0-9] と [A-Za-z] だけ（\d は ASCII 以外の数字にも合う）。build metadata（+…）は受け付けない
VERSION = re.compile(
    rf'({NUMERIC})\.({NUMERIC})\.({NUMERIC})(?:-((?:{IDENTIFIER})(?:\.(?:{IDENTIFIER}))*))?')
VERSION_FILE = 'version'
GO_MOD = 'go.mod'
MODULE_ROOT = 'github.com/j5ik2o/event-store-adapter-go'
# go.mod の module の行（N4）：区切りは ASCII の空白ちょうど1つ、道筋は ASCII の英数字と -._~/ だけ、行末の空白なし
MODULE_LINE = re.compile(rb'module ([A-Za-z0-9._~/-]+)')
# プロキシの一覧の行（`@v/list`）。正式版かプレリリースだけ（+incompatible などほかの形は照会の失敗として止まる）
LIST_LINE = re.compile(rf'v(?:{VERSION.pattern})')


class GateError(Exception):
    pass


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


def parse(version, release_only=True):
    """semver の優先順位で比べられるキーを返す。版でない、または release_only でプレリリースなら None。"""
    match = VERSION.fullmatch(version or '')
    if not match or (release_only and match.group(4)):
        return None
    core = tuple(int(part) for part in match.groups()[:3])
    if match.group(4) is None:
        return core + (1, ())
    identifiers = tuple((0, int(part)) if part.isdigit() else (1, part) for part in match.group(4).split('.'))
    return core + (0, identifiers)


def major(version):
    return int(VERSION.fullmatch(version).group(1))


# ---------------------------------------------------------------- 版のファイル

def read_version_text(text):
    """版のファイルの中身から版を読む。中身はちょうど `X.Y.Z[-pre]\\n`（改行は1つ、前後の空白・BOM・\\r なし）。"""
    if not isinstance(text, str) or not text.endswith('\n') or '\n' in text[:-1]:
        raise GateError(f'{VERSION_FILE} must hold exactly one line X.Y.Z ending with a newline, but holds {text!r}')
    version = text[:-1]
    if parse(version, release_only=False) is None:
        raise GateError(f'{VERSION_FILE} holds {version!r}, which is not X.Y.Z[-prerelease]')
    return version


def version_text(version):
    """版のファイルに書く中身。正式版だけ。"""
    if parse(version) is None:
        raise GateError(f'{version!r} is not a release version (X.Y.Z)')
    return f'{version}\n'


# ---------------------------------------------------------------- go.mod

def module_path(data):
    """go.mod のバイト列から、モジュールの道筋を読む（設計 §2.2 の 6、再レビュー N4）。受け付けない形は GateError。

    Go（go mod edit -json）と同じく \\n だけで行を切る。空行と `//` で始まる行を飛ばした最初の行が、ちょうど
    `module <道筋>`（区切りは ASCII の空白1つ、行末の空白なし、道筋は ASCII の英数字と -._~/ だけ）であること。
    その行より前に \\r や ASCII でないバイトがあれば拒否し、ほかに module で始まる行があれば拒否する。
    塊（module (）、引用符つき、行末のコメント、タブ、CRLF、go の行が先、などは Go では通るが、ここでは拒否する
    （閉じる側に倒す）。CI の手順が、リポジトリの go.mod について go mod edit -json と同じ値を読むことを確かめる。"""
    if not isinstance(data, (bytes, bytearray)):
        raise GateError(f'{GO_MOD} must be read as bytes')
    lines = bytes(data).split(b'\n')
    index = 0
    while index < len(lines) and (lines[index] == b'' or lines[index].startswith(b'//')):
        index += 1
    head = b'\n'.join(lines[:index + 1])
    if b'\r' in head or any(byte > 0x7f for byte in head):
        raise GateError(f'{GO_MOD} has a carriage return or a non-ASCII byte before or in the module line')
    if index == len(lines):
        raise GateError(f'{GO_MOD} has no module line')
    match = MODULE_LINE.fullmatch(lines[index])
    if not match:
        raise GateError(f'the first line of {GO_MOD} must be exactly `module <path>`, but is {lines[index]!r}')
    path = match.group(1).decode('ascii')
    if '//' in path or path.startswith('/') or path.endswith('/'):
        raise GateError(f'the module path {path!r} in {GO_MOD} is not a plain path')
    if any(line.startswith(b'module') for line in lines[index + 1:]):
        raise GateError(f'{GO_MOD} has another line starting with module')
    return path


def expected_module(version):
    """版の major が求めるモジュールの道筋。0・1 は接尾辞なし、2 以上は /vN。"""
    number = major(version)
    return MODULE_ROOT if number < 2 else f'{MODULE_ROOT}/v{number}'


def check_module(version, path):
    """関門 6：major とモジュールの道筋の完全一致（前方一致はしない）。"""
    expected = expected_module(version)
    if path != expected:
        raise GateError(f'the version {version} needs the module path {expected}, but {GO_MOD} declares {path}')
    return path


# ---------------------------------------------------------------- タグとプロキシの一覧

def parse_release_tag(tag):
    """正式版のタグ名（vX.Y.Z）を検証し、版の文字列 X.Y.Z を返す。"""
    if not isinstance(tag, str) or not tag.startswith('v') or parse(tag[1:]) is None:
        raise GateError(f'{tag!r} is not a release tag (vX.Y.Z)')
    return tag[1:]


def resolve_tag(tag, tags):
    """既存の正式版タグ（vX.Y.Z）が remote_tags に存在することを確かめ、指すコミット SHA を返す。"""
    parse_release_tag(tag)
    sha = tags.get(tag)
    if sha is None:
        raise GateError(f'tag {tag} does not exist on origin')
    return sha


def stable_tags(names):
    return {name: parse(name[1:]) for name in names if name.startswith('v') and parse(name[1:])}


def latest_tag(names):
    candidates = [(key, name) for name, key in stable_tags(names).items()]
    return max(candidates)[1] if candidates else None


def remote_tags(ls_remote):
    """`git ls-remote --tags` の出力を {タグ名: コミット} にする（注釈つきタグは ^{} の先を使う）。"""
    tags = {}
    for line in ls_remote.splitlines():
        if not line.strip():
            continue
        sha, ref = line.split('\t', 1)
        name = ref.removeprefix('refs/tags/')
        if name.endswith('^{}'):
            tags[name[:-3]] = sha
        else:
            tags.setdefault(name, sha)
    return tags


def read_proxy_list(text):
    """go-proxy.py list が書いた一覧（1行に1つの版、各行は \\n で終わる）を読む。形の違う行は GateError。"""
    if text and not text.endswith('\n'):
        raise GateError('the proxy list must end with a newline')
    lines = text.split('\n')[:-1] if text else []
    for line in lines:
        if not LIST_LINE.fullmatch(line):
            raise GateError(f'the proxy list has the line {line!r}, which is not a version')
    return tuple(lines)


def gate_latest(tags, proxy_list, exclude):
    """関門 5 の最大の版：リモートの正式版のタグの最大と、プロキシの一覧の正式版の最大の大きい方（H1）。
    タグを消しても下がらない。exclude（打とうとするタグ）は除く。(キー, 名前) か None。"""
    names = [name for name in tags if name != exclude] + [name for name in proxy_list if name != exclude]
    newest = latest_tag(names)
    return (parse(newest[1:]), newest) if newest else None


# ---------------------------------------------------------------- PR

def merged_from(pull, candidate, branch):
    head = pull['head']
    return (
        bool(pull['merged_at']) and pull['merge_commit_sha'] == candidate.sha
        and pull['base']['ref'] == 'main' and head['ref'] == branch
        and head['repo'] is not None and head['repo']['full_name'] == candidate.repository
    )


def whole_pull_is_the_version(pull, after):
    """pull request の全体の差分（release-gate-inputs.sh が git で求めた、マージの基点から head まで）が、
    版のファイルを after に替えることだけか（rebase のマージで途中に別の変更を挟む PR を拒否する）。"""
    diff = pull.get('whole_diff')
    if not isinstance(diff, dict) or diff.get('files') != [VERSION_FILE]:
        return False
    before_text, after_text = diff.get('before'), diff.get('after')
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
        raise GateError(f'{after} is not a release version (X.Y.Z)')
    if not candidate.on_main:
        raise GateError(f'{candidate.sha} is not reachable from main')
    if candidate.parents != 1:
        raise GateError(f'{candidate.sha} has {candidate.parents} parents; only a squash merge is released')
    if list(candidate.changed_files) != [VERSION_FILE]:
        raise GateError(f'the commit must change only {VERSION_FILE}, but changes {list(candidate.changed_files)}')
    if candidate.current != version_text(after):
        raise GateError(f'{VERSION_FILE} must be exactly {version_text(after)!r}')
    if parse(after) <= parse(before, release_only=False):
        raise GateError(f'{after} must be greater than the previous version {before}')
    branch = f'release/v{after}'
    if not candidate.pulls:
        raise GateError(
            f'no pull request is associated with {candidate.sha} yet; '
            'if it is the merge of a version pull request, re-run the job')
    merged = [pull for pull in candidate.pulls if merged_from(pull, candidate, branch)]
    if len(merged) != 1:
        raise GateError(
            f'{candidate.sha} is not the squash merge of a pull request from {candidate.repository}:{branch} into main; '
            'restore the version with a pull request')
    if not whole_pull_is_the_version(merged[0], after):
        raise GateError(
            f'the pull request #{merged[0].get("number")} as a whole must change only {VERSION_FILE} to {after}; '
            'restore the version with a pull request')
    if candidate.go_mod is None:
        raise GateError(f'{candidate.sha} has no {GO_MOD}')
    return check_module(after, module_path(candidate.go_mod))


def check_candidate(candidate):
    """タグのモードの関門。None（何もしない）か (tag, state, module)。"""
    if candidate.parent is None:
        print(f'no release: the parent of {candidate.sha} has no {VERSION_FILE}', file=sys.stderr)
        return None
    if candidate.current is None:
        raise GateError(f'{candidate.sha} has no {VERSION_FILE}')
    after = read_version_text(candidate.current)
    if parse(after) is None:
        print(f'no release: {after} is not a release version (X.Y.Z)', file=sys.stderr)
        return None
    before = read_version_text(candidate.parent)
    if before == after:
        print(f'no release: version unchanged ({after})', file=sys.stderr)
        return None
    tag = f'v{after}'
    module = approved_release(candidate, before, after)
    remote = candidate.tags.get(tag)
    if remote == candidate.sha:
        # 打ち済み（前の実行がタグを push したあとで落ちた、または全体の再実行）。公開は済んでいるので、
        # 後から新しいタグが増えても、確認とリリースを続ける（関門 5・8 は見ない）
        print(f'tag {tag} already points at {candidate.sha}; continue with the confirmation', file=sys.stderr)
        return tag, 'exists', module
    if remote is not None:
        raise GateError(f'tag {tag} already exists on another commit {remote}')
    newest = gate_latest(candidate.tags, candidate.proxy_list, tag)
    if newest and parse(after) <= newest[0]:
        raise GateError(f'{after} must be greater than the latest version {newest[1]} '
                        '(the remote release tags and the proxy list)')
    if tag in candidate.proxy_list:
        raise GateError(f'the Go module proxy already lists {tag} for {module}; a version is never tagged twice')
    return tag, 'new', module


def check_confirm_tag(candidate, expected_tag):
    """既存タグの回復モード（confirm-tag）の関門。(tag, 'exists', module) を返すか GateError。"""
    expected_version = parse_release_tag(expected_tag)
    remote = candidate.tags.get(expected_tag)
    if remote != candidate.sha:
        raise GateError(f'tag {expected_tag} does not point to {candidate.sha} on origin (remote: {remote or "none"})')
    if candidate.current is None:
        raise GateError(f'{candidate.sha} has no {VERSION_FILE}')
    after = read_version_text(candidate.current)
    if after != expected_version:
        raise GateError(f'tag {expected_tag} points to {candidate.sha}, whose {VERSION_FILE} is {after} '
                        f'(expected {expected_version})')
    result = check_candidate(candidate)
    if result is None:
        raise GateError(f'{candidate.sha} is not a version bump to {expected_version}')
    return result


def check_next(version, version_file_text, go_mod, tags, proxy_list):
    """次の版 version を確かめる（版上げの PR を開く前。下げる PR と、道筋の合わない PR を作らない）。"""
    if parse(version) is None:
        raise GateError(f'{version!r} is not a release version (X.Y.Z)')
    current = read_version_text(version_file_text)
    if parse(version) <= parse(current, release_only=False):
        raise GateError(f'{version} must be greater than the version {current} in {VERSION_FILE} '
                        '(a version pull request may be merged but not tagged yet)')
    check_module(version, module_path(go_mod))
    tag = f'v{version}'
    if tag in tags:
        raise GateError(f'the tag {tag} already exists')
    newest = gate_latest(tags, proxy_list, None)
    if newest and parse(version) <= newest[0]:
        raise GateError(f'{version} must be greater than the latest version {newest[1]} '
                        '(the remote release tags and the proxy list)')
    if tag in proxy_list:
        raise GateError(f'the Go module proxy already lists {tag}')
    return version


# ---------------------------------------------------------------- 入出力

def decode(data, name):
    try:
        return data.decode('utf-8')
    except UnicodeDecodeError as error:
        raise GateError(f'{name} is not UTF-8: {error}') from error


def read_bytes(path):
    try:
        with open(path, 'rb') as file:
            return file.read()
    except OSError as error:
        raise GateError(f'could not read {path}: {error}') from error


def read_text(path):
    return decode(read_bytes(path), path)


def read_optional(path, binary=False):
    """release-gate-inputs.sh は、無いファイルを書かない。無ければ None。"""
    return (read_bytes(path) if binary else read_text(path)) if os.path.exists(path) else None


def check(args):
    candidate = Candidate(
        repository=args.repository, sha=args.sha,
        parent=read_optional(args.parent_version), current=read_optional(args.version_file),
        changed_files=tuple(line for line in read_text(args.changed_files).splitlines() if line),
        pulls=tuple(json.loads(read_text(args.pulls))), tags=remote_tags(read_text(args.remote_tags)),
        on_main=args.on_main == 'true', go_mod=read_optional(args.go_mod, binary=True),
        proxy_list=read_proxy_list(read_text(args.proxy_list)), parents=int(read_text(args.parents)),
    )
    if args.mode == 'confirm-tag':
        if not args.expected_tag:
            raise GateError('--expected-tag is required for --mode confirm-tag')
        return check_confirm_tag(candidate, args.expected_tag)
    return check_candidate(candidate)


# ---------------------------------------------------------------- コマンド

def command_latest_tag(args):
    tag = latest_tag([line.strip() for line in sys.stdin])
    if tag:
        print(tag)

def command_set_version(args):
    text = version_text(args.version)
    read_version_text(read_text(args.file))   # 今の中身が版のファイルの形であること
    with open(args.file, 'wb') as file:
        file.write(text.encode('ascii'))

def command_check(args):
    result = check(args)
    if result:
        tag, state, module = result
        print(f'tag={tag}\nstate={state}\nmodule={module}')

COMMANDS = {
    'latest-tag': command_latest_tag,
    'read-version': lambda args: print(read_version_text(read_text(args.file))),
    'set-version': command_set_version,
    'module-path': lambda args: print(module_path(read_bytes(args.file))),
    'check-next': lambda args: check_next(
        args.version, read_text(args.file), read_bytes(args.go_mod),
        remote_tags(read_text(args.remote_tags)), read_proxy_list(read_text(args.proxy_list)),
    ),
    'resolve-tag': lambda args: print(resolve_tag(args.tag, remote_tags(read_text(args.remote_tags)))),
    'check': command_check,
}


def main(argv):
    parser = argparse.ArgumentParser(prog='release-gate.py')
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('latest-tag')
    commands.add_parser('read-version').add_argument('--file', default=VERSION_FILE)
    setter = commands.add_parser('set-version')
    setter.add_argument('version')
    setter.add_argument('--file', default=VERSION_FILE)
    commands.add_parser('module-path').add_argument('--file', default=GO_MOD)
    following = commands.add_parser('check-next')
    following.add_argument('version')
    following.add_argument('--file', default=VERSION_FILE)
    following.add_argument('--go-mod', default=GO_MOD)
    for flag in ('--remote-tags', '--proxy-list'):
        following.add_argument(flag, required=True)
    resolver = commands.add_parser('resolve-tag')
    resolver.add_argument('tag')
    resolver.add_argument('--remote-tags', required=True)
    gate = commands.add_parser('check')
    gate.add_argument('--mode', choices=('tag', 'confirm-tag'), required=True)
    gate.add_argument('--expected-tag')
    for name in ('repository', 'sha', 'parents', 'parent-version', 'version-file', 'changed-files', 'pulls',
                 'remote-tags', 'go-mod', 'proxy-list'):
        gate.add_argument('--' + name, required=True)
    gate.add_argument('--on-main', choices=('true', 'false'), required=True)
    args = parser.parse_args(argv[1:])
    try:
        COMMANDS[args.command](args)
    except GateError as error:
        print(f'::error::{error}', file=sys.stderr)
        return 1
    return 0

if __name__ == '__main__':
    sys.exit(main(sys.argv))
