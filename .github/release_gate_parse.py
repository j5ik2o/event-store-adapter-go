"""Parsing helpers for release-gate.py (version, go.mod, tags, proxy list)."""

import re

NUMERIC = r"0|[1-9][0-9]*"
IDENTIFIER = r"0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*"
VERSION = re.compile(
    rf"({NUMERIC})\.({NUMERIC})\.({NUMERIC})(?:-((?:{IDENTIFIER})(?:\.(?:{IDENTIFIER}))*))?"
)
VERSION_FILE = "version"
GO_MOD = "go.mod"
MODULE_ROOT = "github.com/j5ik2o/event-store-adapter-go"
MODULE_LINE = re.compile(rb"module ([A-Za-z0-9._~/-]+)")
LIST_LINE = re.compile(rf"v(?:{VERSION.pattern})")


class GateError(Exception):
    pass


def parse(version, release_only=True):
    """semver の優先順位で比べられるキーを返す。版でない、または release_only でプレリリースなら None。"""
    match = VERSION.fullmatch(version or "")
    if not match or (release_only and match.group(4)):
        return None
    core = tuple(int(part) for part in match.groups()[:3])
    if match.group(4) is None:
        return core + (1, ())
    identifiers = tuple(
        (0, int(part)) if part.isdigit() else (1, part)
        for part in match.group(4).split(".")
    )
    return core + (0, identifiers)


def major(version):
    return int(VERSION.fullmatch(version).group(1))


def read_version_text(text):
    """版のファイルの中身から版を読む。中身はちょうど `X.Y.Z[-pre]\\n`（改行は1つ、前後の空白・BOM・\\r なし）。"""
    if not isinstance(text, str) or not text.endswith("\n") or "\n" in text[:-1]:
        raise GateError(
            f"{VERSION_FILE} must hold exactly one line X.Y.Z ending with a newline, but holds {text!r}"
        )
    version = text[:-1]
    if parse(version, release_only=False) is None:
        raise GateError(
            f"{VERSION_FILE} holds {version!r}, which is not X.Y.Z[-prerelease]"
        )
    return version


def version_text(version):
    """版のファイルに書く中身。正式版だけ。"""
    if parse(version) is None:
        raise GateError(f"{version!r} is not a release version (X.Y.Z)")
    return f"{version}\n"


def module_path(data):
    """go.mod のバイト列から、モジュールの道筋を読む（設計 §2.2 の 6、再レビュー N4）。受け付けない形は GateError。

    Go（go mod edit -json）と同じく \\n だけで行を切る。空行と `//` で始まる行を飛ばした最初の行が、ちょうど
    `module <道筋>`（区切りは ASCII の空白1つ、行末の空白なし、道筋は ASCII の英数字と -._~/ だけ）であること。
    その行より前に \\r や ASCII でないバイトがあれば拒否し、ほかに module で始まる行があれば拒否する。
    塊（module (）、引用符つき、行末のコメント、タブ、CRLF、go の行が先、などは Go では通るが、ここでは拒否する
    （閉じる側に倒す）。CI の手順が、リポジトリの go.mod について go mod edit -json と同じ値を読むことを確かめる。"""
    if not isinstance(data, (bytes, bytearray)):
        raise GateError(f"{GO_MOD} must be read as bytes")
    lines = bytes(data).split(b"\n")
    index = 0
    while index < len(lines) and (
        lines[index] == b"" or lines[index].startswith(b"//")
    ):
        index += 1
    head = b"\n".join(lines[: index + 1])
    if b"\r" in head or any(byte > 0x7F for byte in head):
        raise GateError(
            f"{GO_MOD} has a carriage return or a non-ASCII byte before or in the module line"
        )
    if index == len(lines):
        raise GateError(f"{GO_MOD} has no module line")
    match = MODULE_LINE.fullmatch(lines[index])
    if not match:
        raise GateError(
            f"the first line of {GO_MOD} must be exactly `module <path>`, but is {lines[index]!r}"
        )
    path = match.group(1).decode("ascii")
    if "//" in path or path.startswith("/") or path.endswith("/"):
        raise GateError(f"the module path {path!r} in {GO_MOD} is not a plain path")
    if any(line.startswith(b"module") for line in lines[index + 1 :]):
        raise GateError(f"{GO_MOD} has another line starting with module")
    return path


def expected_module(version):
    """版の major が求めるモジュールの道筋。0・1 は接尾辞なし、2 以上は /vN。"""
    number = major(version)
    return MODULE_ROOT if number < 2 else f"{MODULE_ROOT}/v{number}"


def check_module(version, path):
    """関門 6：major とモジュールの道筋の完全一致（前方一致はしない）。"""
    expected = expected_module(version)
    if path != expected:
        raise GateError(
            f"the version {version} needs the module path {expected}, but {GO_MOD} declares {path}"
        )
    return path


def parse_release_tag(tag):
    """正式版のタグ名（vX.Y.Z）を検証し、版の文字列 X.Y.Z を返す。"""
    if not isinstance(tag, str) or not tag.startswith("v") or parse(tag[1:]) is None:
        raise GateError(f"{tag!r} is not a release tag (vX.Y.Z)")
    return tag[1:]


def resolve_tag(tag, tags):
    """既存の正式版タグ（vX.Y.Z）が remote_tags に存在することを確かめ、指すコミット SHA を返す。"""
    parse_release_tag(tag)
    sha = tags.get(tag)
    if sha is None:
        raise GateError(f"tag {tag} does not exist on origin")
    return sha


def stable_tags(names):
    return {
        name: parse(name[1:])
        for name in names
        if name.startswith("v") and parse(name[1:])
    }


def latest_tag(names):
    candidates = [(key, name) for name, key in stable_tags(names).items()]
    return max(candidates)[1] if candidates else None


def remote_tags(ls_remote):
    """`git ls-remote --tags` の出力を {タグ名: コミット} にする（注釈つきタグは ^{} の先を使う）。"""
    tags = {}
    for line in ls_remote.splitlines():
        if not line.strip():
            continue
        sha, ref = line.split("\t", 1)
        name = ref.removeprefix("refs/tags/")
        if name.endswith("^{}"):
            tags[name[:-3]] = sha
        else:
            tags.setdefault(name, sha)
    return tags


def read_proxy_list(text):
    """go-proxy.py list が書いた一覧（1行に1つの版、各行は \\n で終わる）を読む。形の違う行は GateError。"""
    if text and not text.endswith("\n"):
        raise GateError("the proxy list must end with a newline")
    lines = text.split("\n")[:-1] if text else []
    for line in lines:
        if not LIST_LINE.fullmatch(line):
            raise GateError(
                f"the proxy list has the line {line!r}, which is not a version"
            )
    return tuple(lines)


def gate_latest(tags, proxy_list, exclude):
    """関門 5 の最大の版：リモートの正式版のタグの最大と、プロキシの一覧の正式版の最大の大きい方（H1）。
    タグを消しても下がらない。exclude（打とうとするタグ）は除く。(キー, 名前) か None。"""
    names = [name for name in tags if name != exclude] + [
        name for name in proxy_list if name != exclude
    ]
    newest = latest_tag(names)
    return (parse(newest[1:]), newest) if newest else None
