#!/usr/bin/env python3
"""Go のモジュールのプロキシ（proxy.golang.org）の照会。関門の入力（list）と、タグの後の公開の確認（confirm）。

設計 R7 v2 §2.2・§2.3。通信の部品（Deadline・read_body・Watchdog・http）は j5ik2o/event-store-adapter-rs の
.github/crates-io.py（bde9f7f）を写し、本文が Content-Length より短い応答を照会の失敗にした
（event-store-adapter-rs#380 の形を最初から塞ぐ）。標準ライブラリだけを使う。秘密の値は使わない。

list --module M --remote-tags F --out F [--deadline SECONDS]
    `<M>/@v/list` を読み、版の行を --out に書く（各行は \\n で終わる）。タグを打つ前に、版を名指しする照会
    （.info・.mod・.zip）は決してしない（プロキシは「無い」を最大 30 分覚える）。
    200：本文が空か \\n で終わり、各行が vX.Y.Z[-pre] のときだけ受け付ける。
    404・410：その major の正式版のタグがリモートに1つも無い（新しい major の最初の版）ときだけ空と読む。
    ほか（5xx、通信の失敗、時間切れ、切れた本文）：止まる（終了コード 1）。照会の失敗を「無い」と読まない。
confirm --module M --version vX.Y.Z --sha <タグのコミット> [--interval 300] [--attempts 8] [--deadline 2520]
    k 回目（k = 0〜attempts-1）を、始めた時刻 t0 から interval×k 秒後に始める（応答が遅くても後ろへずれない。N5）。
    各回：`.info` を求め、200 なら Version と Origin.Hash（打ったコミット）を確かめる（Origin か Hash が無い、
    違う、なら待たずに失敗）。通ったら `@v/list` を読み、版の行があれば合格。.info の 404・410・5xx・通信の失敗と、
    一覧に行が無いことは「まだ」。回が尽きるか締め切りを過ぎたら時間切れで失敗（確認だけを再実行する）。
環境変数：GO_PROXY_URL（既定 https://proxy.golang.org。テストで差し替える）。
"""
import argparse
import http.client as http_client  # 関数 http と名前がぶつからないように
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass

USER_AGENT = 'event-store-adapter-go-release (+https://github.com/j5ik2o/event-store-adapter-go)'
BODY_CHUNK = 64 * 1024
NUMERIC = r'0|[1-9][0-9]*'
IDENTIFIER = r'0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*'
SEMVER = rf'({NUMERIC})\.({NUMERIC})\.({NUMERIC})(?:-((?:{IDENTIFIER})(?:\.(?:{IDENTIFIER}))*))?'
LIST_LINE = re.compile(rf'v{SEMVER}')
RELEASE_TAG = re.compile(rf'v({NUMERIC})\.({NUMERIC})\.({NUMERIC})')
MODULE = re.compile(r'[a-z0-9.~_-]+(?:/[A-Za-z0-9.~_-]+)+')
SHA = re.compile(r'[0-9a-f]{40}')


class Stop(Exception):
    """止まる（関門の入力が読めない、または確認が通らない）。理由を ::error:: で書いて終了コード 1。"""


# ---------------------------------------------------------------- 判定（純粋な関数。照会と分ける）

@dataclass(frozen=True)
class Response:
    """照会の結果。code が None なら照会の失敗（接続、時間切れ、本文の途中の切断、Content-Length に足りない本文）。"""
    code: object
    body: bytes = b''


def module_major(module):
    """モジュールの道筋の major。/vN（N ≥ 2）で終われば N、ほかは None（0 か 1）。"""
    match = re.search(r'/v([0-9]+)$', module)
    return int(match.group(1)) if match and int(match.group(1)) >= 2 else None


def has_release_tag_of(module, ls_remote):
    """その道筋の major の正式版のタグ（vN.Y.Z）がリモートにあるか。major 0・1 は v0.*・v1.* を数える。"""
    number = module_major(module)
    for line in ls_remote.splitlines():
        if '\t' not in line:
            continue
        name = line.split('\t', 1)[1].removeprefix('refs/tags/').removesuffix('^{}')
        match = RELEASE_TAG.fullmatch(name)
        if match and ((int(match.group(1)) == number) if number is not None else int(match.group(1)) < 2):
            return True
    return False


def parse_list_body(body):
    """`@v/list` の 200 の本文を版の行にする。空か \\n で終わり、各行が vX.Y.Z[-pre]。ほかは None（照会の失敗）。"""
    try:
        text = body.decode('ascii')
    except UnicodeDecodeError:
        return None
    if text == '':
        return ()
    if not text.endswith('\n'):
        return None
    lines = text.split('\n')[:-1]
    if not all(LIST_LINE.fullmatch(line) for line in lines):
        return None
    return tuple(lines)


def read_list(response, new_major):
    """関門の入力の一覧。new_major は「その major の正式版のタグがまだ無い」。読めなければ Stop。"""
    if response.code == 200:
        lines = parse_list_body(response.body)
        if lines is None:
            raise Stop('the proxy list is not a list of versions ending with a newline; re-run the job')
        return lines
    if response.code in (404, 410) and new_major:
        return ()
    if response.code in (404, 410):
        raise Stop(f'the proxy has no list (status {response.code}), but a release tag of this major exists; '
                   're-run the job')
    raise Stop(f'could not read the proxy list (status {response.code}); re-run the job')


def check_info(response, version, sha):
    """`.info` の応答の判定。True（版がある、Hash が合う）、False（まだ）。打ち直しの疑いなら Stop（待たない）。"""
    if response.code != 200:
        return False
    try:
        info = json.loads(response.body.decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        return False
    if not isinstance(info, dict) or info.get('Version') != version:
        raise Stop(f'the proxy returned {info.get("Version") if isinstance(info, dict) else info!r} for {version}')
    origin = info.get('Origin')
    if not isinstance(origin, dict) or not isinstance(origin.get('Hash'), str):
        raise Stop(f'the proxy serves {version} without Origin.Hash; the version may have been taken before '
                   'this tag; a person checks it (do not create the GitHub release)')
    if origin['Hash'] != sha:
        raise Stop(f'the proxy serves {version} from {origin["Hash"]}, but the tag points at {sha}; '
                   'a person checks it (do not create the GitHub release)')
    return True


# ---------------------------------------------------------------- 照会（rs の crates-io.py の写し）

class Deadline:
    """コマンド全体の締め切り（単調時計）。照会の時間も待ちに数える。"""

    def __init__(self, seconds, clock=time.monotonic):
        self.clock = clock
        self.start = clock()
        self.end = self.start + seconds

    def remaining(self):
        return max(0.0, self.end - self.clock())

    def child(self, seconds):
        """seconds 秒の締め切り。親の締め切りより後には終わらない（#503 の CodeRabbit の指摘）。"""
        deadline = Deadline(seconds, self.clock)
        deadline.end = min(deadline.end, self.end)
        return deadline


def response_socket(response):
    """応答の socket。CPython の http.client では、HTTPResponse.fp は socket.makefile('rb') の BufferedReader で、
    その raw（SocketIO）が socket を持つ。HTTPError は fp に HTTPResponse を持つ。取れなければ None。"""
    fp = getattr(response, 'fp', None)
    raw = getattr(fp, 'raw', None)
    sock = getattr(raw, '_sock', None)
    return sock if isinstance(sock, socket.socket) else None


def read_body(response, deadline, timeout):
    """本文を読み、締め切りで打ち切る（過ぎたら TimeoutError）。受信の前ごとに socket の timeout を締め切りの残りに
    し、read1（受信は1回）で読み、締め切りに socket を閉じる（Watchdog）。"""
    sock = response_socket(response)
    read = getattr(response, 'read1', None) or response.read
    watchdog = Watchdog(sock, deadline.remaining()) if sock is not None else None
    try:
        chunks = []
        while True:
            left = deadline.remaining()
            if left <= 0:
                raise TimeoutError('the deadline passed while reading the body')
            if sock is not None and sock.fileno() >= 0:   # 本文を読み終えると http.client が socket を閉じる
                sock.settimeout(min(timeout, left))
            chunk = read(BODY_CHUNK)
            if not chunk:
                break
            chunks.append(chunk)
        if deadline.remaining() <= 0:
            raise TimeoutError('the deadline passed while reading the body')
        return b''.join(chunks)
    finally:
        if watchdog is not None:
            watchdog.cancel()
            watchdog.raise_failure()


class Watchdog:
    """締め切りに socket を閉じ、受信を止める timer。閉じられなかったときは、その照会を時間切れとして失敗にする。"""

    def __init__(self, sock, seconds):
        self.sock = sock
        self.failure = None
        self.timer = threading.Timer(max(seconds, 0), self.fire)
        self.timer.daemon = True
        self.timer.start()

    def fire(self):
        if self.sock.fileno() < 0:
            return
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError as error:
            self.failure = error

    def cancel(self):
        self.timer.cancel()

    def raise_failure(self):
        if self.failure is not None:
            raise TimeoutError(f'could not shut the socket down at the deadline: {self.failure}') from self.failure


def complete(response, body):
    """本文が Content-Length に足りるか（足りなければ照会の失敗。rs#380）。見出しが無ければ（chunked）そのまま。"""
    length = response.headers.get('Content-Length') if getattr(response, 'headers', None) is not None else None
    if length is None:
        return True
    try:
        return int(length) == len(body)
    except ValueError:
        return False


def http(url, deadline, timeout=60):
    """GET して Response を返す。接続の失敗、時間切れ、本文の途中の切断、Content-Length に足りない本文は code=None。
    1回の照会は timeout 秒まで、締め切りの残りで打ち切る。残りが無ければ照会しない。
    接続と見出しの受信は、urlopen の timeout が1回の受信ごとにしかかからないので、照会を別の thread で動かし、
    1回の照会の上限を過ぎたら待たずに失敗にする（見出しが少しずつ届く場合。#503 の CodeRabbit の指摘）。
    締め切りを過ぎてから終わった照会の結果は使わない。"""
    left = deadline.remaining()
    if left <= 0:
        return Response(None)
    limit = min(timeout, left)
    single = deadline.child(limit)
    results = []
    worker = threading.Thread(target=lambda: results.append(request_once(url, single, timeout)), daemon=True)
    worker.start()
    worker.join(limit)
    if worker.is_alive() or not results or deadline.remaining() <= 0:
        return Response(None)
    return results[0]


def request_once(url, single, timeout):
    left = single.remaining()
    if left <= 0:
        return Response(None)
    request = urllib.request.Request(url, headers={'User-Agent': USER_AGENT, 'Cache-Control': 'no-cache'})
    try:
        try:
            with urllib.request.urlopen(request, timeout=min(timeout, left)) as response:
                body = read_body(response, single, timeout)
                return Response(response.status, body) if complete(response, body) else Response(None)
        except urllib.error.HTTPError as error:
            with error:
                body = read_body(getattr(error, 'fp', None) or error, single, timeout)
                return Response(error.code, body) if complete(error, body) else Response(None)
    except (urllib.error.URLError, http_client.HTTPException, TimeoutError, OSError, ValueError):
        return Response(None)


def escape(module):
    """プロキシの道筋の書き方（大文字は ! と小文字）。"""
    return ''.join('!' + char.lower() if 'A' <= char <= 'Z' else char for char in module)


def proxy_url(module, suffix):
    base = os.environ.get('GO_PROXY_URL', 'https://proxy.golang.org').rstrip('/')
    return f'{base}/{escape(module)}/@v/{suffix}'


def check_module_arg(module):
    if not MODULE.fullmatch(module) or '//' in module:
        raise Stop(f'--module {module!r} is not a module path')


# ---------------------------------------------------------------- コマンド

def tagged_at(ls_remote, tag, sha):
    """タグ tag がリモートで sha を指しているか（注釈つきタグは ^{} の先）。"""
    peeled = plain = None
    for line in ls_remote.splitlines():
        if '\t' not in line:
            continue
        commit, ref = line.split('\t', 1)
        if ref == f'refs/tags/{tag}^{{}}':
            peeled = commit
        elif ref == f'refs/tags/{tag}':
            plain = commit
    return (peeled or plain) == sha


def list_versions(args, deadline):
    check_module_arg(args.module)
    with open(args.remote_tags, encoding='utf-8') as file:
        ls_remote = file.read()
    if args.tag and args.sha and tagged_at(ls_remote, args.tag, args.sha):
        # 打ち済みのタグの再実行（push のあとで落ちたジョブ、全体の再実行）。関門は exists を返し、一覧を見ない。
        # 新しい major の最初の版では、その major のタグがもうあるので、一覧が 404 の間は読めない（#503 の CodeRabbit の指摘）
        with open(args.out, 'w', encoding='ascii', newline='\n') as file:
            file.write('')
        print(f'{args.tag} already points at {args.sha}; the gate does not read the proxy list')
        return 0
    new_major = not has_release_tag_of(args.module, ls_remote)
    lines = read_list(http(proxy_url(args.module, 'list'), deadline, args.timeout), new_major)
    with open(args.out, 'w', encoding='ascii', newline='\n') as file:
        file.write(''.join(line + '\n' for line in lines))
    print(f'the proxy lists {len(lines)} versions of {args.module}')
    return 0


def confirm(args, deadline, sleep=time.sleep):
    check_module_arg(args.module)
    if not LIST_LINE.fullmatch(args.version) or not RELEASE_TAG.fullmatch(args.version):
        raise Stop(f'--version {args.version!r} is not a release version vX.Y.Z')
    if not SHA.fullmatch(args.sha):
        raise Stop(f'--sha {args.sha!r} is not a commit')
    if not args.interval > 0 or args.attempts < 1:
        raise Stop('--interval must be greater than 0 and --attempts at least 1')
    for attempt in range(args.attempts):
        # k 回目は t0 + interval×k に始める（前の回の遅さで後ろへずらさない。再レビュー N5）
        wait = deadline.start + args.interval * attempt - deadline.clock()
        if wait > 0:
            if wait >= deadline.remaining():
                break
            sleep(wait)
        if deadline.remaining() <= 0:
            break
        number = attempt + 1
        if not check_info(http(proxy_url(args.module, f'{args.version}.info'), deadline, args.timeout),
                          args.version, args.sha):
            print(f'the proxy does not serve {args.module}@{args.version} yet (attempt {number})')
            continue
        listed = http(proxy_url(args.module, 'list'), deadline, args.timeout)
        lines = parse_list_body(listed.body) if listed.code == 200 else None
        if lines is not None and args.version in lines:
            print(f'the proxy serves {args.module}@{args.version} from {args.sha} and lists it (attempt {number})')
            return 0
        print(f'the proxy serves {args.module}@{args.version} but does not list it yet '
              f'(status {listed.code}; attempt {number})')
    raise Stop(f'the proxy did not serve and list {args.module}@{args.version} within {args.attempts} attempts; '
               're-run only the failed jobs (the tag is pushed; do not push it again)')


def main(argv, sleep=time.sleep, clock=time.monotonic):
    parser = argparse.ArgumentParser(prog='go-proxy.py')
    commands = parser.add_subparsers(dest='command', required=True)
    listing = commands.add_parser('list')
    listing.add_argument('--module', required=True)
    listing.add_argument('--remote-tags', required=True)
    listing.add_argument('--out', required=True)
    listing.add_argument('--tag', help='the tag of the commit being checked (vX.Y.Z); with --sha, skip the list '
                                       'when the tag already points at the commit')
    listing.add_argument('--sha')
    listing.add_argument('--deadline', type=float, default=120)
    listing.add_argument('--timeout', type=float, default=60)
    con = commands.add_parser('confirm')
    con.add_argument('--module', required=True)
    con.add_argument('--version', required=True)
    con.add_argument('--sha', required=True)
    con.add_argument('--interval', type=float, default=300)
    con.add_argument('--attempts', type=int, default=8)
    con.add_argument('--deadline', type=float, default=2520)
    con.add_argument('--timeout', type=float, default=60)
    args = parser.parse_args(argv[1:])
    try:
        if args.command == 'list':
            return list_versions(args, Deadline(args.deadline, clock))
        return confirm(args, Deadline(args.deadline, clock), sleep)
    except Stop as error:
        print(f'::error::{error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))
