"""Go module proxy HTTP transport with monotonic deadline enforcement."""

import http.client as http_client
import socket
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass

USER_AGENT = (
    "event-store-adapter-go-release (+https://github.com/j5ik2o/event-store-adapter-go)"
)
BODY_CHUNK = 64 * 1024


@dataclass(frozen=True)
class Response:
    """照会の結果。code が None なら照会の失敗（接続、時間切れ、本文の途中の切断、Content-Length に足りない本文）。"""

    code: object
    body: bytes = b""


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
    fp = getattr(response, "fp", None)
    raw = getattr(fp, "raw", None)
    sock = getattr(raw, "_sock", None)
    return sock if isinstance(sock, socket.socket) else None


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
            raise TimeoutError(
                f"could not shut the socket down at the deadline: {self.failure}"
            ) from self.failure


def read_body(response, deadline, timeout):
    """本文を読み、締め切りで打ち切る（過ぎたら TimeoutError）。受信の前ごとに socket の timeout を締め切りの残りに
    し、read1（受信は1回）で読み、締め切りに socket を閉じる（Watchdog）。"""
    sock = response_socket(response)
    read = getattr(response, "read1", None) or response.read
    watchdog = Watchdog(sock, deadline.remaining()) if sock is not None else None
    try:
        chunks = []
        while True:
            left = deadline.remaining()
            if left <= 0:
                raise TimeoutError("the deadline passed while reading the body")
            if sock is not None and sock.fileno() >= 0:
                sock.settimeout(min(timeout, left))
            chunk = read(BODY_CHUNK)
            if not chunk:
                break
            chunks.append(chunk)
        if deadline.remaining() <= 0:
            raise TimeoutError("the deadline passed while reading the body")
        return b"".join(chunks)
    finally:
        if watchdog is not None:
            watchdog.cancel()
            watchdog.raise_failure()


def complete(response, body):
    """本文が Content-Length に足りるか（足りなければ照会の失敗。rs#380）。見出しが無ければ（chunked）そのまま。"""
    length = (
        response.headers.get("Content-Length")
        if getattr(response, "headers", None) is not None
        else None
    )
    if length is None:
        return True
    try:
        return int(length) == len(body)
    except ValueError:
        return False


def request_once(url, single, timeout):
    left = single.remaining()
    if left <= 0:
        return Response(None)
    request = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT, "Cache-Control": "no-cache"}
    )
    try:
        try:
            with urllib.request.urlopen(
                request, timeout=min(timeout, left)
            ) as response:
                body = read_body(response, single, timeout)
                return (
                    Response(response.status, body)
                    if complete(response, body)
                    else Response(None)
                )
        except urllib.error.HTTPError as error:
            with error:
                body = read_body(getattr(error, "fp", None) or error, single, timeout)
                return (
                    Response(error.code, body)
                    if complete(error, body)
                    else Response(None)
                )
    except (
        urllib.error.URLError,
        http_client.HTTPException,
        TimeoutError,
        OSError,
        ValueError,
    ):
        return Response(None)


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
    worker = threading.Thread(
        target=lambda: results.append(request_once(url, single, timeout)), daemon=True
    )
    worker.start()
    worker.join(limit)
    if worker.is_alive() or not results or deadline.remaining() <= 0:
        return Response(None)
    return results[0]
