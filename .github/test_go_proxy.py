"""go-proxy.py の試験（設計 R7 v2 §2.2・§2.3、P7・P8、再レビュー N5）。手元の HTTP のスタブ（127.0.0.1）を叩く。"""
import importlib.util
import io
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

GITHUB = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location('go_proxy', GITHUB / 'go-proxy.py')
proxy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(proxy)

V5 = 'github.com/j5ik2o/event-store-adapter-go/v5'
V6 = 'github.com/j5ik2o/event-store-adapter-go/v6'
SHA = 'a' * 40
TAGS = f'{"b" * 40}\trefs/tags/v1.0.197\n{"c" * 40}\trefs/tags/v5.1.0\n{"d" * 40}\trefs/tags/v5.1.0^{{}}\n'


def info(version='v5.2.0', sha=SHA, origin=True):
    body = {'Version': version, 'Time': '2026-11-29T00:00:00Z'}
    if origin is True:
        body['Origin'] = {'VCS': 'git', 'URL': 'https://github.com/j5ik2o/event-store-adapter-go', 'Hash': sha,
                          'Ref': f'refs/tags/{version}'}
    elif origin is not None:
        body['Origin'] = origin
    return json.dumps(body).encode()


class ProxyStub:
    """プロキシのスタブ。routes：{道筋: [(状態, 本文, 見出しの Content-Length か None), ...]}（照会ごとに先頭から使い、
    最後の1つは使い続ける）。'drip' は本文を少しずつ送る。"""

    def __init__(self):
        self.routes = {}
        self.requests = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def do_GET(self):
                stub.requests.append(self.path)
                replies = stub.routes.get(self.path, [(404, b'not found', None)])
                reply = replies.pop(0) if len(replies) > 1 else replies[0]
                code, body, length = reply
                if body == 'slow-headers':
                    try:
                        self.wfile.write(b'HTTP/1.1 200 OK\r\n')
                        for _ in range(100):
                            self.wfile.write(b'X-Slow: 1\r\n')
                            self.wfile.flush()
                            time.sleep(0.1)
                    except OSError:
                        pass
                    return
                self.send_response(code)
                if body == 'drip':
                    self.send_header('Content-Length', '100')
                    self.end_headers()
                    try:
                        for _ in range(100):
                            self.wfile.write(b'v')
                            self.wfile.flush()
                            time.sleep(0.1)
                    except OSError:
                        pass
                    return
                self.send_header('Content-Length', str(len(body) if length is None else length))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(body)
                self.close_connection = True

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server.server_address[1]}'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def set(self, path, *replies):
        self.routes[path] = list(replies)


class StubTest(unittest.TestCase):
    def setUp(self):
        self.stub = ProxyStub()
        self.addCleanup(self.stub.close)
        self.environ = dict(os.environ)
        os.environ['GO_PROXY_URL'] = self.stub.url
        os.environ['no_proxy'] = os.environ['NO_PROXY'] = '127.0.0.1,localhost'
        self.addCleanup(lambda: (os.environ.clear(), os.environ.update(self.environ)))
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.tags = Path(self.directory.name) / 'remote-tags'
        self.tags.write_text(TAGS)
        self.out = Path(self.directory.name) / 'proxy-list'

    def list_main(self, module=V5, deadline='10', extra=()):
        with redirect_stdout(io.StringIO()):
            return proxy.main(['go-proxy.py', 'list', '--module', module, '--remote-tags', str(self.tags),
                               '--out', str(self.out), '--deadline', deadline, '--timeout', '5', *extra])


class ListTest(StubTest):
    """P7：一覧の読み取り。照会の失敗を「無い」と読まない。"""

    def test_a_list(self):
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.1.0\nv5.0.2\nv5.0.0\nv5.0.1\n', None))
        self.assertEqual(self.list_main(), 0)
        self.assertEqual(self.out.read_text(), 'v5.1.0\nv5.0.2\nv5.0.0\nv5.0.1\n')
        self.assertEqual(self.stub.requests, [f'/{V5}/@v/list'])

    def test_only_the_list_is_requested(self):
        """タグの前に、版を名指しする照会（.info・.mod・.zip）をしない（プロキシは「無い」を覚える）。"""
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.1.0\n', None))
        self.list_main()
        self.assertTrue(all(path.endswith('/@v/list') for path in self.stub.requests))

    def test_an_empty_list(self):
        self.stub.set(f'/{V5}/@v/list', (200, b'', None))
        self.assertEqual(self.list_main(), 0)
        self.assertEqual(self.out.read_text(), '')

    def test_broken_bodies_stop(self):
        for label, body, length in (('short body', b'v5.1.0\n', 28), ('no newline', b'v5.1.0', None),
                                    ('blank line', b'v5.1.0\n\n', None), ('crlf', b'v5.1.0\r\n', None),
                                    ('not a version', b'v5.1.0\nlatest\n', None),
                                    ('incompatible', b'v5.1.0+incompatible\n', None), ('leading zero', b'v5.01.0\n', None),
                                    ('non-ascii', 'v５.1.0\n'.encode(), None)):
            with self.subTest(label):
                self.stub.set(f'/{V5}/@v/list', (200, body, length))
                self.assertEqual(self.list_main(), 1)

    def test_status_codes(self):
        for code in (404, 410):
            with self.subTest(code=code):
                self.stub.set(f'/{V5}/@v/list', (code, b'not found', None))
                self.assertEqual(self.list_main(), 1, 'a release tag of v5 exists, so a missing list is a failure')
                self.stub.set(f'/{V6}/@v/list', (code, b'not found', None))
                self.assertEqual(self.list_main(V6), 0, 'the first version of a new major has no list yet')
                self.assertEqual(self.out.read_text(), '')
        for code in (500, 502, 503, 429, 403):
            with self.subTest(code=code):
                self.stub.set(f'/{V5}/@v/list', (code, b'x', None))
                self.assertEqual(self.list_main(), 1)

    def test_major_zero_and_one_count_v1_tags(self):
        root = 'github.com/j5ik2o/event-store-adapter-go'
        self.stub.set(f'/{root}/@v/list', (404, b'not found', None))
        self.assertEqual(self.list_main(root), 1)

    def test_connection_failures_stop(self):
        os.environ['GO_PROXY_URL'] = 'http://127.0.0.1:9'
        self.assertEqual(self.list_main(), 1)

    def test_a_slow_body_stops_at_the_deadline(self):
        self.stub.set(f'/{V5}/@v/list', (200, 'drip', None))
        started = time.monotonic()
        self.assertEqual(self.list_main(deadline='1'), 1)
        self.assertLess(time.monotonic() - started, 5)

    def test_a_tagged_commit_skips_the_list(self):
        """打ち済みの再実行：新しい major の最初の版を打ったあとは、その major のタグがあるので一覧の 404 は失敗になる。
        関門は exists を返して一覧を見ないので、読まない（#503 の CodeRabbit の指摘）。"""
        self.tags.write_text(TAGS + f'{"9" * 40}\trefs/tags/v6.0.0\n{SHA}\trefs/tags/v6.0.0^{{}}\n')
        self.stub.set(f'/{V6}/@v/list', (404, b'not found', None))
        self.assertEqual(self.list_main(V6, extra=('--tag', 'v6.0.0', '--sha', SHA)), 0)
        self.assertEqual(self.out.read_text(), '')
        self.assertEqual(self.stub.requests, [])
        # 別のコミットを指すタグ、ほかの版の --tag では、いつもどおり一覧を読む（ここでは 404 で止まる）
        for tag, sha in (('v6.0.0', 'e' * 40), ('v6.0.1', SHA)):
            with self.subTest(tag=tag, sha=sha):
                self.assertEqual(self.list_main(V6, extra=('--tag', tag, '--sha', sha)), 1)
        self.assertEqual(self.stub.requests, [f'/{V6}/@v/list'] * 2)

    def test_bad_module_arguments(self):
        for module in ('', 'x', f'{V5}//x', f'{V5} ', 'GITHUB.COM/x/y'):
            with self.subTest(module=module):
                self.assertEqual(self.list_main(module), 1)


class ConfirmStubTest(StubTest):
    """P8：確認の判定を、スタブの応答で確かめる（待ちは偽の時計）。"""

    def confirm(self, attempts=8, version='v5.2.0', sha=SHA, module=V5):
        clock = FakeClock()
        with redirect_stdout(io.StringIO()):
            code = proxy.main(['go-proxy.py', 'confirm', '--module', module, '--version', version, '--sha', sha,
                               '--attempts', str(attempts), '--interval', '300', '--deadline', '2520'],
                              sleep=clock.sleep, clock=clock)
        return code, clock

    def test_served_and_listed(self):
        self.stub.set(f'/{V5}/@v/v5.2.0.info', (200, info(), None))
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.1.0\nv5.2.0\n', None))
        self.assertEqual(self.confirm()[0], 0)
        self.assertEqual(self.stub.requests, [f'/{V5}/@v/v5.2.0.info', f'/{V5}/@v/list'])

    def test_visible_at_the_third_attempt(self):
        self.stub.set(f'/{V5}/@v/v5.2.0.info', (404, b'not found', None), (404, b'not found', None), (200, info(), None))
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.1.0\nv5.2.0\n', None))
        code, clock = self.confirm()
        self.assertEqual(code, 0)
        self.assertEqual(clock.now, 600)
        self.assertEqual(self.stub.requests.count(f'/{V5}/@v/v5.2.0.info'), 3)

    def test_listed_later(self):
        self.stub.set(f'/{V5}/@v/v5.2.0.info', (200, info(), None))
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.1.0\n', None), (502, b'x', None), (200, b'v5.1.0\nv5.2.0\n', None))
        self.assertEqual(self.confirm()[0], 0)
        self.assertEqual(self.stub.requests.count(f'/{V5}/@v/v5.2.0.info'), 3, '.info is requested at every attempt')

    def test_never_listed_times_out(self):
        self.stub.set(f'/{V5}/@v/v5.2.0.info', (200, info(), None))
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.1.0\nv5.2.0-rc.1\nv5.2.01\n', None))
        self.assertEqual(self.confirm()[0], 1)

    def test_wrong_origin_stops_at_once(self):
        for label, body in (('other commit', info(sha='e' * 40)), ('no origin', info(origin=None)),
                            ('no hash', info(origin={'VCS': 'git'})), ('hash not a string', info(origin={'Hash': 1})),
                            ('other version', info(version='v5.2.1'))):
            with self.subTest(label):
                self.stub.requests.clear()
                self.stub.set(f'/{V5}/@v/v5.2.0.info', (200, body, None))
                self.stub.set(f'/{V5}/@v/list', (200, b'v5.2.0\n', None))
                self.assertEqual(self.confirm()[0], 1)
                self.assertEqual(self.stub.requests, [f'/{V5}/@v/v5.2.0.info'])

    def test_a_transient_failure_is_retried(self):
        self.stub.set(f'/{V5}/@v/v5.2.0.info', (502, b'x', None), (200, info(), None))
        self.stub.set(f'/{V5}/@v/list', (200, b'v5.2.0\n', None))
        code, clock = self.confirm()
        self.assertEqual(code, 0)
        self.assertEqual(self.stub.requests, [f'/{V5}/@v/v5.2.0.info'] * 2 + [f'/{V5}/@v/list'])
        self.assertEqual(clock.now, 300)

    def test_failures_wait(self):
        for label, reply in (('server error', (502, b'x', None)), ('gone', (410, b'gone', None)),
                             ('short body', (200, info(), 1000)), ('not json', (200, b'<html>', None))):
            with self.subTest(label):
                self.stub.set(f'/{V5}/@v/v5.2.0.info', reply)
                self.assertEqual(self.confirm(attempts=2)[0], 1)

    def test_the_module_of_the_tag_is_requested(self):
        self.stub.set(f'/{V6}/@v/v6.0.0.info', (200, info(version='v6.0.0'), None))
        self.stub.set(f'/{V6}/@v/list', (200, b'v6.0.0\n', None))
        self.assertEqual(self.confirm(version='v6.0.0', module=V6)[0], 0)
        self.assertTrue(all(path.startswith(f'/{V6}/') for path in self.stub.requests))

    def test_bad_arguments(self):
        for version, sha in (('5.2.0', SHA), ('v5.2.0-rc.1', SHA), ('v5.2.0', 'abc'), ('v5.2.0', SHA.upper())):
            with self.subTest(version=version, sha=sha):
                self.assertEqual(self.confirm(version=version, sha=sha)[0], 1)
        self.assertEqual(self.stub.requests, [])


class FakeClock:
    """単調時計と sleep の偽物。照会にかかる時間は cost で足す。"""

    def __init__(self, cost=0.0):
        self.now = 0.0
        self.cost = cost
        self.starts = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class ScheduleTest(unittest.TestCase):
    """N5：k 回目を t0 + 300k 秒に始める。各回の照会が遅くても、8回が締め切り（2520 秒）の中に入る。"""

    def run_confirm(self, clock, visible_at=None, info_cost=0.0, list_cost=0.0, attempts=8):
        def fake_http(url, deadline, timeout=60):
            if url.endswith('.info'):
                clock.starts.append(clock.now)
                clock.now += min(info_cost, timeout)
                if visible_at is not None and len(clock.starts) >= visible_at:
                    return proxy.Response(200, info())
                return proxy.Response(404, b'not found')
            clock.now += min(list_cost, timeout)
            return proxy.Response(200, b'v5.2.0\n')

        args = SimpleNamespace(module=V5, version='v5.2.0', sha=SHA, interval=300, attempts=attempts, timeout=60)
        original = proxy.http
        proxy.http = fake_http
        try:
            with redirect_stdout(io.StringIO()):
                return proxy.confirm(args, proxy.Deadline(2520, clock), sleep=clock.sleep)
        finally:
            proxy.http = original

    def test_attempts_start_on_the_schedule(self):
        clock = FakeClock()
        with self.assertRaises(proxy.Stop):
            self.run_confirm(clock)
        self.assertEqual(clock.starts, [300 * k for k in range(8)])

    def test_slow_responses_do_not_push_the_attempts_back(self):
        """各回の .info と一覧が 60 秒ずつかかっても、k 回目は 300k 秒に始まり、8回目も締め切りの中で終わる。"""
        clock = FakeClock()
        self.assertEqual(self.run_confirm(clock, visible_at=8, info_cost=60, list_cost=60), 0)
        self.assertEqual(clock.starts, [300 * k for k in range(8)])
        self.assertLessEqual(clock.now, 2520)

    def test_visible_at_each_attempt(self):
        for k in range(1, 10):
            with self.subTest(k=k):
                clock = FakeClock()
                if k <= 8:
                    self.assertEqual(self.run_confirm(clock, visible_at=k, info_cost=60), 0)
                else:
                    with self.assertRaises(proxy.Stop):
                        self.run_confirm(clock, visible_at=k, info_cost=60)
                self.assertLessEqual(clock.now, 2520)

    def test_the_last_attempt_starts_after_the_miss_is_forgotten(self):
        """プロキシは「無い」を最大 30 分覚える。最後の回は 35 分（2100 秒）に始まる。"""
        clock = FakeClock()
        with self.assertRaises(proxy.Stop):
            self.run_confirm(clock, info_cost=60)
        self.assertEqual(clock.starts[-1], 2100)
        self.assertGreater(clock.starts[-1], 30 * 60)


class HttpTest(unittest.TestCase):
    """通信の部品：Content-Length に足りない本文は照会の失敗（rs#380）。締め切りで打ち切る。"""

    def setUp(self):
        self.stub = ProxyStub()
        self.addCleanup(self.stub.close)
        self.environ = dict(os.environ)
        os.environ['no_proxy'] = os.environ['NO_PROXY'] = '127.0.0.1,localhost'
        self.addCleanup(lambda: (os.environ.clear(), os.environ.update(self.environ)))

    def get(self, path, deadline=5, timeout=60):
        return proxy.http(self.stub.url + path, proxy.Deadline(deadline), timeout)

    def test_complete_and_short_bodies(self):
        self.stub.set('/ok', (200, b'abc', None))
        self.assertEqual(self.get('/ok'), proxy.Response(200, b'abc'))
        self.stub.set('/short', (200, b'abc', 10))
        self.assertEqual(self.get('/short'), proxy.Response(None))
        self.stub.set('/missing', (404, b'not found', None))
        self.assertEqual(self.get('/missing'), proxy.Response(404, b'not found'))
        self.stub.set('/short404', (404, b'x', 50))
        self.assertEqual(self.get('/short404'), proxy.Response(None))

    def test_a_dripping_body_stops_at_the_single_request_limit(self):
        self.stub.set('/drip', (200, 'drip', None))
        started = time.monotonic()
        self.assertEqual(self.get('/drip', deadline=30, timeout=1), proxy.Response(None))
        self.assertLess(time.monotonic() - started, 5)

    def test_slow_headers_stop_at_the_single_request_limit(self):
        self.stub.set('/slow', (200, 'slow-headers', None))
        started = time.monotonic()
        self.assertEqual(self.get('/slow', deadline=30, timeout=1), proxy.Response(None))
        self.assertLess(time.monotonic() - started, 5)

    def test_the_single_request_deadline_ends_with_the_parent(self):
        clock = FakeClock()
        parent = proxy.Deadline(10, clock)
        clock.now = 9.5
        self.assertEqual(parent.child(60).end, parent.end)
        self.assertEqual(parent.child(0.1).end, 9.6)

    def test_no_request_after_the_deadline(self):
        self.stub.set('/ok', (200, b'abc', None))
        self.assertEqual(self.get('/ok', deadline=0), proxy.Response(None))
        self.assertEqual(self.stub.requests, [])

    def test_the_module_path_is_escaped(self):
        self.assertEqual(proxy.escape('github.com/Azure/x'), 'github.com/!azure/x')
        self.assertEqual(proxy.escape(V5), V5)

    def test_refused_connection(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        self.assertEqual(proxy.http(f'http://127.0.0.1:{port}/x', proxy.Deadline(5)), proxy.Response(None))


if __name__ == '__main__':
    unittest.main()
