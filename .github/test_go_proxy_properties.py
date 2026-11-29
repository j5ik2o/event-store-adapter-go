"""go-proxy.py の性質を Hypothesis で確かめる（設計 R7 v2 §4.2 の P7・P8、再レビュー N5。除外は付けない）。"""
import importlib.util
import io
import json
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace

from hypothesis import given, settings
from hypothesis import strategies as st

GITHUB = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location('go_proxy', GITHUB / 'go-proxy.py')
proxy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(proxy)

V5 = 'github.com/j5ik2o/event-store-adapter-go/v5'
SHA = 'a' * 40
SETTINGS = settings(max_examples=300, deadline=None, database=None)

lines = st.sampled_from(['v5.2.0', 'v5.1.0', 'v5.2.0-rc.1', 'v5.2.01', 'v5.2.0+incompatible', '5.2.0', 'v5.2.0 ',
                         '', 'v10.0.0', 'v5.2.0\r', 'latest'])


def reference_list(body):
    """一覧の本文の参照の読み方：空、または \\n で終わり、各行が v + semver（build なし、先頭の 0 なし）。"""
    if body == '':
        return ()
    if not body.endswith('\n'):
        return None
    rows = body[:-1].split('\n')
    def good(row):
        if not row.startswith('v') or not row.isascii():
            return False
        core, _, pre = row[1:].partition('-')
        parts = core.split('.')
        if len(parts) != 3 or not all(p.isdigit() and (p == '0' or not p.startswith('0')) for p in parts):
            return False
        if '-' in row and (pre == '' or any(i == '' or (i.isdigit() and i != '0' and i.startswith('0'))
                                            or not all(c.isalnum() or c == '-' for c in i) for i in pre.split('.'))):
            return False
        return '+' not in row
    return tuple(rows) if all(good(row) for row in rows) else None


class ListProperties(unittest.TestCase):
    @SETTINGS
    @given(st.lists(lines, max_size=5), st.booleans())
    def test_parse_list_body(self, rows, newline):
        body = '\n'.join(rows) + ('\n' if newline and rows else '')
        self.assertEqual(proxy.parse_list_body(body.encode()), reference_list(body))

    @SETTINGS
    @given(st.lists(lines, max_size=5))
    def test_a_version_is_listed_only_by_its_exact_line(self, rows):
        body = ''.join(row + '\n' for row in rows)
        parsed = proxy.parse_list_body(body.encode())
        if parsed is not None:
            self.assertEqual('v5.2.0' in parsed, 'v5.2.0' in rows)


INFO = {
    'missing': proxy.Response(404, b'not found'),
    'gone': proxy.Response(410, b'gone'),
    'error': proxy.Response(502, b'x'),
    'failed': proxy.Response(None),
    'ok': proxy.Response(200, json.dumps({'Version': 'v5.2.0', 'Origin': {'Hash': SHA}}).encode()),
    'other hash': proxy.Response(200, json.dumps({'Version': 'v5.2.0', 'Origin': {'Hash': 'e' * 40}}).encode()),
    'no origin': proxy.Response(200, json.dumps({'Version': 'v5.2.0'}).encode()),
    'no hash': proxy.Response(200, json.dumps({'Version': 'v5.2.0', 'Origin': {}}).encode()),
}
LIST = {
    'listed': proxy.Response(200, b'v5.1.0\nv5.2.0\n'),
    'not listed': proxy.Response(200, b'v5.1.0\n'),
    'error': proxy.Response(502, b'x'),
    'failed': proxy.Response(None),
    'missing': proxy.Response(404, b''),
}
FATAL = {'other hash', 'no origin', 'no hash'}


def reference_confirm(script, attempts):
    """参照の判定（終了コード, 試みた回数）：最初の attempts 回のうち、致命的な .info（Hash が違う、Origin か Hash が無い）が先に来れば失敗、
    .info が ok で一覧に版の行がある回が先に来れば成功、どちらも無ければ時間切れの失敗。"""
    for number, (info, listed) in enumerate(script[:attempts], 1):
        if info in FATAL:
            return 1, number
        if info == 'ok' and listed == 'listed':
            return 0, number
    return 1, attempts


class ConfirmProperties(unittest.TestCase):
    @SETTINGS
    @given(st.lists(st.tuples(st.sampled_from(sorted(INFO)), st.sampled_from(sorted(LIST))), min_size=1, max_size=10),
           st.floats(0, 60), st.floats(0, 60))
    def test_confirm_agrees_with_the_reference_and_keeps_the_schedule(self, script, info_cost, list_cost):
        """P8・N5：成功するのは、8回の中で .info が ok かつ一覧に版がある回があるときだけ。致命的な .info では待たずに
        失敗する。各回は t0 + 300k 秒に始まり、照会が遅くても全体の締め切り（2520 秒）を超えない。"""
        clock = SimpleNamespace(now=0.0, starts=[])
        seen = []

        def fake_http(url, deadline, timeout=60):
            is_info = url.endswith('.info')
            if is_info:
                clock.starts.append(clock.now)
            seen.append(url)
            attempt = sum(1 for u in seen if u.endswith('.info')) - 1   # 今の回（0 から）
            step = script[min(attempt, len(script) - 1)]
            clock.now += min(info_cost if is_info else list_cost, timeout)
            return INFO[step[0]] if is_info else LIST[step[1]]

        padded = script + [script[-1]] * (8 - len(script)) if len(script) < 8 else script
        args = SimpleNamespace(module=V5, version='v5.2.0', sha=SHA, interval=300, attempts=8, timeout=60)
        original = proxy.http
        proxy.http = fake_http
        try:
            with redirect_stdout(io.StringIO()):
                try:
                    code = proxy.confirm(args, proxy.Deadline(2520, lambda: clock.now),
                                         sleep=lambda s: setattr(clock, 'now', clock.now + s))
                except proxy.Stop:
                    code = 1
        finally:
            proxy.http = original
        self.assertEqual((code, len(clock.starts)), reference_confirm(padded, 8))
        self.assertEqual(clock.starts, [300.0 * k for k in range(len(clock.starts))])
        self.assertLessEqual(len(clock.starts), 8)
        self.assertLessEqual(clock.now, 2520)


if __name__ == '__main__':
    unittest.main()
