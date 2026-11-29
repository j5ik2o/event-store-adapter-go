"""github-release の「Mark the greatest release as latest」の手順を、偽の gh で実際に流す（#503 の Codex の指摘）。

手順の run: を release.yml から取り出し、GitHub の既定のシェル（bash -e）で動かす。リリースの一覧の照会が失敗したら、
Latest を決める前に非0で止まり、gh release edit を呼ばないこと（照会の失敗を「その実行の版だけ」と読まない）。
"""
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

GITHUB = Path(__file__).resolve().parent
ROOT = GITHUB.parent
RELEASE = (GITHUB / 'workflows' / 'release.yml').read_text()

FAKE_GH = r'''#!/usr/bin/env python3
"""偽の gh。呼び出しを FAKE_LOG に書く。api の一覧は FAKE_LISTS の n 番目（呼ばれた順）を返す。
値が "fail" なら HTTP 503 で失敗する。"""
import json, os, sys
args = sys.argv[1:]
with open(os.environ['FAKE_LOG'], 'a') as log:
    log.write(json.dumps(args) + '\n')
if args[:1] == ['api']:
    lists = json.loads(os.environ['FAKE_LISTS'])
    count_path = os.environ['FAKE_LOG'] + '.count'
    count = int(open(count_path).read()) if os.path.exists(count_path) else 0
    open(count_path, 'w').write(str(count + 1))
    answer = lists[min(count, len(lists) - 1)]
    if answer == 'fail':
        sys.stderr.write('gh: Service Unavailable (HTTP 503)\n')
        sys.exit(1)
    print('\n'.join(answer))
elif args[:2] == ['release', 'edit']:
    pass
else:
    sys.exit(f'fake gh: not modelled: {args}')
'''


def step_script(name):
    """release.yml の手順 name の run: の中身（字下げを除いたもの）。"""
    start = RELEASE.index(f'      - name: {name}\n')
    body = RELEASE[start:]
    run = body.index('        run: |\n') + len('        run: |\n')
    lines = []
    for line in body[run:].split('\n'):
        if line.strip() and not line.startswith('          '):
            break
        lines.append(line)
    return textwrap.dedent('\n'.join(lines))


class LatestStepTest(unittest.TestCase):
    def run_step(self, lists, release_tag='v5.2.0'):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            gh = directory / 'bin' / 'gh'
            gh.parent.mkdir()
            gh.write_text(FAKE_GH.replace('#!/usr/bin/env python3', f'#!{sys.executable}', 1))
            gh.chmod(0o755)
            script = directory / 'step.sh'
            script.write_text(step_script('Mark the greatest release as latest'))
            log = directory / 'log'
            env = {**os.environ, 'PATH': f'{gh.parent}{os.pathsep}{os.environ["PATH"]}', 'FAKE_LOG': str(log),
                   'FAKE_LISTS': json.dumps(lists), 'RELEASE_TAG': release_tag, 'GH_TOKEN': 'fake-Zq24Zq',
                   'GITHUB_REPOSITORY': 'j5ik2o/event-store-adapter-go', 'GITHUB_WORKSPACE': str(ROOT)}
            # GitHub の既定のシェル（shell を書かない run:）は bash -e {0}
            result = subprocess.run(['bash', '-e', str(script)], env=env, capture_output=True, text=True)
            calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        edits = [call[2] for call in calls if call[:2] == ['release', 'edit']]
        return result, edits

    def test_a_failed_list_stops_before_marking(self):
        """両方の一覧の照会が 503 なら、手順は失敗し、gh release edit を呼ばない。"""
        result, edits = self.run_step(['fail', 'fail'])
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(edits, [])

    def test_a_failed_check_after_marking_stops(self):
        """印のあとの読み直しが失敗したら、確かめられないので失敗で終わる（成功にしない）。"""
        result, edits = self.run_step([['v5.1.0', 'v5.2.0'], 'fail'])
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(edits, ['v5.2.0'])

    def test_the_greatest_release_is_marked(self):
        result, edits = self.run_step([['v5.1.0', 'v5.2.0', 'v5.3.0-rc.1']])
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(edits, ['v5.2.0'])

    def test_an_older_run_does_not_leave_its_release_latest(self):
        """古い版（v5.2.0）の実行が読んだあとで v5.3.0 が出たら、読み直して v5.3.0 に付け直す。"""
        result, edits = self.run_step([['v5.1.0'], ['v5.1.0', 'v5.2.0', 'v5.3.0'], ['v5.1.0', 'v5.2.0', 'v5.3.0']])
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(edits, ['v5.2.0', 'v5.3.0'])


if __name__ == '__main__':
    unittest.main()
