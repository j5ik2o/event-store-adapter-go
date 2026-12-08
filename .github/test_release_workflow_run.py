"""release.yml の tag → confirm → github-release を、偽の gh・git・ローカル HTTP で流す試験（#501）。

確かめること：
- 版上げ PR のマージからタグの push・プロキシ確認（go-proxy.py confirm）・GitHub リリース作成・Latest 更新まで通ること。
- タグを打つ前はプロキシへ @v/list だけを送ること（.info を叩かない）。
- 関門の拒否・PUSH_RELEASE_TAG='false'・出力の欠落・push の失敗・confirm の失敗・下書きリリースや一覧照会の失敗では、
  後続の confirm や github-release が動かず止まること。
- ワークフローの出力受け渡し・if 条件・環境変数名を壊すと試験が失敗すること。
"""
import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

GITHUB = Path(__file__).resolve().parent
if str(GITHUB) not in sys.path:
    sys.path.insert(0, str(GITHUB))

from workflow_runner import (
    Runner,
    UnknownExpression,
    checkout_fetch_depth,
    default_environment,
    job_condition,
    job_if,
    job_needs,
)

WORKFLOWS = GITHUB / 'workflows'
RELEASE = (WORKFLOWS / 'release.yml').read_text()
REPOSITORY = 'j5ik2o/event-store-adapter-go'
MODULE = 'github.com/j5ik2o/event-store-adapter-go/v5'
JOBS = ('tag', 'confirm', 'github-release')
REAL_GIT = shutil.which('git') or 'git'


def fake_token(*parts):
    """実行時に低エントロピーな部品を連結して試験用の偽トークンを作る。"""
    return '-'.join(parts)


def with_push_release_tag(workflow, value):
    """PUSH_RELEASE_TAG を明示的に固定し、置換箇所がちょうど1か所であることを検証する。"""
    updated, count = re.subn(
        r"(?m)^  PUSH_RELEASE_TAG: '(?:true|false)'$",
        f"  PUSH_RELEASE_TAG: '{value}'",
        workflow,
    )
    if count != 1:
        raise AssertionError(f'expected exactly 1 PUSH_RELEASE_TAG entry, found {count}')
    return updated


def git(cwd, *args):
    env = {
        **os.environ,
        'GIT_AUTHOR_NAME': 'Test User',
        'GIT_AUTHOR_EMAIL': 'test@example.com',
        'GIT_COMMITTER_NAME': 'Test User',
        'GIT_COMMITTER_EMAIL': 'test@example.com',
        'GIT_CONFIG_GLOBAL': os.devnull,
        'GIT_CONFIG_SYSTEM': os.devnull,
    }
    return subprocess.run(
        [REAL_GIT, *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def pull_record(sha, ref='release/v5.2.0', repo=REPOSITORY, merged=True, base='main', number=1, head_sha=None):
    return {
        'number': number,
        'merged_at': '2026-12-08T00:00:00Z' if merged else None,
        'merge_commit_sha': sha,
        'base': {'ref': base},
        'head': {'ref': ref, 'sha': head_sha or '0' * 40, 'repo': {'full_name': repo}},
        'changed_files': 1,
        'additions': 1,
        'deletions': 1,
    }


class History:
    """手元の bare origin と作業 clone。実物の .github スクリプトを配置する。"""

    def __init__(self, base):
        self.origin = base / 'origin.git'
        self.work = base / 'work'
        self.origin.mkdir()
        git(self.origin, 'init', '--bare', '-q', '-b', 'main')
        git(base, 'clone', '-q', str(self.origin), str(self.work))
        git(self.work, 'checkout', '-q', '-b', 'main')
        gh_dir = self.work / '.github'
        gh_dir.mkdir()
        for path in GITHUB.iterdir():
            if path.is_file() and path.suffix in ('.py', '.sh') and not path.name.startswith('test_'):
                shutil.copy2(path, gh_dir / path.name)
        (self.work / 'go.mod').write_text(f'module {MODULE}\n\ngo 1.26.0\n')
        (self.work / 'version').write_text('5.1.0\n')
        (self.work / 'README.md').write_text('# test\n')
        git(self.work, 'add', '.')
        git(self.work, 'commit', '-q', '-m', 'init')
        git(self.work, 'push', '-q', 'origin', 'main')
        git(self.work, 'tag', '-a', 'v5.1.0', '-m', 'v5.1.0')
        git(self.work, 'push', '-q', 'origin', 'refs/tags/v5.1.0')
        self.pr_count = 0

    def commit_change(self, message, files):
        for rel, content in files.items():
            target = self.work / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
        git(self.work, 'add', '.')
        git(self.work, 'commit', '-q', '-m', message)
        git(self.work, 'push', '-q', 'origin', 'main')
        return git(self.work, 'rev-parse', 'HEAD')

    def release_commit(self, version='5.2.0', extra_files=None, pr_ref=None, push_tag=False):
        self.pr_count += 1
        number = self.pr_count
        base_sha = git(self.work, 'rev-parse', 'HEAD')
        changes = {'version': f'{version}\n', **(extra_files or {})}
        for rel, content in changes.items():
            target = self.work / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
        git(self.work, 'add', '.')
        git(self.work, 'commit', '-q', '-m', f'version up to v{version}')
        head_sha = git(self.work, 'rev-parse', 'HEAD')
        git(self.work, 'push', '-q', 'origin', f'{head_sha}:refs/pull/{number}/head')
        git(self.work, 'reset', '-q', '--hard', base_sha)
        for rel, content in changes.items():
            target = self.work / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
        git(self.work, 'add', '.')
        git(self.work, 'commit', '-q', '-m', f'version up to v{version} (#{number})')
        sha = git(self.work, 'rev-parse', 'HEAD')
        git(self.work, 'push', '-q', 'origin', 'main')
        if push_tag:
            git(self.work, 'tag', '-a', f'v{version}', sha, '-m', f'v{version}')
            git(self.work, 'push', '-q', 'origin', f'refs/tags/v{version}')
        ref = pr_ref or f'release/v{version}'
        return sha, pull_record(sha, ref=ref, number=number, head_sha=head_sha)

    def merge_commit(self, message, files):
        base_sha = git(self.work, 'rev-parse', 'HEAD')
        git(self.work, 'checkout', '-q', '-b', 'side-merge')
        for rel, content in files.items():
            target = self.work / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)
        git(self.work, 'add', '.')
        git(self.work, 'commit', '-q', '-m', message)
        side_sha = git(self.work, 'rev-parse', 'HEAD')
        git(self.work, 'checkout', '-q', 'main')
        git(self.work, 'reset', '-q', '--hard', base_sha)
        git(self.work, 'merge', '-q', '--no-ff', '-m', f'Merge {message}', side_sha)
        git(self.work, 'branch', '-q', '-D', 'side-merge')
        git(self.work, 'push', '-q', 'origin', 'main')
        return git(self.work, 'rev-parse', 'HEAD')

    def push_tag(self, name, sha):
        git(self.work, 'tag', '-f', '-a', name, sha, '-m', name)
        git(self.work, 'push', '-q', 'origin', f'refs/tags/{name}')

    def remote_tags(self):
        out = git(self.origin, 'for-each-ref', '--format=%(refname:short) %(*objectname) %(objectname)', 'refs/tags')
        tags = {}
        for line in out.splitlines():
            if not line.strip():
                continue
            parts = line.split()
            name = parts[0]
            sha = parts[1] if len(parts) == 3 else parts[-1]
            tags[name] = sha
        return tags


class ProxyStub:
    """proxy.golang.org 相当のローカル HTTP サーバー。origin に push 済みのタグを動的に配信する。"""

    def __init__(self, history):
        self.history = history
        self.requests = []
        self.info_overrides = {}
        self.list_override = None
        stub = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def send_reply(self, code, body):
                self.send_response(code)
                self.send_header('Content-Length', str(len(body)))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(body)
                self.close_connection = True

            def do_GET(self):
                stub.requests.append(self.path)
                prefix = f'/{MODULE}/@v/'
                if not self.path.startswith(prefix):
                    self.send_reply(404, b'not found')
                    return
                suffix = self.path[len(prefix):]
                tags = stub.history.remote_tags()
                if suffix == 'list':
                    if stub.list_override is not None:
                        code, body = stub.list_override
                        self.send_reply(code, body)
                        return
                    body = ''.join(f'{name}\n' for name in sorted(tags)).encode('ascii')
                    self.send_reply(200, body)
                    return
                if suffix.endswith('.info'):
                    version = suffix[:-5]
                    if version in stub.info_overrides:
                        code, body = stub.info_overrides[version]
                        self.send_reply(code, body)
                        return
                    if version in tags:
                        payload = {
                            'Version': version,
                            'Time': '2026-12-08T00:00:00Z',
                            'Origin': {
                                'VCS': 'git',
                                'URL': f'https://github.com/{REPOSITORY}',
                                'Hash': tags[version],
                                'Ref': f'refs/tags/{version}',
                            },
                        }
                        self.send_reply(200, json.dumps(payload).encode('utf-8'))
                        return
                self.send_reply(404, b'not found')

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.url = f'http://127.0.0.1:{self.server.server_address[1]}'
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


FAKE_GH = r'''#!/usr/bin/env python3
"""偽の gh。呼び出しを FAKE_LOG に記録し、pulls / releases / release create / release edit を模す。"""
import json, os, re, subprocess, sys
JQ_ENV = None
args = sys.argv[1:]
with open(os.environ['FAKE_LOG'], 'a') as log:
    log.write(json.dumps({
        'tool': 'gh',
        'args': args,
        'has_token': bool(os.environ.get('GH_TOKEN')),
    }) + '\n')
if args[:1] == ['api'] and args[-1].endswith('/pulls'):
    print(open(os.environ['FAKE_PULLS']).read())
elif args[:1] == ['api'] and re.search(r'/pulls/[0-9]+$', args[-1]):
    number = int(args[-1].rsplit('/', 1)[1])
    print(json.dumps(next(p for p in json.load(open(os.environ['FAKE_PULLS'])) if p['number'] == number)))
elif args[:1] == ['api'] and any(a.endswith('/releases') for a in args):
    if os.environ.get('FAKE_RELEASES_FAIL'):
        sys.exit('HTTP 502')
    releases = [
        {'tag_name': tag, 'draft': 'draft' in flags, 'prerelease': 'prerelease' in flags}
        for tag, *flags in (line.split() for line in open(os.environ['FAKE_RELEASES']) if line.strip())
    ]
    jq = args[args.index('--jq') + 1] if '--jq' in args else '.'
    print(subprocess.run(
        ['jq', '-r', jq],
        input=json.dumps(releases),
        capture_output=True,
        text=True,
        env=JQ_ENV,
        check=True,
    ).stdout, end='')
elif args[:2] == ['release', 'create']:
    if '--notes-file' in args:
        notes_path = args[args.index('--notes-file') + 1]
        if not os.path.exists(notes_path) or not open(notes_path).read().strip():
            sys.exit('notes file missing or empty')
    if not os.environ.get('FAKE_RELEASES_LAG'):
        with open(os.environ['FAKE_RELEASES'], 'a') as releases:
            releases.write(args[2] + '\n')
elif args[:2] == ['release', 'edit']:
    pass
else:
    sys.exit(f'fake gh: not modelled: {args}')
'''

FAKE_GIT = r'''#!/usr/bin/env python3
"""偽の git ラッパー。呼び出しを記録し、試験用の push 失敗・競合を差し込んだうえで本物の git に委ねる。"""
import json, os, subprocess, sys
REAL_GIT = None
args = sys.argv[1:]
expected_key = os.environ.get('FAKE_EXPECTED_AUTH_KEY', '')
expected_value = os.environ.get('FAKE_EXPECTED_AUTH_VALUE', '')
auth_matches = (
    bool(expected_key)
    and bool(expected_value)
    and os.environ.get('GIT_CONFIG_KEY_0', '') == expected_key
    and os.environ.get('GIT_CONFIG_VALUE_0', '') == expected_value
)
with open(os.environ['FAKE_LOG'], 'a') as log:
    log.write(json.dumps({
        'tool': 'git',
        'args': args,
        'auth_header_matches': auth_matches,
    }) + '\n')
if args[:1] == ['push']:
    if os.environ.get('FAKE_GIT_PUSH_RACE'):
        subprocess.run([REAL_GIT, *args], check=True)
        sys.stderr.write('error: failed to push some refs (concurrent run)\n')
        sys.exit(1)
    if os.environ.get('FAKE_GIT_PUSH_FAIL'):
        sys.stderr.write('error: failed to push some refs\n')
        sys.exit(1)
sys.exit(subprocess.run([REAL_GIT, *args]).returncode)
'''


def fake_bin(directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    jq_env = {key: os.environ[key] for key in ('PATH', 'HOME') if key in os.environ}
    gh_path = directory / 'gh'
    gh_path.write_text(
        FAKE_GH.replace('#!/usr/bin/env python3', f'#!{sys.executable}', 1)
        .replace('JQ_ENV = None', f'JQ_ENV = {jq_env!r}', 1)
    )
    gh_path.chmod(0o755)
    git_path = directory / 'git'
    git_path.write_text(
        FAKE_GIT.replace('#!/usr/bin/env python3', f'#!{sys.executable}', 1)
        .replace('REAL_GIT = None', f'REAL_GIT = {REAL_GIT!r}', 1)
    )
    git_path.chmod(0o755)
    return directory


def read_log(path):
    if not Path(path).exists():
        return []
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line]


class ReleaseFixture:
    def __init__(self):
        self.base = Path(tempfile.mkdtemp())
        self.history = History(self.base)
        self.proxy = ProxyStub(self.history)
        self.bin = fake_bin(self.base / 'bin')
        self.log = self.base / 'log.jsonl'
        self.pulls = self.base / 'pulls.json'
        self.pulls.write_text('[]')
        self.releases = self.base / 'releases.txt'
        self.releases.write_text('v5.1.0\n')
        self.count = 0
        self.sha = None
        self.token = fake_token('test', 'gh', 'tok', '0000')

    def close(self):
        self.proxy.close()
        shutil.rmtree(self.base, ignore_errors=True)

    def prepare_release(self, version='5.2.0', extra_files=None, pr_ref=None, push_tag=False):
        self.history.commit_change('feat: add release workflow test fixture', {'README.md': f'# {version}\n'})
        sha, pr = self.history.release_commit(version=version, extra_files=extra_files, pr_ref=pr_ref,
                                              push_tag=push_tag)
        self.pulls.write_text(json.dumps([pr]))
        self.sha = sha
        return sha

    def run_job(self, workflow, name, needs, sha, context_overrides=None, inputs=None, step_env=None,
                step_timeout=Runner.DEFAULT_STEP_TIMEOUT):
        self.count += 1
        workspace = self.base / f'job-{self.count}-{name}'
        depth = checkout_fetch_depth(workflow, name)
        if depth == 0:
            git(self.base, 'clone', '-q', str(self.history.origin), str(workspace))
            git(workspace, 'checkout', '-q', '--detach', sha)
        else:
            workspace.mkdir()
            git(workspace, 'init', '-q')
            git(workspace, 'remote', 'add', 'origin', str(self.history.origin))
            git(workspace, 'fetch', '-q', '--depth', str(depth), '--no-tags', 'origin', sha)
            git(workspace, 'checkout', '-q', '--detach', 'FETCH_HEAD')
        temp = self.base / f'temp-{self.count}'
        temp.mkdir()
        home = self.base / f'home-{self.count}'
        home.mkdir()
        path = os.pathsep.join([str(self.bin), str(Path(sys.executable).parent), os.environ['PATH']])
        environment = default_environment(workspace, temp, REPOSITORY, path, home)
        encoded = base64.b64encode(f'x-access-token:{self.token}'.encode('utf-8')).decode('ascii')
        environment.update(
            FAKE_LOG=str(self.log),
            FAKE_PULLS=str(self.pulls),
            FAKE_RELEASES=str(self.releases),
            FAKE_EXPECTED_AUTH_KEY='http.https://github.com/.extraheader',
            FAKE_EXPECTED_AUTH_VALUE=f'AUTHORIZATION: basic {encoded}',
            GO_PROXY_URL=self.proxy.url,
            PULLS_RETRY_SECONDS='0',
        )
        context = {
            'token': self.token,
            'event_name': 'push',
            'ref': 'refs/heads/main',
            'repository': REPOSITORY,
            'sha': sha,
            'server_url': 'https://github.com',
            **(context_overrides or {}),
        }
        runner = Runner(
            workflow, workspace, temp, context, environment,
            inputs=inputs, needs=needs, step_env=step_env, step_timeout=step_timeout,
        )
        result = runner.run(name)
        result.temp = temp
        return result

    def release(self, workflow=None, sha=None, context_overrides=None, inputs=None, step_env=None, start=None,
                needs=None, step_timeout=Runner.DEFAULT_STEP_TIMEOUT):
        workflow = with_push_release_tag(RELEASE, 'true') if workflow is None else workflow
        sha = sha or self.sha
        results, needs = {}, dict(needs or {})
        context = {
            'token': self.token,
            'event_name': 'push',
            'ref': 'refs/heads/main',
            'repository': REPOSITORY,
            'sha': sha,
            'server_url': 'https://github.com',
            **(context_overrides or {}),
        }
        names = JOBS[JOBS.index(start):] if start else JOBS
        for name in names:
            deps = {dep: needs.get(dep, {'result': 'skipped', 'outputs': {}}) for dep in job_needs(workflow, name)}
            if not job_condition(job_if(workflow, name), deps, context=context, inputs=inputs):
                results[name] = None
                needs[name] = {'result': 'skipped', 'outputs': {}}
                continue
            result = self.run_job(
                workflow, name, deps, sha,
                context_overrides=context_overrides,
                inputs=inputs,
                step_env=(step_env or {}).get(name),
                step_timeout=step_timeout,
            )
            results[name] = result
            needs[name] = {'result': 'success' if result.succeeded else 'failure', 'outputs': result.outputs}
        results['_needs'] = needs
        return results

    def gh_calls(self, *prefix):
        return [
            entry['args']
            for entry in read_log(self.log)
            if entry['tool'] == 'gh' and entry['args'][:len(prefix)] == list(prefix)
        ]

    def git_calls(self, *prefix):
        return [
            entry
            for entry in read_log(self.log)
            if entry['tool'] == 'git' and entry['args'][:len(prefix)] == list(prefix)
        ]

    def latest_edits(self):
        return [args[2] for args in self.gh_calls('release', 'edit') if '--latest' in args]


class ReleaseWorkflowRunTest(unittest.TestCase):
    def setUp(self):
        self.fixture = ReleaseFixture()
        self.addCleanup(self.fixture.close)

    def test_version_pr_merge_tags_confirms_and_creates_github_release(self):
        sha = self.fixture.prepare_release('5.2.0')
        results = self.fixture.release()

        tag = results['tag']
        self.assertTrue(tag.succeeded, [s.stderr for s in tag.steps])
        self.assertEqual(tag.outputs, {'tag': 'v5.2.0', 'sha': sha, 'state': 'new', 'module': MODULE})
        self.assertEqual(tag.outcome('tag_summary'), 'skipped')
        self.assertEqual(tag.outcome('release_tag'), 'success')
        self.assertEqual(tag.outcome('state'), 'success')
        self.assertEqual(self.fixture.history.remote_tags()['v5.2.0'], sha)

        pushes = self.fixture.git_calls('push', 'origin', 'refs/tags/v5.2.0')
        self.assertEqual(len(pushes), 1)
        self.assertTrue(pushes[0]['auth_header_matches'])

        confirm = results['confirm']
        self.assertTrue(confirm.succeeded, [s.stdout + s.stderr for s in confirm.steps])
        self.assertIn('serves', confirm.step('confirm').stdout)

        # タグの前に .info は叩かない（最初の照会は @v/list、そのあとに .info と @v/list）
        self.assertEqual(
            self.fixture.proxy.requests,
            [f'/{MODULE}/@v/list', f'/{MODULE}/@v/v5.2.0.info', f'/{MODULE}/@v/list'],
        )

        gh_rel = results['github-release']
        self.assertTrue(gh_rel.succeeded, [s.stderr for s in gh_rel.steps])
        self.assertIn('release notes from v5.1.0', gh_rel.step('github_release').stdout)
        [create] = self.fixture.gh_calls('release', 'create')
        self.assertEqual(create[2], 'v5.2.0')
        self.assertIn('--verify-tag', create)
        self.assertIn('--latest=false', create)
        self.assertEqual(self.fixture.latest_edits(), ['v5.2.0'])
        self.assertTrue(all(entry['has_token'] for entry in read_log(self.fixture.log) if entry['tool'] == 'gh'))

    def test_already_tagged_commit_skips_push_and_still_confirms_and_releases(self):
        self.fixture.prepare_release('5.2.0', push_tag=True)
        results = self.fixture.release()

        tag = results['tag']
        self.assertTrue(tag.succeeded, [s.stderr for s in tag.steps])
        self.assertEqual(tag.outputs['state'], 'exists')
        self.assertEqual(tag.outcome('release_tag'), 'skipped')
        self.assertEqual(self.fixture.git_calls('push'), [])
        self.assertTrue(results['confirm'].succeeded)
        self.assertTrue(results['github-release'].succeeded)
        self.assertEqual(self.fixture.latest_edits(), ['v5.2.0'])

    def test_push_race_succeeds_when_remote_tag_already_points_to_same_commit(self):
        sha = self.fixture.prepare_release('5.2.0')
        results = self.fixture.release(step_env={'tag': {'release_tag': {'FAKE_GIT_PUSH_RACE': '1'}}})

        self.assertTrue(results['tag'].succeeded, [s.stderr for s in results['tag'].steps])
        self.assertIn('pushed by another run on the same commit', results['tag'].step('release_tag').stdout)
        self.assertEqual(self.fixture.history.remote_tags()['v5.2.0'], sha)
        self.assertTrue(results['confirm'].succeeded)
        self.assertTrue(results['github-release'].succeeded)

    def test_older_release_created_later_keeps_greatest_release_as_latest(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        self.fixture.releases.write_text('v5.1.0\nv5.3.0\n')
        results = self.fixture.release(
            sha=sha,
            start='github-release',
            needs={
                'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'state': 'exists', 'module': MODULE}},
                'confirm': {'result': 'success', 'outputs': {}},
            },
        )
        self.assertTrue(results['github-release'].succeeded, [s.stderr for s in results['github-release'].steps])
        [create] = self.fixture.gh_calls('release', 'create')
        self.assertEqual(create[2], 'v5.2.0')
        self.assertIn('--latest=false', create)
        self.assertEqual(self.fixture.latest_edits(), ['v5.3.0'])

    def test_existing_github_release_is_idempotent_and_updates_latest(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        self.fixture.releases.write_text('v5.1.0\nv5.2.0\n')
        results = self.fixture.release(
            sha=sha,
            start='github-release',
            needs={
                'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'state': 'exists', 'module': MODULE}},
                'confirm': {'result': 'success', 'outputs': {}},
            },
        )
        self.assertTrue(results['github-release'].succeeded)
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])
        self.assertEqual(self.fixture.latest_edits(), ['v5.2.0'])

    def test_gate_refuses_commit_that_changes_more_than_version(self):
        self.fixture.prepare_release('5.2.0', extra_files={'README.md': '# extra change\n'})
        results = self.fixture.release()

        self.assertEqual(results['tag'].outcome('trigger'), 'failure')
        self.assertEqual(results['tag'].ran(), [None, 'trigger'])
        self.assertNotIn('v5.2.0', self.fixture.history.remote_tags())
        self.assertIsNone(results['confirm'])
        self.assertIsNone(results['github-release'])
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_push_release_tag_false_stops_before_push_confirm_and_github_release(self):
        self.fixture.prepare_release('5.2.0')
        disabled = with_push_release_tag(RELEASE, 'false')
        results = self.fixture.release(workflow=disabled)

        tag = results['tag']
        self.assertTrue(tag.succeeded, [s.stderr for s in tag.steps])
        self.assertEqual(tag.outcome('tag_summary'), 'success')
        self.assertEqual(tag.outcome('release_tag'), 'skipped')
        self.assertEqual(tag.outcome('state'), 'skipped')
        self.assertEqual(tag.outputs['state'], '')
        self.assertIn('Release tag not pushed', (tag.temp / 'summary.md').read_text())
        self.assertNotIn('v5.2.0', self.fixture.history.remote_tags())
        self.assertIsNone(results['confirm'])
        self.assertIsNone(results['github-release'])
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_non_main_or_fork_push_skips_all_jobs(self):
        self.fixture.prepare_release('5.2.0')
        for overrides in (
            {'repository': 'someone/event-store-adapter-go'},
            {'ref': 'refs/heads/feature'},
            {'event_name': 'workflow_dispatch'},
        ):
            with self.subTest(**overrides):
                results = self.fixture.release(context_overrides=overrides)
                self.assertEqual([results[name] for name in JOBS], [None, None, None])

    def test_push_failure_without_matching_remote_tag_stops_confirm_and_release(self):
        self.fixture.prepare_release('5.2.0')
        results = self.fixture.release(step_env={'tag': {'release_tag': {'FAKE_GIT_PUSH_FAIL': '1'}}})

        self.assertEqual(results['tag'].outcome('release_tag'), 'failure')
        self.assertEqual(results['tag'].outcome('state'), 'skipped')
        self.assertIsNone(results['confirm'])
        self.assertIsNone(results['github-release'])
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_confirm_failure_stops_github_release(self):
        cases = {
            'hash mismatch': json.dumps({
                'Version': 'v5.2.0',
                'Origin': {'Hash': 'b' * 40},
            }).encode('utf-8'),
            'missing origin': json.dumps({'Version': 'v5.2.0'}).encode('utf-8'),
            'version mismatch': json.dumps({
                'Version': 'v5.9.9',
                'Origin': {'Hash': 'a' * 40},
            }).encode('utf-8'),
        }
        for label, body in cases.items():
            with self.subTest(label):
                fixture = ReleaseFixture()
                self.addCleanup(fixture.close)
                fixture.prepare_release('5.2.0')
                fixture.proxy.info_overrides['v5.2.0'] = (200, body)
                results = fixture.release()
                self.assertTrue(results['tag'].succeeded)
                self.assertEqual(results['confirm'].outcome('confirm'), 'failure')
                self.assertIsNone(results['github-release'])
                self.assertEqual(fixture.gh_calls('release', 'create'), [])

    def test_missing_tag_outputs_stops_downstream_jobs(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        # state 欠落: confirm も github-release も動かない
        skipped = self.fixture.release(
            sha=sha,
            start='confirm',
            needs={'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'sha': sha, 'state': '', 'module': MODULE}}},
        )
        self.assertIsNone(skipped['confirm'])
        self.assertIsNone(skipped['github-release'])
        # tag 欠落: confirm が失敗し、github-release は動かない
        missing_tag = self.fixture.release(
            sha=sha,
            start='confirm',
            needs={'tag': {'result': 'success', 'outputs': {'tag': '', 'sha': sha, 'state': 'new', 'module': MODULE}}},
        )
        self.assertEqual(missing_tag['confirm'].outcome('confirm'), 'failure')
        self.assertIsNone(missing_tag['github-release'])
        # sha 欠落: confirm が失敗し、github-release は動かない
        missing_sha = self.fixture.release(
            sha=sha,
            start='confirm',
            needs={'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'sha': '', 'state': 'exists', 'module': MODULE}}},
        )
        self.assertEqual(missing_sha['confirm'].outcome('confirm'), 'failure')
        self.assertIsNone(missing_sha['github-release'])
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_draft_release_and_list_failure_stop_github_release(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        needs = {
            'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'state': 'exists', 'module': MODULE}},
            'confirm': {'result': 'success', 'outputs': {}},
        }
        self.fixture.releases.write_text('v5.1.0\nv5.2.0 draft\n')
        draft = self.fixture.release(sha=sha, start='github-release', needs=needs)
        self.assertEqual(draft['github-release'].outcome('github_release'), 'failure')
        self.assertEqual(draft['github-release'].outcome('latest_release'), 'skipped')
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

        self.fixture.releases.write_text('v5.1.0\n')
        list_fail = self.fixture.release(
            sha=sha,
            start='github-release',
            needs=needs,
            step_env={'github-release': {'github_release': {'FAKE_RELEASES_FAIL': '1'}}},
        )
        self.assertEqual(list_fail['github-release'].outcome('github_release'), 'failure')
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_mutated_workflow_output_or_env_wiring_is_caught(self):
        """ワークフローの出力名や環境変数名の誤りが実行試験で検出されること。"""
        mutations = {
            'broken tag output': (
                'tag: ${{ steps.trigger.outputs.tag }}',
                'tag: ${{ steps.trigger.outputs.wrong_tag }}',
            ),
            'broken confirm env var': (
                'MODULE: ${{ needs.tag.outputs.module }}',
                'WRONG_MODULE: ${{ needs.tag.outputs.module }}',
            ),
        }
        for label, (before, after) in mutations.items():
            with self.subTest(label):
                fixture = ReleaseFixture()
                self.addCleanup(fixture.close)
                fixture.prepare_release('5.2.0')
                base = with_push_release_tag(RELEASE, 'true')
                mutated = base.replace(before, after, 1)
                self.assertNotEqual(mutated, base)
                results = fixture.release(workflow=mutated)
                self.assertTrue(results['tag'].succeeded)
                self.assertEqual(results['confirm'].outcome('confirm'), 'failure')
                self.assertIsNone(results['github-release'])

    def test_continue_on_error_is_rejected_as_unmodelled(self):
        self.fixture.prepare_release('5.2.0')
        base = with_push_release_tag(RELEASE, 'true')
        mutated = base.replace(
            '        id: confirm\n',
            '        id: confirm\n        continue-on-error: true\n',
            1,
        )
        self.assertNotEqual(mutated, base)
        with self.assertRaises(UnknownExpression):
            self.fixture.release(workflow=mutated)

    def test_shallow_checkout_in_github_release_is_caught(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        base = with_push_release_tag(RELEASE, 'true')
        marker = '  github-release:\n'
        head, tail = base.split(marker, 1)
        mutated_tail = tail.replace('          fetch-depth: 0\n', '', 1)
        self.assertNotEqual(mutated_tail, tail)
        mutated = head + marker + mutated_tail
        results = self.fixture.release(
            workflow=mutated,
            sha=sha,
            start='github-release',
            needs={
                'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'state': 'exists', 'module': MODULE}},
                'confirm': {'result': 'success', 'outputs': {}},
            },
        )
        self.assertEqual(results['github-release'].outcome('github_release'), 'failure')

    def test_broken_push_token_variable_fails_auth_header_check(self):
        self.fixture.prepare_release('5.2.0')
        base = with_push_release_tag(RELEASE, 'true')
        marker = '      - name: Push the release tag\n'
        head, tail = base.split(marker, 1)
        mutated_tail = tail.replace('"$PUSH_TOKEN"', '"$PUSH_TOKN"', 1)
        self.assertNotEqual(mutated_tail, tail)
        self.fixture.release(workflow=head + marker + mutated_tail)
        pushes = self.fixture.git_calls('push', 'origin', 'refs/tags/v5.2.0')
        self.assertEqual(len(pushes), 1)
        self.assertFalse(pushes[0]['auth_header_matches'])

    def test_step_timeout_fails_with_job_and_step_id(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        self.fixture.proxy.info_overrides['v5.2.0'] = (404, b'not found')
        with self.assertRaisesRegex(AssertionError, r'job=confirm step=confirm'):
            self.fixture.release(
                sha=sha,
                start='confirm',
                needs={'tag': {'result': 'success', 'outputs': {'tag': 'v5.2.0', 'sha': sha, 'state': 'exists', 'module': MODULE}}},
                step_timeout=0.5,
            )

    def test_workflow_dispatch_confirm_tag_recovers_existing_tag_without_push(self):
        old_sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        # 30日以上経って main が先に進み、より新しい版 v5.3.0 のリリースが済んでいる状態を模す
        newer_head = self.fixture.history.commit_change('feat: later change on main', {'README.md': '# 5.3.0\n'})
        self.fixture.history.push_tag('v5.3.0', newer_head)
        self.fixture.releases.write_text('v5.1.0\nv5.3.0\n')

        dispatch_ctx = {'event_name': 'workflow_dispatch', 'ref': 'refs/heads/main', 'repository': REPOSITORY, 'sha': newer_head}
        dispatch_inputs = {'confirm_tag': 'v5.2.0'}
        self.assertFalse(job_condition(job_if(RELEASE, 'version-pr'), {}, context=dispatch_ctx, inputs=dispatch_inputs))

        results = self.fixture.release(
            sha=newer_head,
            context_overrides={'event_name': 'workflow_dispatch'},
            inputs=dispatch_inputs,
        )
        tag = results['tag']
        self.assertTrue(tag.succeeded, [s.stderr for s in tag.steps])
        self.assertEqual(tag.outputs, {'tag': 'v5.2.0', 'sha': old_sha, 'state': 'exists', 'module': MODULE})
        self.assertEqual(tag.outcome('release_tag'), 'skipped')
        self.assertEqual(self.fixture.git_calls('push'), [])

        self.assertTrue(results['confirm'].succeeded, [s.stdout + s.stderr for s in results['confirm'].steps])
        self.assertTrue(results['github-release'].succeeded, [s.stderr for s in results['github-release'].steps])
        [create] = self.fixture.gh_calls('release', 'create')
        self.assertEqual(create[2], 'v5.2.0')
        self.assertIn('--verify-tag', create)
        self.assertIn('--latest=false', create)
        self.assertEqual(self.fixture.latest_edits(), ['v5.3.0'])

        # 2回目の実行も冪等（新規タグ push なし、gh release create の再呼び出しなし）
        rerun = self.fixture.release(
            sha=newer_head,
            context_overrides={'event_name': 'workflow_dispatch'},
            inputs=dispatch_inputs,
        )
        self.assertTrue(rerun['tag'].succeeded)
        self.assertTrue(rerun['confirm'].succeeded)
        self.assertTrue(rerun['github-release'].succeeded)
        self.assertEqual(self.fixture.git_calls('push'), [])
        self.assertEqual(len(self.fixture.gh_calls('release', 'create')), 1)

    def test_workflow_dispatch_confirm_tag_refuses_missing_or_invalid_tag(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        for bad_tag in ('v5.9.9', '5.2.0', 'v5.2.0-rc.1', 'v5.2', '-v5.2.0'):
            with self.subTest(confirm_tag=bad_tag):
                results = self.fixture.release(
                    sha=sha,
                    context_overrides={'event_name': 'workflow_dispatch'},
                    inputs={'confirm_tag': bad_tag},
                )
                self.assertEqual(results['tag'].outcome('trigger'), 'failure')
                self.assertIsNone(results['confirm'])
                self.assertIsNone(results['github-release'])
                self.assertEqual(self.fixture.git_calls('push'), [])
                self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_workflow_dispatch_confirm_tag_refuses_unapproved_commit(self):
        cases = {
            'non-version commit': lambda f: f.history.push_tag(
                'v5.2.0', f.history.commit_change('feat: not a version pr', {'README.md': '# plain\n'})
            ),
            'extra changed files': lambda f: f.prepare_release(
                '5.2.0', extra_files={'README.md': '# extra\n'}, push_tag=True
            ),
            'merge commit with two parents': lambda f: f.history.push_tag(
                'v5.2.0', f.history.merge_commit('version up to v5.2.0', {'version': '5.2.0\n'})
            ),
            'mismatched tag name on approved commit': lambda f: f.history.push_tag(
                'v5.9.9', f.prepare_release('5.2.0', push_tag=True)
            ),
        }
        for label, setup in cases.items():
            with self.subTest(label):
                fixture = ReleaseFixture()
                self.addCleanup(fixture.close)
                setup(fixture)
                head = git(fixture.history.work, 'rev-parse', 'HEAD')
                target_tag = 'v5.9.9' if 'mismatched' in label else 'v5.2.0'
                results = fixture.release(
                    sha=head,
                    context_overrides={'event_name': 'workflow_dispatch'},
                    inputs={'confirm_tag': target_tag},
                )
                self.assertEqual(results['tag'].outcome('trigger'), 'failure')
                self.assertIsNone(results['confirm'])
                self.assertIsNone(results['github-release'])
                self.assertEqual(fixture.git_calls('push'), [])
                self.assertEqual(fixture.gh_calls('release', 'create'), [])

    def test_workflow_dispatch_confirm_tag_skips_on_non_main_or_fork(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        for overrides in (
            {'event_name': 'workflow_dispatch', 'ref': 'refs/heads/feature'},
            {'event_name': 'workflow_dispatch', 'repository': 'someone/event-store-adapter-go'},
        ):
            with self.subTest(**overrides):
                ctx = {'ref': 'refs/heads/main', 'repository': REPOSITORY, **overrides}
                self.assertFalse(
                    job_condition(job_if(RELEASE, 'version-pr'), {}, context=ctx, inputs={'confirm_tag': 'v5.2.0'})
                )
                results = self.fixture.release(
                    sha=sha,
                    context_overrides=overrides,
                    inputs={'confirm_tag': 'v5.2.0'},
                )
                self.assertEqual([results[name] for name in JOBS], [None, None, None])
                self.assertEqual(self.fixture.git_calls('push'), [])
                self.assertEqual(self.fixture.gh_calls('release', 'create'), [])

    def test_workflow_dispatch_confirm_tag_stops_github_release_when_confirm_fails(self):
        sha = self.fixture.prepare_release('5.2.0', push_tag=True)
        self.fixture.proxy.info_overrides['v5.2.0'] = (
            200,
            json.dumps({'Version': 'v5.2.0', 'Origin': {'Hash': 'b' * 40}}).encode('utf-8'),
        )
        results = self.fixture.release(
            sha=sha,
            context_overrides={'event_name': 'workflow_dispatch'},
            inputs={'confirm_tag': 'v5.2.0'},
        )
        self.assertTrue(results['tag'].succeeded)
        self.assertEqual(results['confirm'].outcome('confirm'), 'failure')
        self.assertIsNone(results['github-release'])
        self.assertEqual(self.fixture.git_calls('push'), [])
        self.assertEqual(self.fixture.gh_calls('release', 'create'), [])


if __name__ == '__main__':
    unittest.main()
