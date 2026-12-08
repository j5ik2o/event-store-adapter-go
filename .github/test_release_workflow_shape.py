"""公開の経路のワークフローの形（設計 R7 v2 §4.2 の形のテスト、L1・L2・L5、再レビュー N1）。"""
import re
import unittest
from pathlib import Path

GITHUB = Path(__file__).resolve().parent
WORKFLOWS = GITHUB / 'workflows'
RELEASE = (WORKFLOWS / 'release.yml').read_text()
CI = (WORKFLOWS / 'ci.yml').read_text()
PAT = 'secrets.PERSONAL_ACCESS_TOKEN'


def job(workflow, name):
    start = workflow.index('\n  ' + name + ':\n')
    end = re.search(r'\n  [a-z-]+:\n', workflow[start + 1:])
    return workflow[start:start + 1 + end.start()] if end else workflow[start:]


def job_names(workflow):
    body = workflow.split('\njobs:\n', 1)[1]
    return re.findall(r'^  ([a-z-]+):$', body, re.MULTILINE)


def steps(workflow, job_name):
    body = job(workflow, job_name)
    body = body[body.index('\n    steps:\n'):]
    return ['\n      - ' + part for part in body.split('\n      - ')[1:]]


def step(workflow, job_name, name):
    found = [text for text in steps(workflow, job_name) if f'name: {name}\n' in text]
    if len(found) != 1:
        raise AssertionError(f'{job_name} has {len(found)} steps named {name!r}')
    return found[0]


def triggers(workflow):
    """`on:` の値（同じ行のスカラー・流れの形と、次の行頭のキーまでの塊）。"""
    match = re.search(r'^(?:on|"on"|\'on\'):(.*?)(?=^\S)', workflow, re.MULTILINE | re.DOTALL)
    return match.group(1) if match else ''


def trigger_events(workflow):
    """`on:` のイベント名。スカラー（on: release）、流れの配列（on: [push, release]）、塊の配列（- release）、
    塊の写像（release: …）のどれでも読む（#503 の CodeRabbit の指摘）。"""
    on = triggers(workflow)
    first, _, rest = on.partition('\n')
    events = set(re.findall(r'[A-Za-z_]+', first.split('#', 1)[0]))
    events |= set(re.findall(r'(?m)^  (?:- )?([A-Za-z_]+)\s*:?\s*(?:#.*)?$', rest))
    return events


class ReleaseWorkflowShapeTest(unittest.TestCase):
    def test_jobs(self):
        self.assertEqual(job_names(RELEASE), ['version-pr', 'tag', 'confirm', 'github-release'])

    def test_no_direct_push_to_main(self):
        """GH006：main は保護されている。版上げは PR にする。"""
        # push 先は、版の枝とタグだけ（引用符つきの refspec も読む。#503 の CodeRabbit の指摘）
        for line in RELEASE.splitlines():
            if 'git push' in line:
                self.assertNotRegex(line, r'\bmain\b', line)
        pushes = re.findall(r'git push origin ("[^"]*"|\S+)', RELEASE)
        self.assertEqual(pushes, ['"HEAD:refs/heads/${BRANCH}"', '"refs/tags/${RELEASE_TAG}"'])
        self.assertNotIn('create-release@', RELEASE)

    def test_permissions(self):
        """L1：先頭は permissions: {}。contents: write は tag と github-release だけ。どちらも PAT を受け取らない。"""
        self.assertRegex(RELEASE, r'(?m)^permissions: \{\}$')
        writers = [name for name in job_names(RELEASE) if 'contents: write' in job(RELEASE, name)]
        self.assertEqual(writers, ['tag', 'github-release'])
        for name in writers:
            self.assertNotIn(PAT, job(RELEASE, name))
        self.assertIn('actions: write', job(RELEASE, 'version-pr'))
        self.assertNotIn('actions: write', job(RELEASE, 'tag') + job(RELEASE, 'confirm') + job(RELEASE, 'github-release'))

    def test_the_pat_is_used_only_for_the_version_branch_and_pull_request(self):
        users = [text.split('\n')[1].strip().removeprefix('- ') for text in steps(RELEASE, 'version-pr') if PAT in text]
        self.assertEqual(users, ['name: Push the version branch', 'name: Open the version pull request'])
        self.assertEqual(RELEASE.count(PAT), 2)

    def test_the_tag_job_runs_only_checkout(self):
        uses = re.findall(r'uses: (\S+)', job(RELEASE, 'tag'))
        self.assertEqual(len(uses), 1)
        self.assertRegex(uses[0], r'^actions/checkout@[0-9a-f]{40}$')
        self.assertIn('persist-credentials: false', job(RELEASE, 'tag'))
        self.assertNotIn('pip install', job(RELEASE, 'tag'))

    def test_the_tag_is_pushed_with_the_job_token(self):
        push = step(RELEASE, 'tag', 'Push the release tag')
        self.assertIn('PUSH_TOKEN: ${{ github.token }}', push)
        self.assertIn("github.event_name == 'push' && steps.trigger.outputs.state == 'new' && env.PUSH_RELEASE_TAG == 'true'", push)
        self.assertIn('git ls-remote origin "refs/tags/${RELEASE_TAG}^{}"', push)

    def test_the_state_is_empty_when_tags_are_not_pushed(self):
        """L5：PUSH_RELEASE_TAG が 'false' なら state は空で、confirm と github-release は動かない。"""
        # 'false' にする PR（公開を止める）も CI を通る（#503 の CodeRabbit の指摘）
        self.assertRegex(RELEASE, r"(?m)^  PUSH_RELEASE_TAG: '(true|false)'$")
        state = step(RELEASE, 'tag', 'Decide whether to confirm the release')
        self.assertIn("env.PUSH_RELEASE_TAG == 'true'", state)
        self.assertIn('state: ${{ steps.state.outputs.state }}', job(RELEASE, 'tag'))
        self.assertIn("if: needs.tag.outputs.state != ''", job(RELEASE, 'confirm'))

    def test_the_tag_job_triggers(self):
        tag = job(RELEASE, 'tag')
        self.assertIn(
            "if: (github.event_name == 'push' || (github.event_name == 'workflow_dispatch' && inputs.confirm_tag != ''))"
            " && github.ref == 'refs/heads/main' && github.repository == 'j5ik2o/event-store-adapter-go'",
            tag,
        )
        self.assertIn('group: release-tag', tag)
        self.assertIn('cancel-in-progress: false', tag)
        self.assertRegex(triggers(RELEASE), r'paths:\n\s+- version\n')
        self.assertIn('confirm_tag:', triggers(RELEASE))
        self.assertIn(
            "if: github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main' && inputs.confirm_tag == ''",
            job(RELEASE, 'version-pr'),
        )

    def test_the_release_follows_the_confirmation(self):
        """I5：確認の前に GitHub のリリースを作らない。タグは needs.tag.outputs.tag から取る。"""
        release = job(RELEASE, 'github-release')
        self.assertIn('needs: [tag, confirm]', release)
        self.assertIn("if: needs.confirm.result == 'success'", release)
        self.assertNotIn('always()', release)
        self.assertNotRegex(release, r'(?m)^    concurrency:')
        self.assertIn('--verify-tag', release)
        self.assertIn('--latest=false', release)
        self.assertEqual(release.count('RELEASE_TAG: ${{ needs.tag.outputs.tag }}'), 2)
        self.assertNotIn('github.ref_name', RELEASE)
        latest = step(RELEASE, 'github-release', 'Mark the greatest release as latest')
        self.assertIn('select(.draft | not)', latest)
        create = step(RELEASE, 'github-release', 'Create the GitHub release')
        self.assertIn("RELEASED=$(gh api --paginate \"repos/${GITHUB_REPOSITORY}/releases\" --jq '.[] | select(.draft | not) | .tag_name')", create)
        self.assertIn('a draft release ${RELEASE_TAG} exists', create)
        self.assertIn('release-gate.py latest-tag', latest)
        # 印を付けたあとに一覧を読み直して確かめる（重なった実行が古い版を Latest に戻さない。#503 の Codex の指摘）
        edit = latest.index('gh release edit "$LATEST_TAG"')
        self.assertIn('if ! CHECKED=$(greatest); then', latest[edit:])
        # 一覧の照会の失敗は、印を付ける前に止まる（$(...) の中では errexit が切れる。#503 の Codex の指摘）
        self.assertIn('|| return 1', latest[:edit])
        self.assertIn('if ! LATEST_TAG=$(greatest); then', latest[:edit])
        self.assertIn('if [[ "$CHECKED" == "$LATEST_TAG" ]]', latest[edit:])

    def test_the_confirmation(self):
        confirm = job(RELEASE, 'confirm')
        self.assertIn('needs: tag', confirm)
        self.assertIn('RELEASE_SHA: ${{ needs.tag.outputs.sha }}', confirm)
        self.assertIn('MODULE: ${{ needs.tag.outputs.module }}', confirm)
        self.assertIn('--interval 300 --attempts 8 --deadline 2520', confirm)
        minutes = int(re.search(r'timeout-minutes: ([0-9]+)', confirm).group(1))
        self.assertGreater(minutes * 60, 2520, 'the deadline of go-proxy.py must come before the job is killed')
        self.assertGreaterEqual(7 * 300, 30 * 60, 'the last attempt starts after the proxy forgets a miss')

    def test_no_major_is_written_as_text(self):
        """M3：道筋は go.mod から読む。/v5 を文字で書かない。"""
        for path in (WORKFLOWS / 'release.yml', GITHUB / 'release-gate.py', GITHUB / 'release-gate-inputs.sh',
                     GITHUB / 'go-proxy.py'):
            with self.subTest(path=path.name):
                self.assertNotRegex(path.read_text(), r'event-store-adapter-go/v[0-9]')

    def test_only_the_list_is_requested_before_the_tag(self):
        """I8：タグの前に、版を名指しする照会をしない。入力集めと version-pr は go-proxy.py list だけを使う。"""
        inputs = (GITHUB / 'release-gate-inputs.sh').read_text()
        before_tag = '\n'.join(line for line in (inputs + job(RELEASE, 'version-pr')).splitlines()
                               if not line.lstrip().startswith('#'))
        self.assertNotRegex(before_tag, r'\.info\b|@v/\S*\.(mod|zip)\b|go-proxy\.py"? confirm|proxy\.golang\.org|curl')
        script = (GITHUB / 'go-proxy.py').read_text()
        listing = script[script.index('def list_versions('):script.index('def confirm(')]
        self.assertEqual(re.findall(r"proxy_url\([^)]*\)", listing), ["proxy_url(args.module, 'list')"])
        self.assertIn('go-proxy.py" list', inputs)
        self.assertIn('go-proxy.py list', job(RELEASE, 'version-pr'))
        self.assertNotIn('go-proxy.py', job(RELEASE, 'tag').split('Push the release tag')[1])


class WorkflowTriggersTest(unittest.TestCase):
    def test_the_trigger_reader(self):
        cases = {
            'on: release\njobs:\n': {'release'},
            'on: [push, create]\njobs:\n': {'push', 'create'},
            'on:\n  - push\n  - release\njobs:\n': {'push', 'release'},
            'on:\n  push:\n    tags:\n      - v*\n  create:\njobs:\n': {'push', 'create'},
            'on:\n  workflow_dispatch:\n    inputs:\n      release:\n        type: string\njobs:\n': {'workflow_dispatch'},
        }
        for text, events in cases.items():
            with self.subTest(text=text):
                self.assertEqual(trigger_events(text), events)

    def test_no_workflow_starts_on_tags_creation_or_releases(self):
        """L2：タグは GITHUB_TOKEN で push し、リリースも GITHUB_TOKEN で作る。どちらもほかのワークフローを起こさない。
        タグやリリースで起きるワークフローを足すなら、PAT にするか、needs で同じ実行につなぐ。"""
        for path in sorted(WORKFLOWS.glob('*.y*ml')):
            with self.subTest(path=path.name):
                text = path.read_text()
                on = triggers(text)
                self.assertTrue(on.strip(), f'{path.name} has no on: block that the test can read')
                self.assertNotRegex(on, r'(?m)^\s+tags(-ignore)?:', f'{path.name} starts on tags')
                self.assertFalse(trigger_events(text) & {'create', 'release'}, f'{path.name} starts on create or release')


class CiShapeTest(unittest.TestCase):
    def test_the_module_path_is_checked_after_setup_go(self):
        """N1：照合は setup-go の後の別の手順で、GOTOOLCHAIN=local、go が無ければ失敗する（飛ばさない）。"""
        names = [text for text in steps(CI, 'release-checks')]
        setup_go = next(i for i, text in enumerate(names) if 'uses: actions/setup-go@' in text)
        check = next(i for i, text in enumerate(names) if 'name: Check that the release gate reads go.mod as Go does' in text)
        unittest_step = next(i for i, text in enumerate(names) if 'unittest discover' in text)
        self.assertLess(setup_go, check)
        text = names[check]
        self.assertIn('GOTOOLCHAIN: local', text)
        self.assertIn('command -v go', text)
        self.assertIn('exit 1', text)
        self.assertIn('go mod edit -json', text)
        self.assertIn('release-gate.py module-path', text)
        self.assertNotIn('go mod edit', names[unittest_step])

    def test_requirements_and_model(self):
        checks = job(CI, 'release-checks')
        self.assertLess(checks.index('pip install -r .github/requirements-release.txt'), checks.index('unittest discover'))
        model = job(CI, 'release-model')
        self.assertIn('run-quint.sh ci', model)
        self.assertIn('@informalsystems/quint@0.32.0', model)
        self.assertIn('fetch-evaluator.sh', model)
        success = job(CI, 'ci-success')
        self.assertIn('release-model', success.split('\n')[5] + success)
        self.assertRegex(success, r'needs: \[[^\]]*release-model')


if __name__ == '__main__':
    unittest.main()
