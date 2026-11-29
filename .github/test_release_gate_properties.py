"""関門の性質を Hypothesis で確かめる（設計 R7 v2 §4.2 の P1〜P7。除外は付けない）。

照合の相手は関門の関数ではなく、この中で別に書いた参照の判定と、semver のライブラリにする。
"""
import importlib.util
import unittest
from pathlib import Path

import semver
from hypothesis import example, given, settings
from hypothesis import strategies as st

GITHUB = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location('release_gate', GITHUB / 'release-gate.py')
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)

REPOSITORY = 'j5ik2o/event-store-adapter-go'
ROOT = 'github.com/j5ik2o/event-store-adapter-go'
SHA = 'a' * 40
OTHER = 'b' * 40
SETTINGS = settings(max_examples=400, deadline=None, database=None)

identifiers = st.one_of(st.integers(0, 30).map(str), st.sampled_from(['rc', 'alpha', '0a', 'a-b', '01', '']))
generated_versions = st.builds(
    lambda major, minor, patch, pre, build: f'{major}.{minor}.{patch}' + (pre and '-' + pre) + (build and '+' + build),
    st.integers(0, 12), st.integers(0, 12), st.integers(0, 12),
    st.one_of(st.just(''), st.lists(identifiers, min_size=1, max_size=3).map('.'.join)),
    st.sampled_from(['', '', '', 'build.1']))
versions = st.one_of(generated_versions,
                     st.sampled_from(['05.2.0', '5.2', '5.2.0.0', 'v5.2.0', '５.２.０', '5.٢.0', '5.2.0-', '']),
                     st.text(alphabet='0123456789.-+aZv', max_size=12))
release_versions = st.builds(lambda *parts: '.'.join(map(str, parts)),
                             st.integers(0, 12), st.integers(0, 12), st.integers(0, 12))


def reference_valid(version):
    """semver として正しく、build metadata が無く、数字が ASCII だけ（関門と別に書いた条件）。"""
    return version.isascii() and semver.Version.is_valid(version) and '+' not in version


def key(version):
    return semver.Version.parse(version)


def reference_module(version):
    number = int(version.split('.')[0])
    return ROOT if number < 2 else f'{ROOT}/v{number}'


class VersionFileProperties(unittest.TestCase):
    """P1：版のファイルは、ちょうど X.Y.Z[-pre]\\n。"""

    @SETTINGS
    @given(versions, st.sampled_from(['\n', '', '\r\n', '\n\n', ' \n', '\t\n']), st.sampled_from(['', ' ', '﻿']))
    @example('5.2.0', '\n', '')
    def test_read(self, version, end, head):
        text = head + version + end
        expected = version if head == '' and end == '\n' and reference_valid(version) else None
        try:
            got = gate.read_version_text(text)
        except gate.GateError:
            got = None
        self.assertEqual(got, expected)

    @SETTINGS
    @given(versions)
    def test_set_version_round_trips_only_release_versions(self, version):
        release = reference_valid(version) and '-' not in version
        try:
            text = gate.version_text(version)
        except gate.GateError:
            self.assertFalse(release)
            return
        self.assertTrue(release)
        self.assertEqual(text, version + '\n')
        self.assertEqual(gate.read_version_text(text), version)


class ModulePathProperties(unittest.TestCase):
    """P6：major とモジュールの道筋は、規則の完全一致のときだけ通る。"""

    paths = st.one_of(
        st.builds(lambda n: f'{ROOT}/v{n}', st.integers(0, 12)),
        st.just(ROOT),
        st.sampled_from([f'{ROOT}-x/v5', f'{ROOT}/sub/v5', f'{ROOT}/v05', f'{ROOT}/v5/x', f'{ROOT}/V5',
                         'github.com/j5ik2o/event-store-adapter/v5', f'{ROOT}/v5/', f'x/{ROOT}/v5']))

    @SETTINGS
    @given(release_versions, paths)
    @example('5.2.0', f'{ROOT}/v5')
    @example('1.0.0', ROOT)
    @example('10.0.0', f'{ROOT}/v10')
    def test_check_module(self, version, path):
        try:
            gate.check_module(version, path)
            passed = True
        except gate.GateError:
            passed = False
        self.assertEqual(passed, path == reference_module(version))

    @SETTINGS
    @given(st.lists(st.sampled_from(['', '// c', '//', 'go 1.26.0', ' ', '\t']), max_size=3),
           st.sampled_from([' ', '  ', '\t']), paths, st.sampled_from(['', ' ', ' // c', '\r', '//x']),
           st.sampled_from(['\n', '', '\ngo 1.26.0\n', '\nmodule x\n']))
    def test_module_path_reads_only_the_plain_line(self, head, separator, path, tail, rest):
        text = ''.join(line + '\n' for line in head) + f'module{separator}{path}{tail}{rest}'
        plain = (all(line == '' or line.startswith('//') for line in head) and separator == ' ' and tail == ''
                 and 'module' not in rest and path.isascii() and not path.endswith('/') and '//' not in path)
        try:
            got = gate.module_path(text.encode())
        except gate.GateError:
            got = None
        self.assertEqual(got, path if plain else None)


# ---------------------------------------------------------------- 関門の判定（P2〜P5）

@st.composite
def candidates(draw):
    """通る候補を作り、条件を崩す印（broken）をランダムに付ける。参照の判定はこの中で別に書く。"""
    before = draw(st.sampled_from(['5.1.0', '5.1.3', '5.0.0', '5.2.0-rc.1']))
    after = draw(st.sampled_from(['5.2.0', '5.1.4', '5.3.0', '6.0.0', '5.1.0', '5.2.0-rc.2']))
    module_major = draw(st.sampled_from([5, 5, 5, 6, 1]))
    module = ROOT if module_major < 2 else f'{ROOT}/v{module_major}'
    tag_versions = draw(st.lists(st.sampled_from(['5.0.0', '5.1.0', '5.1.3', '5.2.0', '5.3.0', '5.4.0-rc.1', '1.0.197']),
                                 max_size=4, unique=True))
    tags = {f'v{v}': draw(st.sampled_from([OTHER, SHA])) for v in tag_versions}
    proxy = tuple(draw(st.lists(st.sampled_from(['v5.0.0', 'v5.1.0', 'v5.2.0', 'v5.3.0', 'v5.4.0-rc.1', 'v5.2.0-rc.1']),
                                max_size=4, unique=True)))
    changed = draw(st.sampled_from([('version',), ('version',), ('version', 'go.mod'), ('go.mod',)]))
    on_main = draw(st.sampled_from([True, True, False]))
    parents = draw(st.sampled_from([1, 1, 2]))
    ref = draw(st.sampled_from([f'release/v{after}', f'release/v{after}', 'release/v9.9.9', 'main']))
    repo = draw(st.sampled_from([REPOSITORY, REPOSITORY, 'x/event-store-adapter-go']))
    whole_files = draw(st.sampled_from([['version'], ['version'], ['version', 'x.go']]))
    whole_before = draw(st.sampled_from([before, before, after]))
    pulls = () if draw(st.integers(0, 9)) == 0 else (
        {'number': 1, 'merged_at': 'x', 'merge_commit_sha': SHA, 'base': {'ref': 'main'},
         'head': {'ref': ref, 'sha': 'f' * 40, 'repo': {'full_name': repo}},
         'whole_diff': {'files': whole_files, 'before': whole_before + '\n', 'after': after + '\n'}},)
    value = gate.Candidate(REPOSITORY, SHA, before + '\n', after + '\n', changed, pulls, tags, on_main,
                           f'module {module}\n\ngo 1.26.0\n'.encode(), proxy, parents)
    return value, dict(before=before, after=after, module=module, tags=tags, proxy=proxy, changed=changed,
                       on_main=on_main, parents=parents, ref=ref, repo=repo, whole_files=whole_files,
                       whole_before=whole_before, pulls=pulls)


def reference(f):
    """関門の判定を、設計 §2.2 の条件 1〜8 のまま別に書いたもの。None・('new'|'exists', module)・'error'。"""
    before, after = f['before'], f['after']
    if '-' in after or before == after:
        return None
    tag = f'v{after}'
    approved = (f['on_main'] and f['parents'] == 1 and f['changed'] == ('version',) and key(after) > key(before)
                and len(f['pulls']) == 1 and f['ref'] == f'release/v{after}' and f['repo'] == REPOSITORY
                and f['whole_files'] == ['version'] and f['whole_before'] != after
                and f['module'] == reference_module(after))
    if not approved:
        return 'error'
    remote = f['tags'].get(tag)
    if remote == SHA:
        return ('exists', f['module'])
    if remote is not None:
        return 'error'
    stable = [n[1:] for n in list(f['tags']) + list(f['proxy']) if n != tag and '-' not in n]
    if stable and key(after) <= max(map(key, stable)):
        return 'error'
    if tag in f['proxy']:
        return 'error'
    return ('new', f['module'])


def run(value):
    try:
        result = gate.check_candidate(value)
    except gate.GateError:
        return 'error'
    return None if result is None else (result[1], result[2])


class GateProperties(unittest.TestCase):
    @SETTINGS
    @given(candidates())
    def test_the_gate_agrees_with_the_reference(self, drawn):
        """P2：関門の判定は、条件をそのまま書いた参照の判定と一致する。"""
        value, facts = drawn
        self.assertEqual(run(value), reference(facts))

    @SETTINGS
    @given(candidates())
    def test_a_passed_version_is_greater_than_everything(self, drawn):
        """P4：新しく打つ版は、親の版・最大の正式版のタグ・プロキシの一覧の最大の正式版より常に大きい。"""
        value, facts = drawn
        if run(value) != ('new', facts['module']):
            return
        after = key(facts['after'])
        self.assertGreater(after, key(facts['before']))
        for name in list(facts['tags']) + list(facts['proxy']):
            if '-' not in name:
                self.assertGreater(after, key(name[1:]))
        self.assertNotIn(f'v{facts["after"]}', facts['proxy'])

    @SETTINGS
    @given(candidates())
    def test_idempotent(self, drawn):
        """P5：同じ候補で2回流すと同じ。打ったあと（同じコミットのタグ）は exists、別のコミットなら拒否。"""
        value, facts = drawn
        first = run(value)
        self.assertEqual(first, run(value))
        if first and first != 'error' and first[0] == 'new':
            tag = f'v{facts["after"]}'
            tagged = gate.Candidate(**{**value.__dict__, 'tags': {**value.tags, tag: SHA},
                                       'proxy_list': value.proxy_list + (tag,)})
            self.assertEqual(run(tagged), ('exists', facts['module']))
            other = gate.Candidate(**{**value.__dict__, 'tags': {**value.tags, tag: OTHER}})
            self.assertEqual(run(other), 'error')


class BreakOneProperties(unittest.TestCase):
    """P3：通る候補から条件を1つだけ崩すと、必ず拒否になる。"""

    base = gate.Candidate(
        REPOSITORY, SHA, '5.1.0\n', '5.2.0\n', ('version',),
        ({'number': 1, 'merged_at': 'x', 'merge_commit_sha': SHA, 'base': {'ref': 'main'},
          'head': {'ref': 'release/v5.2.0', 'sha': 'f' * 40, 'repo': {'full_name': REPOSITORY}},
          'whole_diff': {'files': ['version'], 'before': '5.1.0\n', 'after': '5.2.0\n'}},),
        {'v5.1.0': OTHER}, True, f'module {ROOT}/v5\n'.encode(), ('v5.1.0',), 1)

    def breaks(self):
        b = self.base
        pull = b.pulls[0]
        with_pull = lambda **change: (dict(pull, **change),)
        return {
            '1 on main': dict(on_main=False),
            '1 parents': dict(parents=2),
            '2 changed files': dict(changed_files=('version', 'go.mod')),
            '2 bytes': dict(current='5.2.0\r\n'),
            '3 greater': dict(parent='5.3.0\n', pulls=with_pull(whole_diff={**pull['whole_diff'], 'before': '5.3.0\n'})),
            '4 branch': dict(pulls=with_pull(head={**pull['head'], 'ref': 'release/v5.2.1'})),
            '4 repository': dict(pulls=with_pull(head={**pull['head'], 'repo': {'full_name': 'x/y'}})),
            '4 merged': dict(pulls=with_pull(merged_at=None)),
            '4 merge commit': dict(pulls=with_pull(merge_commit_sha=OTHER)),
            '4 whole diff': dict(pulls=with_pull(whole_diff={**pull['whole_diff'], 'files': ['version', 'x']})),
            '4 none': dict(pulls=()),
            '5 tag': dict(tags={'v5.1.0': OTHER, 'v5.2.1': OTHER}),
            '5 proxy': dict(proxy_list=('v5.1.0', 'v5.2.1')),
            '6 module': dict(go_mod=f'module {ROOT}/v6\n'.encode()),
            '7 collision': dict(tags={'v5.1.0': OTHER, 'v5.2.0': OTHER}),
            '8 proxy lists it': dict(proxy_list=('v5.1.0', 'v5.2.0')),
        }

    def test_each_break_is_refused(self):
        self.assertEqual(run(self.base), ('new', f'{ROOT}/v5'))
        for label, change in self.breaks().items():
            with self.subTest(label):
                self.assertEqual(run(gate.Candidate(**{**self.base.__dict__, **change})), 'error')


if __name__ == '__main__':
    unittest.main()
