"""関門（release-gate.py）の決まった例（設計 R7 v2 §2.2、P1・P5・P6・P7）。性質は test_release_gate_properties.py。"""
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

GITHUB = Path(__file__).resolve().parent
ROOT = GITHUB.parent
SPEC = importlib.util.spec_from_file_location('release_gate', GITHUB / 'release-gate.py')
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)

REPOSITORY = 'j5ik2o/event-store-adapter-go'
SHA = 'a' * 40
V5 = 'github.com/j5ik2o/event-store-adapter-go/v5'
GO_MOD = f'module {V5}\n\ngo 1.26.0\n\ntoolchain go1.27.3\n'.encode()
TAGS = {'v1.0.197': 'c' * 40, 'v5.0.0': 'd' * 40, 'v5.1.0': 'b' * 40}
PROXY = ('v5.1.0', 'v5.0.2', 'v5.0.0', 'v5.0.1')


def pull(sha=SHA, ref='release/v5.2.0', repo=REPOSITORY, merged=True, base='main', number=1,
         before='5.1.0\n', after='5.2.0\n', files=('version',)):
    return {
        'number': number, 'merged_at': '2026-11-29T00:00:00Z' if merged else None, 'merge_commit_sha': sha,
        'base': {'ref': base}, 'head': {'ref': ref, 'sha': 'f' * 40, 'repo': {'full_name': repo} if repo else None},
        'whole_diff': {'files': list(files), 'before': before, 'after': after},
    }


def candidate(parent='5.1.0\n', current='5.2.0\n', changed=('version',), pulls=None, tags=None, on_main=True,
              go_mod=GO_MOD, proxy=PROXY, parents=1):
    return gate.Candidate(REPOSITORY, SHA, parent, current, tuple(changed),
                          tuple([pull()] if pulls is None else pulls), dict(TAGS if tags is None else tags),
                          on_main, go_mod, tuple(proxy), parents)


class VersionFileTest(unittest.TestCase):
    """P1：中身はちょうど X.Y.Z\\n。"""

    def test_the_version_file_on_disk_is_accepted(self):
        text = (ROOT / 'version').read_text()
        self.assertEqual(gate.version_text(gate.read_version_text(text)), text)

    def test_accepted(self):
        for text, version in (('5.1.0\n', '5.1.0'), ('0.0.0\n', '0.0.0'), ('10.20.30\n', '10.20.30'),
                              ('6.0.0-rc.1\n', '6.0.0-rc.1')):
            with self.subTest(text=text):
                self.assertEqual(gate.read_version_text(text), version)

    def test_refused(self):
        for text in ('5.2.0', '5.2.0\r\n', '﻿5.2.0\n', '5.2.0\n\n', ' 5.2.0\n', '5.2.0 \n', 'v5.2.0\n',
                     '05.2.0\n', '５.2.0\n', '5.٢.0\n', '5.2.0+b\n', '5.2\n', '', '\n', '5.2.0\n5.2.1\n'):
            with self.subTest(text=text):
                with self.assertRaises(gate.GateError):
                    gate.read_version_text(text)

    def test_set_version_writes_only_release_versions(self):
        self.assertEqual(gate.version_text('5.2.0'), '5.2.0\n')
        for version in ('5.2.0-rc.1', 'v5.2.0', '5.2', '5.2.0\n'):
            with self.subTest(version=version):
                with self.assertRaises(gate.GateError):
                    gate.version_text(version)


class ModulePathTest(unittest.TestCase):
    """P6・N4：1行の形だけを受け付ける。Go（go mod edit -json）では通る形も、ここでは拒否する（閉じる側）。"""

    def test_the_go_mod_on_disk_is_accepted(self):
        path = gate.module_path((ROOT / 'go.mod').read_bytes())
        self.assertTrue(path.startswith(gate.MODULE_ROOT))

    def test_accepted(self):
        for data in (GO_MOD, f'module {V5}\n'.encode(), f'module {V5}'.encode(),
                     f'// Deprecated: no\n\nmodule {V5}\n'.encode(), f'\n\nmodule {V5}\ngo 1.26.0\n'.encode()):
            with self.subTest(data=data):
                self.assertEqual(gate.module_path(data), V5)

    def test_refused(self):
        cases = {
            'block': f'module (\n\t{V5}\n)\n',
            'go line first': f'go 1.26.0\n\nmodule {V5}\n',
            'crlf': f'module {V5}\r\ngo 1.26.0\r\n',
            'tab': f'module\t{V5}\n',
            'two spaces': f'module  {V5}\n',
            'trailing space': f'module {V5} \n',
            'trailing comment': f'module {V5} // the module\n',
            'double slash': f'module {V5}//x\n',
            'quoted': f'module "{V5}"\n',
            'quoted escape': 'module "github.com/j5ik2o/event-store-adapter-go/\\v5"\n',
            'bom': f'﻿module {V5}\n',
            'non-ascii comment first': f'// モジュール\nmodule {V5}\n',
            'carriage return in a comment': f'// a\rmodule x\nmodule {V5}\n',
            'second module line': f'module {V5}\n\nmodule {V5}\n',
            'module directive later': f'module {V5}\ngo 1.26.0\nmodule(x)\n',
            'indented': f' module {V5}\n',
            'no module': 'go 1.26.0\n',
            'empty': '',
            'only comments': '// x\n',
            'leading slash': 'module /github.com/x\n',
        }
        for label, text in cases.items():
            with self.subTest(label):
                with self.assertRaises(gate.GateError):
                    gate.module_path(text.encode('utf-8'))

    def test_line_separators_other_than_newline_do_not_split(self):
        """Go は \\n だけで行を切る。U+2028・単独の \\r で切ると、コメントの続きを module 行と読みうる（N4）。"""
        for separator in (' ', '\r', '\x0b', '\x0c', '\x85'):
            with self.subTest(separator=repr(separator)):
                with self.assertRaises(gate.GateError):
                    gate.module_path(f'// note{separator}module {V5}\n'.encode('utf-8'))

    def test_major_and_module_path_match_exactly(self):
        for version, path in (('0.1.0', gate.MODULE_ROOT), ('1.0.198', gate.MODULE_ROOT),
                              ('2.0.0', gate.MODULE_ROOT + '/v2'), ('5.2.0', V5), ('10.0.0', gate.MODULE_ROOT + '/v10')):
            with self.subTest(version=version):
                self.assertEqual(gate.check_module(version, path), path)
        for version, path in (('5.2.0', gate.MODULE_ROOT), ('6.0.0', V5), ('1.0.0', V5), ('2.0.0', gate.MODULE_ROOT),
                              ('5.2.0', 'github.com/j5ik2o/event-store-adapter-go-x/v5'),
                              ('5.2.0', 'github.com/j5ik2o/event-store-adapter-go/sub/v5'),
                              ('5.2.0', 'github.com/j5ik2o/event-store-adapter-go/v05'),
                              ('5.2.0', V5 + '/x'), ('10.0.0', gate.MODULE_ROOT + '/v1')):
            with self.subTest(version=version, path=path):
                with self.assertRaises(gate.GateError):
                    gate.check_module(version, path)


class ProxyListTest(unittest.TestCase):
    def test_read(self):
        self.assertEqual(gate.read_proxy_list(''), ())
        self.assertEqual(gate.read_proxy_list('v5.1.0\nv5.2.0-rc.1\n'), ('v5.1.0', 'v5.2.0-rc.1'))
        for text in ('v5.1.0', 'v5.1.0\n\n', 'v5.1.0\r\n', '5.1.0\n', 'v5.1.0+incompatible\n', 'v5.01.0\n'):
            with self.subTest(text=text):
                with self.assertRaises(gate.GateError):
                    gate.read_proxy_list(text)


class GateTest(unittest.TestCase):
    def test_a_version_pull_request_is_tagged(self):
        self.assertEqual(gate.check_candidate(candidate()), ('v5.2.0', 'new', V5))

    def test_nothing_to_release(self):
        for label, value in (('no parent version', candidate(parent=None)),
                             ('unchanged', candidate(parent='5.2.0\n')),
                             ('pre-release', candidate(current='5.2.0-rc.1\n'))):
            with self.subTest(label):
                self.assertIsNone(gate.check_candidate(value))

    def test_refused(self):
        cases = {
            '1 not on main': candidate(on_main=False),
            '1 merge commit': candidate(parents=2),
            '2 other files': candidate(changed=('version', 'go.mod')),
            '2 no newline': candidate(current='5.2.0'),
            '2 crlf': candidate(current='5.2.0\r\n'),
            '3 lower': candidate(parent='5.3.0\n', current='5.2.0\n',
                                 pulls=[pull(before='5.3.0\n')]),
            '4 no pull request': candidate(pulls=[]),
            '4 fork': candidate(pulls=[pull(repo='someone/event-store-adapter-go')]),
            '4 deleted fork': candidate(pulls=[pull(repo=None)]),
            '4 other branch': candidate(pulls=[pull(ref='feature/x')]),
            '4 not merged': candidate(pulls=[pull(merged=False)]),
            '4 other base': candidate(pulls=[pull(base='develop')]),
            '4 two pull requests': candidate(pulls=[pull(), pull(number=2)]),
            '4 whole diff touches more': candidate(pulls=[pull(files=('go.mod', 'version'))]),
            '4 whole diff from the same version': candidate(pulls=[pull(before='5.2.0\n')]),
            '4 no whole diff': candidate(pulls=[{**pull(), 'whole_diff': None}]),
            '6 go.mod is /v6': candidate(go_mod=GO_MOD.replace(b'/v5', b'/v6')),
            '6 major 6 with /v5': candidate(parent='5.1.0\n', current='6.0.0\n',
                                            pulls=[pull(ref='release/v6.0.0', after='6.0.0\n')]),
            '6 no go.mod': candidate(go_mod=None),
            '6 go.mod in a block': candidate(go_mod=f'module (\n\t{V5}\n)\n'.encode()),
            '7 tag on another commit': candidate(tags={**TAGS, 'v5.2.0': 'e' * 40}),
            '5 lower than a remote tag': candidate(tags={**TAGS, 'v5.3.0': 'e' * 40}),
            '5 lower than the proxy list (tag deleted)': candidate(proxy=PROXY + ('v5.3.0',)),
            '8 listed by the proxy': candidate(proxy=PROXY + ('v5.2.0',)),
        }
        for label, value in cases.items():
            with self.subTest(label):
                with self.assertRaises(gate.GateError):
                    gate.check_candidate(value)

    def test_pre_releases_do_not_count_as_the_latest(self):
        self.assertEqual(gate.check_candidate(candidate(tags={**TAGS, 'v5.3.0-rc.1': 'e' * 40},
                                                        proxy=PROXY + ('v5.3.0-rc.1', 'v5.2.0-rc.1'))),
                         ('v5.2.0', 'new', V5))

    def test_exists_resumes_and_skips_the_latest_and_the_proxy(self):
        """打ち済み（push のあとで落ちた、全体の再実行）は exists。後から新しい版が出ても、確認とリリースを続ける。"""
        tags = {**TAGS, 'v5.2.0': SHA, 'v5.3.0': 'e' * 40}
        self.assertEqual(gate.check_candidate(candidate(tags=tags, proxy=PROXY + ('v5.2.0', 'v5.3.0'))),
                         ('v5.2.0', 'exists', V5))

    def test_exists_still_checks_the_pull_request_and_the_module(self):
        tags = {**TAGS, 'v5.2.0': SHA}
        for label, value in (('fork', candidate(tags=tags, pulls=[pull(repo='x/y')])),
                             ('module', candidate(tags=tags, go_mod=GO_MOD.replace(b'/v5', b'/v6'))),
                             ('two files', candidate(tags=tags, changed=('version', 'x')))):
            with self.subTest(label):
                with self.assertRaises(gate.GateError):
                    gate.check_candidate(value)

    def test_first_version_of_a_new_major(self):
        go_mod = GO_MOD.replace(b'/v5', b'/v6')
        value = candidate(parent='5.1.0\n', current='6.0.0\n', go_mod=go_mod, proxy=(),
                          pulls=[pull(ref='release/v6.0.0', after='6.0.0\n')])
        self.assertEqual(gate.check_candidate(value), ('v6.0.0', 'new', 'github.com/j5ik2o/event-store-adapter-go/v6'))


class ConfirmTagGateTest(unittest.TestCase):
    def test_resolve_tag_accepts_existing_release_tag(self):
        tags = {**TAGS, 'v5.2.0': SHA}
        self.assertEqual(gate.resolve_tag('v5.2.0', tags), SHA)

    def test_resolve_tag_refuses_bad_format_and_missing_tag(self):
        tags = {**TAGS, 'v5.2.0': SHA}
        for bad in ('', '5.2.0', 'v5.2', 'v5.2.0-rc.1', 'v05.2.0', 'v5.2.0+meta', 'v5.2.0 ', '-v5.2.0', 'v5.9.9'):
            with self.subTest(tag=bad):
                with self.assertRaises(gate.GateError):
                    gate.resolve_tag(bad, tags)

    def test_confirm_tag_accepts_existing_approved_tag_even_when_newer_versions_exist(self):
        tags = {**TAGS, 'v5.2.0': SHA, 'v5.3.0': 'e' * 40}
        value = candidate(tags=tags, proxy=PROXY + ('v5.2.0', 'v5.3.0'))
        self.assertEqual(gate.check_confirm_tag(value, 'v5.2.0'), ('v5.2.0', 'exists', V5))

    def test_confirm_tag_refuses_invalid_states(self):
        tags = {**TAGS, 'v5.2.0': SHA}
        cases = {
            'bad tag format': (candidate(tags=tags), '5.2.0'),
            'pre-release tag': (candidate(tags=tags), 'v5.2.0-rc.1'),
            'no parent version': (candidate(parent=None, tags=tags), 'v5.2.0'),
            'no current version': (candidate(current=None, tags=tags), 'v5.2.0'),
            'pre-release version file': (candidate(current='5.2.0-rc.1\n', tags=tags), 'v5.2.0'),
            'unchanged version': (candidate(parent='5.2.0\n', current='5.2.0\n', tags=tags), 'v5.2.0'),
            'expected tag mismatch': (candidate(tags={**tags, 'v5.9.9': SHA}), 'v5.9.9'),
            'not on main': (candidate(on_main=False, tags=tags), 'v5.2.0'),
            'merge commit': (candidate(parents=2, tags=tags), 'v5.2.0'),
            'extra changed files': (candidate(changed=('version', 'README.md'), tags=tags), 'v5.2.0'),
            'no pull request': (candidate(pulls=[], tags=tags), 'v5.2.0'),
            'fork pull request': (candidate(pulls=[pull(repo='someone/event-store-adapter-go')], tags=tags), 'v5.2.0'),
            'wrong branch': (candidate(pulls=[pull(ref='feature/x')], tags=tags), 'v5.2.0'),
            'whole diff extra file': (candidate(pulls=[pull(files=('version', 'go.mod'))], tags=tags), 'v5.2.0'),
            'wrong module path': (candidate(go_mod=GO_MOD.replace(b'/v5', b'/v6'), tags=tags), 'v5.2.0'),
            'tag missing on origin': (candidate(tags=TAGS), 'v5.2.0'),
            'tag on another commit': (candidate(tags={**TAGS, 'v5.2.0': 'e' * 40}), 'v5.2.0'),
        }
        for label, (value, expected) in cases.items():
            with self.subTest(label):
                with self.assertRaises(gate.GateError):
                    gate.check_confirm_tag(value, expected)


class CheckNextTest(unittest.TestCase):
    def test_accepted(self):
        self.assertEqual(gate.check_next('5.2.0', '5.1.0\n', GO_MOD, TAGS, PROXY), '5.2.0')

    def test_refused(self):
        cases = {
            'not greater than the file': ('5.1.0', '5.1.0\n', GO_MOD, TAGS, PROXY),
            'pre-release': ('5.2.0-rc.1', '5.1.0\n', GO_MOD, TAGS, PROXY),
            'major does not match go.mod': ('6.0.0', '5.1.0\n', GO_MOD, TAGS, PROXY),
            'tag exists': ('5.2.0', '5.1.0\n', GO_MOD, {**TAGS, 'v5.2.0': SHA}, PROXY),
            'lower than a tag': ('5.2.0', '5.1.0\n', GO_MOD, {**TAGS, 'v5.3.0': SHA}, PROXY),
            'lower than the proxy (tag deleted)': ('5.2.0', '5.1.0\n', GO_MOD, TAGS, PROXY + ('v5.3.0',)),
            'listed by the proxy': ('5.2.0', '5.1.0\n', GO_MOD, TAGS, PROXY + ('v5.2.0',)),
            'bad version file': ('5.2.0', '5.1.0', GO_MOD, TAGS, PROXY),
            'bad go.mod': ('5.2.0', '5.1.0\n', b'module (\n)\n', TAGS, PROXY),
        }
        for label, args in cases.items():
            with self.subTest(label):
                with self.assertRaises(gate.GateError):
                    gate.check_next(*args)


class CommandLineTest(unittest.TestCase):
    def run_gate(self, *args, stdin=''):
        return subprocess.run([sys.executable, str(GITHUB / 'release-gate.py'), *args], input=stdin,
                              capture_output=True, text=True)

    def write(self, directory, name, data):
        path = Path(directory) / name
        path.write_bytes(data if isinstance(data, bytes) else data.encode())
        return str(path)

    def check_args(self, directory, tags='', proxy='v5.1.0\n'):
        w = lambda name, data: self.write(directory, name, data)
        return ['check', '--mode', 'tag', '--repository', REPOSITORY, '--sha', SHA, '--on-main', 'true',
                '--parents', w('parents', '1\n'), '--parent-version', w('parent-version', '5.1.0\n'),
                '--version-file', w('version', '5.2.0\n'), '--changed-files', w('changed', 'version\n'),
                '--pulls', w('pulls.json', json.dumps([pull()])),
                '--remote-tags', w('remote-tags', tags or f'{"b" * 40}\trefs/tags/v5.1.0\n'),
                '--go-mod', w('go-mod', GO_MOD), '--proxy-list', w('proxy-list', proxy)]

    def test_check_writes_the_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_gate(*self.check_args(directory))
        self.assertEqual((result.returncode, result.stdout), (0, f'tag=v5.2.0\nstate=new\nmodule={V5}\n'))

    def test_check_reads_annotated_tags(self):
        tags = f'{"9" * 40}\trefs/tags/v5.2.0\n{SHA}\trefs/tags/v5.2.0^{{}}\n'
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_gate(*self.check_args(directory, tags=tags))
        self.assertEqual((result.returncode, result.stdout), (0, f'tag=v5.2.0\nstate=exists\nmodule={V5}\n'))

    def test_resolve_tag_and_confirm_tag_cli(self):
        tags = f'{"9" * 40}\trefs/tags/v5.2.0\n{SHA}\trefs/tags/v5.2.0^{{}}\n'
        with tempfile.TemporaryDirectory() as directory:
            remote_path = self.write(directory, 'remote-tags', tags)
            resolved = self.run_gate('resolve-tag', '--remote-tags', remote_path, '--', 'v5.2.0')
            self.assertEqual((resolved.returncode, resolved.stdout), (0, f'{SHA}\n'))
            missing = self.run_gate('resolve-tag', '--remote-tags', remote_path, '--', 'v5.9.9')
            self.assertEqual(missing.returncode, 1)
            self.assertIn('::error::', missing.stderr)
            dash = self.run_gate('resolve-tag', '--remote-tags', remote_path, '--', '-v5.2.0')
            self.assertEqual(dash.returncode, 1)
            self.assertIn('::error::', dash.stderr)

            args = self.check_args(directory, tags=tags)
            args[args.index('tag')] = 'confirm-tag'
            ok = self.run_gate(*args, '--expected-tag=v5.2.0')
            self.assertEqual((ok.returncode, ok.stdout), (0, f'tag=v5.2.0\nstate=exists\nmodule={V5}\n'))
            mismatch = self.run_gate(*args, '--expected-tag=v5.9.9')
            self.assertEqual(mismatch.returncode, 1)
            self.assertIn('::error::', mismatch.stderr)
            no_expected = self.run_gate(*args)
            self.assertEqual(no_expected.returncode, 1)
            self.assertIn('::error::', no_expected.stderr)

    def test_check_fails_with_an_error(self):
        with tempfile.TemporaryDirectory() as directory:
            result = self.run_gate(*self.check_args(directory, proxy='v5.1.0\nv5.2.0\n'))
        self.assertEqual((result.returncode, result.stdout), (1, ''))
        self.assertIn('::error::', result.stderr)

    def test_missing_go_mod_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            args = self.check_args(directory)
            Path(args[args.index('--go-mod') + 1]).unlink()
            result = self.run_gate(*args)
        self.assertEqual(result.returncode, 1)

    def test_module_path_and_versions(self):
        self.assertEqual(self.run_gate('module-path', '--file', str(ROOT / 'go.mod')).returncode, 0)
        self.assertEqual(self.run_gate('latest-tag', stdin='v1.0.197\nv5.1.0\nv5.2.0-rc.1\nv10.0.0x\n').stdout,
                         'v5.1.0\n')
        with tempfile.TemporaryDirectory() as directory:
            path = self.write(directory, 'version', '5.1.0\n')
            self.assertEqual(self.run_gate('set-version', '5.2.0', '--file', path).returncode, 0)
            self.assertEqual(Path(path).read_bytes(), b'5.2.0\n')
            self.assertEqual(self.run_gate('read-version', '--file', path).stdout, '5.2.0\n')
            self.assertEqual(self.run_gate('set-version', '5.3.0-rc.1', '--file', path).returncode, 1)
            self.assertEqual(Path(path).read_bytes(), b'5.2.0\n')


if __name__ == '__main__':
    unittest.main()
