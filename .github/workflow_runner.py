"""ワークフローのジョブと手順を、書いた順に手元で流す小さな実行器。

j5ik2o/event-store-adapter-rs の .github/tests/workflow_runner.py を手本に、
event-store-adapter-go の .github/workflows/release.yml の形に合わせたもの。

写す GitHub Actions の動き：
- ジョブの if:：needs.* と github.*、状態の関数（always()・cancelled()・success()・failure()）を評価する。
  状態の関数が無ければ needs の全ジョブが success であることを暗黙に求める。
- 手順の if:：式を読んで評価する。状態の関数が無ければ success() && を付ける。
  読める形は、文字列・数・参照（steps・needs・inputs・env・github）、==・!=・>・<・>=・<=・&&・||・!、括弧だけ。
  知らない形は UnknownExpression。文字列の == と != は大文字と小文字を区別しない。
- env: と with: の式：上の参照と secrets.<名前>、runner.temp。
- shell は bash -e {0}（pipefail は無い）。GITHUB_OUTPUT は手順ごとの新しいファイル。
- uses:：actions/checkout@ は飛ばす（作業の clone を前もって作る）。ほかの uses: は UnknownExpression。
"""
import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

SKIPPED_ACTIONS = ('actions/checkout@',)
EXPRESSION = re.compile(r'\$\{\{ ([^}]*) \}\}')
TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>[0-9]+)|(?P<op>==|!=|&&|\|\||>=|<=|>|<|!|\(|\))"
    r"|(?P<ref>[A-Za-z_][A-Za-z0-9_.-]*(?:\(\))?))"
)
DECIMAL = re.compile(r'[+-]?(?:Infinity|(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)')
RADIX = {'0x': (re.compile(r'0[xX][0-9a-fA-F]+'), 16), '0o': (re.compile(r'0[oO][0-7]+'), 8),
         '0b': (re.compile(r'0[bB][01]+'), 2)}
LOOPBACK = '127.0.0.1,localhost'


class UnknownExpression(AssertionError):
    """実行器が写していない式・形。テストを失敗させる。"""


@dataclass
class StepResult:
    id: str
    name: str
    outcome: str
    stdout: str = ''
    stderr: str = ''
    secrets: frozenset = frozenset()


@dataclass
class JobResult:
    steps: list
    outputs: dict

    def outcome(self, step_id):
        return next(step.outcome for step in self.steps if step.id == step_id)

    def step(self, step_id):
        return next(step for step in self.steps if step.id == step_id)

    def ran(self):
        return [step.id or step.name for step in self.steps if step.outcome != 'skipped']

    @property
    def succeeded(self):
        return all(step.outcome != 'failure' for step in self.steps)


def job(workflow, name):
    start = workflow.index('\n  ' + name + ':\n')
    end = re.search(r'\n  [a-z-]+:\n', workflow[start + 1:])
    return workflow[start:start + 1 + end.start()] if end else workflow[start:]


def steps(workflow, job_name):
    body = job(workflow, job_name)
    body = body[body.index('\n    steps:\n'):]
    return ['\n      - ' + part for part in body.split('\n      - ')[1:]]


def outputs(path):
    return dict(line.split('=', 1) for line in Path(path).read_text().splitlines() if line)


def parse_step(text):
    """手順の文字列から、名前、id、if:、uses:、env、with、run の本文を読む。"""
    def scalar(key):
        match = re.search(r'\n(?:      - |        )' + key + r': ([^\n]*)', text)
        return match.group(1) if match else None

    def mapping(key):
        if f'\n        {key}:\n' not in text:
            return {}
        lines = []
        for line in text.split(f'\n        {key}:\n', 1)[1].split('\n'):
            if not line.startswith('          '):
                break
            lines.append(line)
        return dict(re.findall(r'^          ([A-Za-z0-9_-]+): ([^\n]*)$', '\n'.join(lines), re.MULTILINE))

    run = re.search(r'\n        run: \|\n((?:          [^\n]*\n?|\n)+)', text + '\n')
    single = scalar('run')
    body = ('\n'.join(line[10:] for line in run.group(1).rstrip('\n').split('\n')) if run
            else (single if single and single != '|' else None))
    if scalar('continue-on-error') is not None:
        raise UnknownExpression('continue-on-error is not modelled')
    return {'name': scalar('name'), 'id': scalar('id'), 'if': scalar('if'), 'uses': scalar('uses'),
            'env': mapping('env'), 'with': mapping('with'), 'run': body, 'text': text}


def checkout_fetch_depth(workflow, job_name):
    """ジョブの actions/checkout@ が指定する fetch-depth（未指定なら GitHub Actions 既定の 1）。"""
    for item in job_steps(workflow, job_name):
        action = item['uses'] or ''
        if action.startswith('actions/checkout@'):
            return int(item['with'].get('fetch-depth', '1'))
    return 1


def job_steps(workflow, job_name):
    return [parse_step(text) for text in steps(workflow, job_name)]


def workflow_env(workflow):
    head = workflow.split('\njobs:\n', 1)[0]
    if '\nenv:\n' not in head:
        return {}
    block = head.split('\nenv:\n', 1)[1]
    return {key: value.strip("'") for key, value in re.findall(r'^  ([A-Z_]+): ([^\n]*)$', block, re.MULTILINE)}


class Evaluator:
    def __init__(self, lookup):
        self.lookup = lookup

    def tokens(self, text):
        position, result = 0, []
        while position < len(text):
            if text[position:].strip() == '':
                break
            match = TOKEN.match(text, position)
            if not match or match.end() == position:
                raise UnknownExpression(f'expression not modelled: {text}')
            kind = match.lastgroup
            result.append((kind, match.group(kind)))
            position = match.end()
        return result

    def evaluate(self, text):
        self.items, self.index = self.tokens(text), 0
        value = self.disjunction()
        if self.index != len(self.items):
            raise UnknownExpression(f'expression not modelled: {text}')
        return value

    def peek(self):
        return self.items[self.index][1] if self.index < len(self.items) else None

    def take(self):
        self.index += 1
        return self.items[self.index - 1]

    def disjunction(self):
        value = self.conjunction()
        while self.peek() == '||':
            self.take()
            right = self.conjunction()
            value = value if truthy(value) else right
        return value

    def conjunction(self):
        value = self.comparison()
        while self.peek() == '&&':
            self.take()
            right = self.comparison()
            value = right if truthy(value) else value
        return value

    def comparison(self):
        value = self.unary()
        if self.peek() in ('==', '!=', '>', '<', '>=', '<='):
            operator = self.take()[1]
            right = self.unary()
            return compare(value, operator, right)
        return value

    def unary(self):
        if self.peek() == '!':
            self.take()
            return not truthy(self.unary())
        if self.peek() == '(':
            self.take()
            value = self.disjunction()
            if self.take()[1] != ')':
                raise UnknownExpression('unbalanced parentheses')
            return value
        kind, text = self.take()
        if kind == 'str':
            return text[1:-1].replace("''", "'")
        if kind == 'num':
            return int(text)
        if kind == 'ref':
            return self.lookup(text)
        raise UnknownExpression(f'expression not modelled: {text}')


def truthy(value):
    return value not in ('', 0, False, None)


def number(value):
    """GitHub Actions の式の数値への変換。"""
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return value
    text = value.strip()
    if text == '':
        return 0
    pattern, base = RADIX.get(text[:2].lower(), (None, None))
    if pattern is not None and pattern.fullmatch(text):
        return int(text[2:], base)
    if DECIMAL.fullmatch(text):
        return float(text.replace('Infinity', 'inf'))
    return float('nan')


def compare(left, operator, right):
    if operator in ('==', '!='):
        if isinstance(left, str) and isinstance(right, str):
            equal = left.casefold() == right.casefold()
        elif type(left) is type(right) and not isinstance(left, (int, float)):
            equal = left == right
        else:
            equal = number(left) == number(right)
        return equal == (operator == '==')
    left, right = number(left), number(right)
    return {'>': left > right, '<': left < right, '>=': left >= right, '<=': left <= right}[operator]


def lookup_nested(mapping, *keys):
    current = mapping
    for key in keys:
        if not isinstance(current, dict) or key not in current:
            return ''
        current = current[key]
    return current


class Runner:
    DEFAULT_STEP_TIMEOUT = 30

    def __init__(self, workflow, workspace, temp, context, environment, secrets=None, inputs=None, needs=None,
                 step_env=None, step_timeout=DEFAULT_STEP_TIMEOUT):
        self.workflow = workflow
        self.workspace = Path(workspace)
        self.temp = Path(temp)
        self.context = context
        self.environment = environment
        self.secrets = secrets or {}
        self.inputs = inputs or {}
        self.needs = needs or {}
        self.step_env = step_env or {}
        self.step_timeout = step_timeout
        self.step_outputs = {}
        self.env = {}

    def reference(self, name, failed):
        if name in ('always()', 'cancelled()', 'success()', 'failure()'):
            return {'always()': True, 'cancelled()': False, 'success()': not failed, 'failure()': failed}[name]
        parts = name.split('.')
        if parts[0] == 'steps' and len(parts) == 4 and parts[2] == 'outputs':
            return lookup_nested(self.step_outputs, parts[1], parts[3])
        if parts[0] == 'needs' and len(parts) == 3 and parts[2] == 'result':
            return lookup_nested(self.needs, parts[1], 'result')
        if parts[0] == 'needs' and len(parts) == 4 and parts[2] == 'outputs':
            return lookup_nested(self.needs, parts[1], 'outputs', parts[3])
        if parts[0] == 'inputs' and len(parts) == 2:
            return self.inputs.get(parts[1], '')
        if parts[0] == 'env' and len(parts) == 2:
            return self.env.get(parts[1], '')
        if parts[0] == 'github' and len(parts) == 2 and parts[1] in self.context:
            return self.context[parts[1]]
        raise UnknownExpression(f'reference not modelled: {name}')

    def expand(self, value, used):
        def one(match):
            expression = match.group(1)
            if expression == 'runner.temp':
                return str(self.temp)
            if expression.startswith('secrets.'):
                used.add(expression[8:])
                return self.secrets[expression[8:]]
            result = Evaluator(lambda name: self.reference(name, False)).evaluate(expression)
            return 'true' if result is True else 'false' if result is False else str(result)

        if '${{' in EXPRESSION.sub('', value):
            raise UnknownExpression(f'expression not modelled: {value}')
        return EXPRESSION.sub(one, value)

    def condition(self, expression, failed):
        if expression is None:
            return not failed
        expression = expression.strip()
        if expression.startswith('${{') and expression.endswith('}}'):
            expression = expression[3:-2].strip()
        status = any(name in expression for name in ('always()', 'cancelled()', 'success()', 'failure()'))
        value = truthy(Evaluator(lambda name: self.reference(name, failed)).evaluate(expression))
        return value if status else (not failed and value)

    def uses(self, item, used):
        action = item['uses']
        for value in item['with'].values():
            self.expand(value, used)
        if action.startswith(SKIPPED_ACTIONS):
            return None, {}
        raise UnknownExpression(f'uses: not modelled: {action}')

    def run(self, job_name):
        body = job(self.workflow, job_name)
        self.env = workflow_env(self.workflow)
        results, failed = [], False
        for number, item in enumerate(job_steps(self.workflow, job_name)):
            step_id = item['id'] or ''
            used = set()
            if not self.condition(item['if'], failed):
                results.append(StepResult(step_id, item['name'], 'skipped'))
                continue
            if item['uses']:
                error, produced = self.uses(item, used)
                self.step_outputs[step_id] = produced
                results.append(StepResult(step_id, item['name'], 'failure' if error else 'success',
                                          stderr=error or '', secrets=frozenset(used)))
                failed = failed or bool(error)
                continue
            env = {**self.environment, **self.env,
                   **{key: self.expand(value, used) for key, value in item['env'].items()}}
            output = self.temp / f'output-{job_name}-{number}'
            output.write_text('')
            script = self.temp / f'step-{job_name}-{number}.sh'
            script.write_text(item['run'] + '\n')
            env.update(GITHUB_OUTPUT=str(output), **self.step_env.get(step_id, {}))
            try:
                process = subprocess.run(['bash', '-e', str(script)], cwd=self.workspace, env=env,
                                         capture_output=True, text=True, timeout=self.step_timeout)
            except subprocess.TimeoutExpired as error:
                label = step_id or item['name'] or f'step-{number}'
                raise AssertionError(f'step timed out after {self.step_timeout}s: job={job_name} step={label}') from error
            self.step_outputs[step_id] = outputs(output)
            outcome = 'success' if process.returncode == 0 else 'failure'
            results.append(StepResult(step_id, item['name'], outcome, process.stdout, process.stderr, frozenset(used)))
            failed = failed or outcome == 'failure'
        job_outputs = {}
        if '\n    outputs:\n' in body:
            block = body.split('\n    outputs:\n', 1)[1]
            for key, value in re.findall(r'^      ([a-z_0-9]+): ([^\n]*)$', block.split('\n    steps:', 1)[0],
                                         re.MULTILINE):
                job_outputs[key] = self.expand(value, set())
        return JobResult(results, job_outputs)


def default_environment(workspace, temp, repository, path, home):
    """ランナーが手順に渡す環境変数（試験で要るものだけ）。"""
    return {
        'PATH': path, 'HOME': str(home), 'CI': 'true', 'GITHUB_ACTIONS': 'true',
        'GITHUB_WORKSPACE': str(workspace), 'RUNNER_TEMP': str(temp), 'GITHUB_REPOSITORY': repository,
        'GITHUB_RUN_ID': '1', 'GITHUB_RUN_ATTEMPT': '1', 'GITHUB_STEP_SUMMARY': str(Path(temp) / 'summary.md'),
        'LANG': os.environ.get('LANG', 'C.UTF-8'), 'GIT_CONFIG_GLOBAL': str(Path(home) / '.gitconfig'),
        'GIT_CONFIG_SYSTEM': os.devnull, 'no_proxy': LOOPBACK, 'NO_PROXY': LOOPBACK,
    }


def job_if(workflow, job_name):
    match = re.search(r'^    if: ([^\n]*)$', job(workflow, job_name), re.MULTILINE)
    return match.group(1) if match else None


def job_needs(workflow, job_name):
    match = re.search(r'^    needs: ([^\n]*)$', job(workflow, job_name), re.MULTILINE)
    if not match:
        return []
    return [name.strip() for name in match.group(1).strip('[]').split(',')]


def job_condition(expression, needs, context=None, inputs=None):
    """ジョブの if:。状態の関数が無ければ、needs のジョブがすべて success のときだけ。"""
    context = context or {}
    inputs = inputs or {}

    def lookup(name):
        if name in ('always()', 'cancelled()'):
            return name == 'always()'
        if name == 'success()':
            return all(value.get('result') == 'success' for value in needs.values())
        if name == 'failure()':
            return any(value.get('result') == 'failure' for value in needs.values())
        parts = name.split('.')
        if parts[0] == 'needs' and len(parts) == 3 and parts[2] == 'result':
            return lookup_nested(needs, parts[1], 'result')
        if parts[0] == 'needs' and len(parts) == 4 and parts[2] == 'outputs':
            return lookup_nested(needs, parts[1], 'outputs', parts[3])
        if parts[0] == 'inputs' and len(parts) == 2:
            return inputs.get(parts[1], '')
        if parts[0] == 'github' and len(parts) == 2 and parts[1] in context:
            return context[parts[1]]
        raise UnknownExpression(f'job if: reference not modelled: {name}')

    implicit = all(value.get('result') == 'success' for value in needs.values())
    if expression is None:
        return implicit
    value = truthy(Evaluator(lookup).evaluate(expression))
    if any(name in expression for name in ('always()', 'cancelled()', 'success()', 'failure()')):
        return value
    return implicit and value
