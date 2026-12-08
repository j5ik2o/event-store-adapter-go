"""GitHub Actions expression evaluator for workflow_runner.py."""

import re

EXPRESSION = re.compile(r"\$\{\{ ([^}]*) \}\}")
TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>[0-9]+)|(?P<op>==|!=|&&|\|\||>=|<=|>|<|!|\(|\))"
    r"|(?P<ref>[A-Za-z_][A-Za-z0-9_.-]*(?:\(\))?))"
)
DECIMAL = re.compile(
    r"[+-]?(?:Infinity|(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)"
)
RADIX = {
    "0x": (re.compile(r"0[xX][0-9a-fA-F]+"), 16),
    "0o": (re.compile(r"0[oO][0-7]+"), 8),
    "0b": (re.compile(r"0[bB][01]+"), 2),
}


class UnknownExpression(AssertionError):
    """実行器が写していない式・形。テストを失敗させる。"""


class Evaluator:
    def __init__(self, lookup):
        self.lookup = lookup

    def tokens(self, text):
        position, result = 0, []
        while position < len(text):
            if text[position:].strip() == "":
                break
            match = TOKEN.match(text, position)
            if not match or match.end() == position:
                raise UnknownExpression(f"expression not modelled: {text}")
            kind = match.lastgroup
            result.append((kind, match.group(kind)))
            position = match.end()
        return result

    def evaluate(self, text):
        self.items, self.index = self.tokens(text), 0
        value = self.disjunction()
        if self.index != len(self.items):
            raise UnknownExpression(f"expression not modelled: {text}")
        return value

    def peek(self):
        return self.items[self.index][1] if self.index < len(self.items) else None

    def take(self):
        self.index += 1
        return self.items[self.index - 1]

    def disjunction(self):
        value = self.conjunction()
        while self.peek() == "||":
            self.take()
            right = self.conjunction()
            value = value if truthy(value) else right
        return value

    def conjunction(self):
        value = self.comparison()
        while self.peek() == "&&":
            self.take()
            right = self.comparison()
            value = right if truthy(value) else value
        return value

    def comparison(self):
        value = self.unary()
        if self.peek() in ("==", "!=", ">", "<", ">=", "<="):
            operator = self.take()[1]
            right = self.unary()
            return compare(value, operator, right)
        return value

    def unary(self):
        if self.peek() == "!":
            self.take()
            return not truthy(self.unary())
        if self.peek() == "(":
            self.take()
            value = self.disjunction()
            if self.take()[1] != ")":
                raise UnknownExpression("unbalanced parentheses")
            return value
        kind, text = self.take()
        if kind == "str":
            return text[1:-1].replace("''", "'")
        if kind == "num":
            return int(text)
        if kind == "ref":
            return self.lookup(text)
        raise UnknownExpression(f"expression not modelled: {text}")


def truthy(value):
    return value not in ("", 0, False, None)


def number(value):
    """GitHub Actions の式の数値への変換。"""
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return value
    text = value.strip()
    if text == "":
        return 0
    pattern, base = RADIX.get(text[:2].lower(), (None, None))
    if pattern is not None and pattern.fullmatch(text):
        return int(text[2:], base)
    if DECIMAL.fullmatch(text):
        return float(text.replace("Infinity", "inf"))
    return float("nan")


def compare(left, operator, right):
    if operator in ("==", "!="):
        if isinstance(left, str) and isinstance(right, str):
            equal = left.casefold() == right.casefold()
        elif type(left) is type(right) and not isinstance(left, (int, float)):
            equal = left == right
        else:
            equal = number(left) == number(right)
        return equal == (operator == "==")
    left, right = number(left), number(right)
    return {
        ">": left > right,
        "<": left < right,
        ">=": left >= right,
        "<=": left <= right,
    }[operator]


def lookup_nested(mapping, *keys):
    current = mapping
    for key in keys:
        if not isinstance(current, dict) or key not in current:
            return ""
        current = current[key]
    return current
