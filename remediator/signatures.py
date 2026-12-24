"""Rule-based patches for common exception signatures.

Each rule recognises one exception, finds the expression that raised it in the syntax tree, and
declines unless the code and the captured request leave a single reasonable fix:

    KeyError, value checked for None right after    row = d[k]      ->  row = d.get(k)
    KeyError on a module-level lookup table         TABLE[key]      ->  reject unknown keys
    KeyError on a field the client left out         item["sku"]     ->  reject the request
    AttributeError on a null or omitted field       note.strip()    ->  reject the request
    ZeroDivisionError on a field sent as 0          total // ways   ->  reject the request

"Reject" raises the service's InvalidInput, which it maps to HTTP 422. Turning a 500 into a 422
says the client is at fault and takes the error off the 5xx graphs, so apart from the lookup table
rule it is only done when the captured request shows the bad value under the same field name. A
None that came from a database row, say, is not the client's doing and is left to a human.
"""
from __future__ import annotations

import ast
import re
from collections.abc import Callable, Iterator
from typing import Any

from .events import FileEdit, Patch

_TABLE_LOOKUP = re.compile(r"^(?P<indent>\s*)(?P<target>\w+)\s*=\s*(?P<table>[A-Z][A-Z0-9_]*)\[(?P<key>\w+)\]\s*$")
_NONE_ATTRIBUTE = re.compile(r"^'NoneType' object has no attribute '(\w+)'")
_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)
_SIMPLE = (ast.Assign, ast.AnnAssign, ast.AugAssign, ast.Return, ast.Expr)
_ABSENT = object()  # stands for a field the request left out


def propose(error: dict[str, Any], sources: dict[str, str]) -> Patch | None:
    """The patch for a captured exception, or None when no rule applies safely."""
    frame = error["frames"][-1]
    source = sources.get(frame["file"])
    if source is None:
        return None
    try:
        site = _Site.locate(frame, source)
    except SyntaxError:
        return None
    kind = error["type"]
    if kind == "KeyError":
        return ((site and _use_get(site))
                or _reject_unknown_key(frame, source)
                or (site and _reject_missing_key(site, error, sources)))
    if site and kind == "AttributeError":
        return _reject_none(site, error, sources)
    if site and kind == "ZeroDivisionError":
        return _reject_zero(site, error, sources)
    return None


class _Site:
    """The simple statement that raised, and the function around it."""

    def __init__(self, path: str, source: str, tree: ast.Module, func: ast.FunctionDef | ast.AsyncFunctionDef,
                 stmt: ast.stmt, following: ast.stmt | None):
        self.path, self.source, self.tree = path, source, tree
        self.func, self.stmt, self.following = func, stmt, following

    @classmethod
    def locate(cls, frame: dict[str, Any], source: str) -> _Site | None:
        line, lines = frame["line"], source.splitlines()
        # The repository may have moved on from the release that crashed.
        if not 0 < line <= len(lines) or lines[line - 1].strip() != (frame.get("code") or "").strip():
            return None
        tree = ast.parse(source)
        funcs = [n for n in ast.walk(tree) if isinstance(n, _FUNCTIONS) and _spans(n, line)]
        if not funcs:
            return None
        func = max(funcs, key=lambda f: f.lineno)
        if func.name != frame["func"]:
            return None  # raised inside a lambda or a generator expression
        for node in ast.walk(func):
            for _, block in ast.iter_fields(node):
                if not isinstance(block, list):
                    continue
                for i, stmt in enumerate(block):
                    if isinstance(stmt, _SIMPLE) and _spans(stmt, line):
                        if lines[stmt.lineno - 1][:stmt.col_offset].strip():
                            return None  # shares its line with another statement
                        following = block[i + 1] if i + 1 < len(block) else None
                        return cls(frame["file"], source, tree, func, stmt, following)
        return None

    def text(self, node: ast.AST) -> str:
        return ast.unparse(node)

    def in_try(self) -> bool:
        """InvalidInput is a ValueError, so a handler around the statement could swallow it."""
        return any(isinstance(n, (ast.Try, ast.TryStar)) and _spans(n, self.stmt.lineno) for n in ast.walk(self.func))

    def can_reject(self) -> bool:
        imported = any(isinstance(n, ast.ImportFrom) and any((a.asname or a.name) == "InvalidInput" for a in n.names)
                       for n in self.tree.body)
        return imported and not self.in_try()

    def is_input(self, name: str) -> bool:
        """True for a parameter, or the variable of a loop over one, that nothing else assigns."""
        stores = [n for n in ast.walk(self.func)
                  if isinstance(n, ast.Name) and n.id == name and not isinstance(n.ctx, ast.Load)]
        if _parameter(self.func, name):
            return not stores
        loops = [n for n in ast.walk(self.func) if isinstance(n, ast.For) and n.target in stores]
        if len(stores) != 1 or not loops or not any(_spans(s, self.stmt.lineno) for s in loops[0].body):
            return False
        path = _path(loops[0].iter)
        return path is not None and path[0] != name and self.is_input(path[0])

    def insert_before(self, new_lines: list[str]) -> FileEdit:
        lines = self.source.splitlines(keepends=True)
        start = self.stmt.lineno - 1
        indent = lines[start][:self.stmt.col_offset]
        first = start
        while self.source.count("".join(lines[first:start + 1])) > 1 and first > 0:
            first -= 1  # the same line occurs elsewhere: add context until the match is unique
        before = "".join(lines[first:start])
        return FileEdit(path=self.path, search=before + lines[start],
                        replace=before + "".join(f"{indent}{new}\n" for new in new_lines) + lines[start])


# -- rules ------------------------------------------------------------------------------------

def _use_get(site: _Site) -> Patch | None:
    """`x = d[k]` directly followed by a None check on x: the author expected `.get`."""
    stmt = site.stmt
    if not (isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name)
            and isinstance(stmt.value, ast.Subscript) and isinstance(site.following, ast.If)
            and _tests_for_none(site.following.test, stmt.targets[0].id)):
        return None
    lookup, target = stmt.value, stmt.targets[0].id
    if _path(lookup.value) is None or not (isinstance(lookup.slice, ast.Constant) or _path(lookup.slice)):
        return None
    lines = site.source.splitlines(keepends=True)
    line = lines[stmt.lineno - 1]
    code = ast.get_source_segment(site.source, stmt)
    if stmt.lineno != stmt.end_lineno or code is None:
        return None
    container, key = site.text(lookup.value), site.text(lookup.slice)
    edit = site.insert_before([])
    fixed = line.replace(code, f"{target} = {container}.get({key})", 1)
    return Patch(summary=f"Handle a missing {key} in {site.func.name} instead of crashing",
                 rationale=f"{container}[{key}] raised KeyError before the check for a missing {target} on the next "
                           "line could run. With .get a missing key is None and takes that existing branch.",
                 edits=[edit.model_copy(update={"replace": edit.replace[:-len(line)] + fixed})])


def _reject_unknown_key(frame: dict[str, Any], source: str) -> Patch | None:
    lines = source.splitlines()
    m = _TABLE_LOOKUP.match(lines[frame["line"] - 1]) if 0 < frame["line"] <= len(lines) else None
    if not m or "InvalidInput" not in source:
        return None
    line, ind, table, key = m.string, m["indent"], m["table"], m["key"]
    guard = (f"{ind}if {key} not in {table}:\n"
             f"{ind}    raise InvalidInput(f\"unknown {key}: {{{key}!r}}\")\n")
    return Patch(summary=f"Reject unknown {key} in {frame['func']} with 422 instead of crashing",
                 rationale=f"{table}[{key}] raised KeyError for values not in {table}; validate first and "
                           "raise the existing InvalidInput, which the app maps to HTTP 422.",
                 edits=[FileEdit(path=frame["file"], search=line + "\n", replace=guard + line + "\n")])


def _reject_missing_key(site: _Site, error: dict[str, Any], sources: dict[str, str]) -> Patch | None:
    lookups = [n for n in _always_evaluated(site.stmt)
               if isinstance(n, ast.Subscript) and isinstance(n.ctx, ast.Load) and isinstance(n.slice, ast.Constant)
               and isinstance(n.slice.value, str) and repr(n.slice.value) == error["message"]]
    lookup = _only(lookups)
    if lookup is None:
        return None
    return _reject(site, error, sources, lookup, f"{lookup.slice.value!r} not in {site.text(lookup.value)}",
                   "missing", lambda v: v is _ABSENT, "left it out")


def _reject_none(site: _Site, error: dict[str, Any], sources: dict[str, str]) -> Patch | None:
    m = _NONE_ATTRIBUTE.match(error["message"])
    access = _only([n for n in _always_evaluated(site.stmt)
                    if isinstance(n, ast.Attribute) and m and n.attr == m[1]])
    if access is None:
        return None
    value = access.value
    if isinstance(value, ast.Name) and _accepts_none(site.func, value.id):
        return None  # None is a legal argument here; what it should mean is not ours to decide
    return _reject(site, error, sources, value, f"{site.text(value)} is None", "missing",
                   lambda v: v is None or v is _ABSENT,
                   "left it out or sent null")


def _reject_zero(site: _Site, error: dict[str, Any], sources: dict[str, str]) -> Patch | None:
    ops = (ast.Div, ast.FloorDiv, ast.Mod)
    divisors = [n.right for n in _always_evaluated(site.stmt) if isinstance(n, ast.BinOp) and isinstance(n.op, ops)]
    if isinstance(site.stmt, ast.AugAssign) and isinstance(site.stmt.op, ops):
        divisors.append(site.stmt.value)
    divisor = _only([d for d in divisors if not isinstance(d, ast.Constant)])
    if divisor is None:
        return None
    return _reject(site, error, sources, divisor, f"{site.text(divisor)} == 0", "zero",
                   lambda v: isinstance(v, (int, float)) and not isinstance(v, bool) and v == 0, "sent 0")


def _reject(site: _Site, error: dict[str, Any], sources: dict[str, str], value: ast.expr, condition: str,
            problem: str, bad: Callable[[Any], bool], what: str) -> Patch | None:
    """Guard the statement with InvalidInput, if the request really has a `bad` value for the field."""
    path = _path(value)
    if path is None or not site.can_reject() or not site.is_input(path[0]):
        return None
    field = path[1]
    if not any(bad(v) for v in _sent_values(error["request"].get("json"), field, sources)):
        return None
    message = f"{field} must not be zero" if problem == "zero" else f"{field} is required"
    return Patch(summary=f"Reject a {problem} {field} in {site.func.name} with 422 instead of crashing",
                 rationale=f"{site.func.name} raised {error['type']} on `{site.text(value)}`: the captured request "
                           f"{what}. Check it first and raise the existing InvalidInput, which the app maps to "
                           f"HTTP 422. If such requests should succeed, {field} needs a default instead.",
                 edits=[site.insert_before([f"if {condition}:", f"    raise InvalidInput({message!r})"])])


# -- syntax helpers ---------------------------------------------------------------------------

def _spans(node: ast.AST, line: int) -> bool:
    return node.lineno <= line <= node.end_lineno


def _path(expr: ast.expr) -> tuple[str, str] | None:
    """(root variable, last field) of a chain of attributes, `["const"]` and `.get("const")`."""
    if isinstance(expr, ast.Name):
        return expr.id, expr.id
    if isinstance(expr, ast.Attribute):
        inner, field = expr.value, expr.attr
    elif isinstance(expr, ast.Subscript) and isinstance(expr.slice, ast.Constant):
        inner, field = expr.value, expr.slice.value
    elif (isinstance(expr, ast.Call) and isinstance(expr.func, ast.Attribute) and expr.func.attr == "get"
          and len(expr.args) == 1 and isinstance(expr.args[0], ast.Constant) and not expr.keywords):
        inner, field = expr.func.value, expr.args[0].value
    else:
        return None
    root = _path(inner)
    return (root[0], field) if root and isinstance(field, str) else None


def _always_evaluated(node: ast.AST) -> Iterator[ast.AST]:
    """Nodes that run whenever the statement runs, so checking them up front changes nothing else."""
    yield node
    if isinstance(node, (ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
        return
    if isinstance(node, ast.BoolOp):
        children: list[ast.AST] = node.values[:1]
    elif isinstance(node, ast.IfExp):
        children = [node.test]
    elif isinstance(node, ast.Compare):  # `a < b < c` may stop before c
        children = [node.left, node.comparators[0]]
    else:
        children = list(ast.iter_child_nodes(node))
    for child in children:
        yield from _always_evaluated(child)


def _only(nodes: list[ast.expr]) -> ast.expr | None:
    """The expression, if all the candidates are the same one."""
    return nodes[0] if nodes and len({ast.dump(n) for n in nodes}) == 1 else None


def _tests_for_none(test: ast.expr, name: str) -> bool:
    if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not):
        test = test.operand
    elif (isinstance(test, ast.Compare) and len(test.ops) == 1 and isinstance(test.ops[0], (ast.Is, ast.IsNot))
          and isinstance(test.comparators[0], ast.Constant) and test.comparators[0].value is None):
        test = test.left
    return isinstance(test, ast.Name) and test.id == name


def _parameter(func: ast.FunctionDef | ast.AsyncFunctionDef, name: str) -> ast.arg | None:
    a = func.args
    return next((p for p in (*a.posonlyargs, *a.args, *a.kwonlyargs) if p.arg == name), None)


def _accepts_none(func: ast.FunctionDef | ast.AsyncFunctionDef, name: str) -> bool:
    a, param = func.args, _parameter(func, name)
    if param is None:
        return False
    if param.annotation is not None and re.search(r"\b(None|Optional)\b", ast.unparse(param.annotation)):
        return True
    positional = [*a.posonlyargs, *a.args]
    defaults = [*zip(reversed(positional), reversed(a.defaults)), *zip(a.kwonlyargs, a.kw_defaults)]
    return any(p is param and isinstance(d, ast.Constant) and d.value is None for p, d in defaults)


# -- what the client sent ---------------------------------------------------------------------

def _sent_values(body: Any, field: str, sources: dict[str, str]) -> list[Any]:
    """Every value the request has for `field`, with _ABSENT where it was left out.

    Empty when `field` is not known to be a request field at all: the body never mentions it and
    no pydantic model in the files on the stack declares it.
    """
    values: list[Any] = []

    def visit(node: Any) -> None:
        if isinstance(node, dict):
            if field in node:
                values.append(node[field])
            for child in node.values():
                visit(child)
        elif isinstance(node, list):
            objects = [n for n in node if isinstance(n, dict)]
            if any(field in o for o in objects) and not all(field in o for o in objects):
                values.append(_ABSENT)  # present on some siblings only
            for child in node:
                visit(child)

    visit(body)
    if not values and isinstance(body, dict) and _declared(field, sources):
        values.append(_ABSENT)
    return values


def _declared(field: str, sources: dict[str, str]) -> bool:
    for source in sources.values():
        try:
            tree = ast.parse(source)
        except SyntaxError:
            continue
        for cls in (n for n in ast.walk(tree) if isinstance(n, ast.ClassDef)):
            if any(ast.unparse(b).split(".")[-1] == "BaseModel" for b in cls.bases) and any(
                    isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name) and s.target.id == field
                    for s in cls.body):
                return True
    return False
