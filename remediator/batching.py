"""Rewrites an N+1 loop to use the client's batch call.

Handles one shape, and declines everything else:

    for item in items:                      batch = db.get_many([item["sku"] for item in items])
        row = db.get(item["sku"])     ->    for item, row in zip(items, batch, strict=True):
        ...                                     ...

The client module must already define `get_many`: by convention one call, taking a list of keys and
returning one result per key in the same order. The rewrite makes all calls before the first
iteration, so it is refused when the loop could have stopped early, when the key depends on
anything but the loop variable, or when the iterable might not survive being read twice.
"""
from __future__ import annotations

import ast

from .events import FileEdit


def batch_edit(path: str, source: str, line: int, client_source: str, function: str) -> FileEdit | None:
    """The edit for the call to `function` on `line` of `path`, or None if it is not safe to make."""
    try:
        tree, client = ast.parse(source), ast.parse(client_source)
    except SyntaxError:
        return None
    many = f"{function}_many"
    if not any(isinstance(n, ast.FunctionDef) and n.name == many and _takes_one(n) for n in client.body):
        return None
    for func in (n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)):
        for loop in (n for n in ast.walk(func) if isinstance(n, ast.For)):
            if loop.body[0].lineno == line:
                return _rewrite(path, source, func, loop, function, many)
    return None


def _takes_one(func: ast.FunctionDef) -> bool:
    a = func.args
    return len(a.posonlyargs + a.args) - len(a.defaults) == 1 and not any(d is None for d in a.kw_defaults)


def _rewrite(path: str, source: str, func: ast.FunctionDef, loop: ast.For, function: str,
             many: str) -> FileEdit | None:
    call_stmt, rest = loop.body[0], loop.body[1:]
    if not (rest and not loop.orelse and isinstance(loop.target, ast.Name) and isinstance(loop.iter, ast.Name)
            and _is_list(func, loop.iter.id)):
        return None
    if not (isinstance(call_stmt, ast.Assign) and len(call_stmt.targets) == 1
            and isinstance(call_stmt.targets[0], ast.Name)):
        return None
    call, item, result = call_stmt.value, loop.target.id, call_stmt.targets[0].id
    if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == function
            and isinstance(call.func.value, ast.Name) and len(call.args) == 1 and not call.keywords
            and _depends_only_on(call.args[0], item) and result != item):
        return None
    if any(isinstance(n, (ast.Break, ast.Return, ast.Raise, ast.Yield, ast.YieldFrom))
           for stmt in rest for n in ast.walk(stmt)):
        return None
    names = {n.id for n in ast.walk(func) if isinstance(n, ast.Name)}
    if "batch" in names or "zip" in names:
        return None
    # Both statements must be single, adjacent lines, so nothing in between (a comment) is lost.
    if not (loop.lineno == loop.iter.end_lineno and call_stmt.lineno == call_stmt.end_lineno == loop.lineno + 1):
        return None
    lines = source.splitlines(keepends=True)
    header, call_line = lines[loop.lineno - 1], lines[call_stmt.lineno - 1]
    if header.strip() != f"for {item} in {loop.iter.id}:" or call_line.strip() != ast.get_source_segment(source, call_stmt):
        return None  # trailing comments or a one-line body
    search = header + call_line
    if source.count(search) != 1:
        return None
    indent = header[:len(header) - len(header.lstrip())]
    key = ast.get_source_segment(source, call.args[0])
    replace = (f"{indent}batch = {call.func.value.id}.{many}([{key} for {item} in {loop.iter.id}])\n"
               f"{indent}for {item}, {result} in zip({loop.iter.id}, batch, strict=True):\n")
    return FileEdit(path=path, search=search, replace=replace)


def _is_list(func: ast.FunctionDef, name: str) -> bool:
    """A parameter annotated as a list that the function never rebinds."""
    params = func.args.posonlyargs + func.args.args + func.args.kwonlyargs
    annotated = any(p.arg == name and p.annotation is not None
                    and ast.unparse(p.annotation).split("[")[0] in ("list", "List", "typing.List")
                    for p in params)
    rebound = any(isinstance(n, ast.Name) and n.id == name and not isinstance(n.ctx, ast.Load)
                  for n in ast.walk(func))
    return annotated and not rebound


def _depends_only_on(expr: ast.expr, item: str) -> bool:
    """True for the loop variable, its attributes, subscripts and `.get(...)`, with constant arguments."""
    if isinstance(expr, ast.Name):
        return expr.id == item
    if isinstance(expr, ast.Attribute):
        return _depends_only_on(expr.value, item)
    if isinstance(expr, ast.Subscript):
        return isinstance(expr.slice, ast.Constant) and _depends_only_on(expr.value, item)
    if isinstance(expr, ast.Call):
        return (isinstance(expr.func, ast.Attribute) and expr.func.attr == "get" and not expr.keywords
                and all(isinstance(a, ast.Constant) for a in expr.args)
                and _depends_only_on(expr.func.value, item))
    return False
