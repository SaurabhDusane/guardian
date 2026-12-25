"""Keeps proposed code from rebinding names its module already has.

A proposed function is appended to the module of the live one, so a second ``_text`` or
``parse`` there would change what the existing code does. Models often write one anyway:
they answer with the live function's name, or bring their own copy of a helper. Those
cases have one safe reading, so they are renamed here instead of costing a try. Anything
else is left as it is, and ``append_definition`` refuses it.
"""

from __future__ import annotations

import ast
import re

# Modules that proposed code uses without importing them, where the name says which.
_IMPORTS = {
    "json": "import json",
    "math": "import math",
    "np": "import numpy as np",
    "pd": "import pandas as pd",
    "re": "import re",
}

_Function = ast.FunctionDef | ast.AsyncFunctionDef


def _imports(node: ast.stmt) -> set[tuple[object, ...]]:
    if isinstance(node, ast.Import):
        return {("", 0, a.name, a.asname) for a in node.names}
    if isinstance(node, ast.ImportFrom):
        return {(node.module, node.level, a.name, a.asname) for a in node.names}
    return set()


def _edited(code: str, edits: list[tuple[int, int, int, str]], drop: set[int]) -> str:
    """``code`` with ``edits`` (line, start byte, end byte, text) made and lines dropped."""
    lines = [line.encode() for line in code.splitlines(keepends=True)]
    for line, start, end, text in sorted(edits, reverse=True):
        lines[line - 1] = lines[line - 1][:start] + text.encode() + lines[line - 1][end:]
    return b"".join(line for n, line in enumerate(lines, 1) if n not in drop).decode()


def _changed(tree: ast.Module, old: dict[str, str]) -> set[str]:
    """The functions in ``tree`` that do something else than the one in ``old``: written
    differently, or copied word for word but calling one that is."""
    functions = [n for n in tree.body if isinstance(n, _Function) and n.name in old]
    changed = {n.name for n in functions if ast.dump(n) != old[n.name]}
    while True:
        more = {
            n.name
            for n in functions
            if n.name not in changed
            and any(isinstance(x, ast.Name) and x.id in changed for x in ast.walk(n))
        }
        if not more:
            return changed
        changed |= more


def _bound(tree: ast.Module) -> set[str]:
    """Every name that ``tree`` gives a meaning anywhere."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            names.add(node.id)
        elif isinstance(node, ast.arg):
            names.add(node.arg)
        elif isinstance(node, _Function | ast.ClassDef):
            names.add(node.name)
        elif isinstance(node, ast.Import | ast.ImportFrom):
            names |= {(a.asname or a.name).partition(".")[0] for a in node.names}
    return names


def with_imports(source: str, code: str) -> str:
    """``code`` with an import for each well-known module that it uses and neither it nor
    ``source`` imports: ``re.sub(...)`` without ``import re`` can mean nothing else."""
    try:
        tree, existing = ast.parse(code), ast.parse(source)
    except SyntaxError:
        return code
    used = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    missing = sorted((used & set(_IMPORTS)) - _bound(tree) - _bound(existing))
    return "".join(f"{_IMPORTS[name]}\n" for name in missing) + code


def without_clashes(source: str, code: str, name: str, live_name: str) -> str:
    """``code`` with the names it shares with ``source`` out of the way:

    - An import or a function that ``source`` has word for word is dropped.
    - A function that redefines the live one becomes ``name``, if ``code`` does not define
      ``name`` itself. One that redefines another function becomes ``_<function>_<name>``.
      Inside its own body the old name still means the existing function: calling that is
      the only sensible reason to use it there. Everywhere else it means the new one.
    """
    try:
        tree, existing = ast.parse(code), ast.parse(source)
    except SyntaxError:
        return code
    imported = set().union(*(_imports(n) for n in existing.body))
    old = {n.name: ast.dump(n) for n in existing.body if isinstance(n, _Function)}
    defined = {n.name for n in tree.body if isinstance(n, _Function)}
    changed = _changed(tree, old)
    if name not in defined:
        changed.add(live_name)
    drop: set[int] = set()
    renamed: dict[str, tuple[str, _Function]] = {}
    for node in tree.body:
        same_import = bool(_imports(node)) and _imports(node) <= imported
        copied = isinstance(node, _Function) and node.name in old and node.name not in changed
        if same_import or copied:
            first = min([node.lineno, *(d.lineno for d in getattr(node, "decorator_list", ()))])
            drop.update(range(first, (node.end_lineno or first) + 1))
        elif isinstance(node, _Function) and node.name in old and node.name != name:
            new = f"_{node.name.lstrip('_')}_{name}"
            if node.name == live_name and name not in defined:
                new = name
            renamed[node.name] = (new, node)
    kept = [n for n in tree.body if n.lineno not in drop]
    if any(line in drop for n in kept for line in range(n.lineno, (n.end_lineno or 0) + 1)):
        return code  # two statements on one line
    edits = []
    lines = code.splitlines()
    for node in ast.walk(ast.Module(body=kept, type_ignores=[])):
        if isinstance(node, ast.arg) and node.arg in renamed:
            return code  # also the name of a parameter: not worth untangling
        if isinstance(node, ast.Global | ast.Nonlocal) and set(node.names) & set(renamed):
            return code
        if not isinstance(node, ast.Name) or node.id not in renamed:
            continue
        if not isinstance(node.ctx, ast.Load):
            return code
        new, own = renamed[node.id]
        if not own.lineno <= node.lineno <= (own.end_lineno or own.lineno):
            edits.append((node.lineno, node.col_offset, node.end_col_offset or 0, new))
    for old_name, (new, node) in renamed.items():
        found = re.compile(rf"def\s+({re.escape(old_name)})\b").search(lines[node.lineno - 1])
        if found is None:
            return code
        before = lines[node.lineno - 1][: found.start(1)].encode()
        edits.append((node.lineno, len(before), len(before) + len(old_name.encode()), new))
    return _edited(code, edits, drop)
