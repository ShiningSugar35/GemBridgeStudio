"""Low-cost semantic code outline: Python AST first, lightweight regex fallback."""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

_PY_EXT = {".py", ".pyw", ".pyi"}
_JS_EXT = {".js", ".jsx", ".mjs", ".cjs", ".ts", ".tsx", ".mts", ".cts", ".vue", ".svelte"}
_OTHER_EXT = {".java", ".kt", ".kts", ".cs", ".scala", ".go", ".rs"}

_JS_PATTERNS = (
    ("class", re.compile(r"^\s*(?:export\s+)?(?:default\s+)?(?:abstract\s+)?class\s+([A-Za-z_$][\w$]*)")),
    ("interface", re.compile(r"^\s*(?:export\s+)?(?:declare\s+)?(?:interface|type|enum)\s+([A-Za-z_$][\w$]*)")),
    ("function", re.compile(r"^\s*(?:export\s+)?(?:default\s+)?(?:async\s+)?function\s*\*?\s*([A-Za-z_$][\w$]*)\s*\(")),
    ("function", re.compile(r"^\s*(?:export\s+)?(?:const|let|var)\s+([A-Za-z_$][\w$]*)\s*=\s*(?:async\s*)?(?:\([^)]*\)|[A-Za-z_$][\w$]*)\s*=>")),
)
_OTHER_PATTERNS = (
    ("type", re.compile(r"^\s*(?:(?:pub|export|public|private|protected)\s+)*(?:data\s+)?(?:class|interface|struct|enum|trait|protocol|type)\s+([A-Za-z_]\w*)")),
    ("function", re.compile(r"^\s*(?:(?:pub|export|public|private|protected)\s+)*(?:async\s+)?(?:fn|func|fun|def)\s+(?:\([^)]*\)\s*)?([A-Za-z_]\w*)\s*\(")),
)


def _python_outline(text: str, max_symbols: int) -> tuple[list[dict[str, Any]], bool]:
    tree = ast.parse(text)
    symbols: list[dict[str, Any]] = []

    def _sig(node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
        try:
            params = ast.unparse(node.args)
        except (AttributeError, TypeError, ValueError):
            params = "..."
        ret = ""
        if node.returns is not None:
            try:
                ret = " -> " + ast.unparse(node.returns)
            except (AttributeError, TypeError, ValueError):
                ret = ""
        prefix = "async def" if isinstance(node, ast.AsyncFunctionDef) else "def"
        return f"{prefix} {node.name}({params}){ret}"

    def _visit(nodes: list[ast.stmt], prefix: str, depth: int) -> None:
        for node in nodes:
            if len(symbols) >= max_symbols:
                return
            if isinstance(node, ast.ClassDef):
                name = f"{prefix}{node.name}"
                symbols.append(
                    {"kind": "class", "name": name, "line": node.lineno, "end_line": getattr(node, "end_lineno", None)}
                )
                if depth < 3:
                    _visit(node.body, f"{name}.", depth + 1)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                kind = "method" if depth > 0 and prefix.endswith(".") else "function"
                symbols.append(
                    {
                        "kind": kind,
                        "name": f"{prefix}{node.name}",
                        "line": node.lineno,
                        "end_line": getattr(node, "end_lineno", None),
                        "signature": _sig(node),
                    }
                )

    _visit(tree.body, "", 0)
    return symbols, len(symbols) >= max_symbols


def _regex_outline(text: str, patterns: tuple, max_symbols: int) -> tuple[list[dict[str, Any]], bool]:
    symbols: list[dict[str, Any]] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith(("//", "#", "*", "/*")):
            continue
        for kind, pattern in patterns:
            match = pattern.match(line)
            if match and match.group(1):
                symbols.append({"kind": kind, "name": match.group(1), "line": lineno})
                break
        if len(symbols) >= max_symbols:
            return symbols, True
    return symbols, False


def build_code_outline(text: str, path: str = "", *, max_symbols: int = 200) -> dict[str, Any]:
    suffix = Path(path).suffix.lower()
    symbols: list[dict[str, Any]] = []
    truncated = False
    language = "unknown"
    if suffix in _PY_EXT:
        language = "python"
        try:
            symbols, truncated = _python_outline(text, max_symbols)
        except SyntaxError as exc:
            return {
                "language": "python",
                "symbols": [],
                "symbol_count": 0,
                "truncated": False,
                "parse_error": f"line {exc.lineno}: {exc.msg}",
            }
    elif suffix in _JS_EXT:
        language = "js/ts"
        symbols, truncated = _regex_outline(text, _JS_PATTERNS, max_symbols)
    elif suffix in _OTHER_EXT:
        language = suffix.lstrip(".")
        symbols, truncated = _regex_outline(text, _OTHER_PATTERNS, max_symbols)
    else:
        try:
            symbols, truncated = _python_outline(text, max_symbols)
            language = "python"
        except SyntaxError:
            symbols, truncated = _regex_outline(text, _JS_PATTERNS + _OTHER_PATTERNS, max_symbols)
    return {"language": language, "symbols": symbols, "symbol_count": len(symbols), "truncated": truncated}
