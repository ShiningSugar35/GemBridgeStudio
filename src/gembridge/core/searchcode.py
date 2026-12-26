"""Local code search: ripgrep --json first, pure-Python os.walk fallback."""

from __future__ import annotations

import fnmatch
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

from gembridge.backends.base import SearchMatch, SearchResult, sanitize_match_text

_SKIP_DIRS = frozenset(
    {".git", ".hg", ".svn", ".venv", "venv", "node_modules", "__pycache__", ".gembridge"}
)


def _gitignore_patterns(root: Path) -> list[str]:
    try:
        lines = (root / ".gitignore").read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    out: list[str] = []
    for raw in lines:
        line = raw.strip()
        if line and not line.startswith(("#", "!")):
            out.append(line.lstrip("/"))
    return out


def _ignored(rel_posix: str, name: str, patterns: list[str]) -> bool:
    for pat in patterns:
        if pat.endswith("/"):
            seg = pat.rstrip("/")
            if any(fnmatch.fnmatch(part, seg) for part in rel_posix.split("/")[:-1]):
                return True
        elif fnmatch.fnmatch(rel_posix, pat) or fnmatch.fnmatch(name, pat):
            return True
    return False


def _binary(path: Path) -> bool:
    try:
        with path.open("rb") as fh:
            return b"\x00" in fh.read(4096)
    except OSError:
        return True


def _search_python(
    target: Path,
    query: str,
    *,
    regex: bool,
    case_sensitive: bool,
    max_matches: int,
    glob: str | None,
    context_lines: int,
    include_hidden: bool,
    max_bytes: int,
) -> SearchResult:
    flags = 0 if case_sensitive else re.IGNORECASE
    pattern = re.compile(query if regex else re.escape(query), flags)
    base = target if target.is_dir() else target.parent
    ignore_patterns = _gitignore_patterns(base)
    matches: list[SearchMatch] = []
    used = 0
    scanned = 0
    truncated = False

    def _iter_files() -> list[Path]:
        if target.is_file():
            return [target]
        out: list[Path] = []
        for dirpath, dirnames, filenames in os.walk(target):
            dirnames[:] = sorted(
                d
                for d in dirnames
                if d not in _SKIP_DIRS and (include_hidden or not d.startswith("."))
            )
            for fname in sorted(filenames):
                if not include_hidden and fname.startswith("."):
                    continue
                out.append(Path(dirpath) / fname)
        return out

    for file_path in _iter_files():
        rel = file_path.relative_to(base).as_posix()
        if glob and not fnmatch.fnmatch(file_path.name, glob):
            continue
        if ignore_patterns and _ignored(rel, file_path.name, ignore_patterns):
            continue
        if _binary(file_path):
            continue
        scanned += 1
        try:
            lines = file_path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for idx, line in enumerate(lines):
            if not pattern.search(line):
                continue
            before = [sanitize_match_text(x) for x in lines[max(0, idx - context_lines) : idx]]
            after = [sanitize_match_text(x) for x in lines[idx + 1 : idx + 1 + context_lines]]
            snippet = sanitize_match_text(line)
            used += len(rel) + len(snippet) + 12 + sum(len(x) for x in before + after)
            matches.append(
                SearchMatch(
                    path=rel,
                    line=idx + 1,
                    text=snippet,
                    context_before=before,
                    context_after=after,
                )
            )
            if len(matches) >= max_matches or used >= max_bytes:
                truncated = True
                return SearchResult(
                    query=query, matches=matches, truncated=True, scanned_files=scanned
                )
    return SearchResult(query=query, matches=matches, truncated=truncated, scanned_files=scanned)


def _search_rg(
    rg: str,
    target: Path,
    query: str,
    *,
    regex: bool,
    case_sensitive: bool,
    max_matches: int,
    glob: str | None,
    context_lines: int,
    include_hidden: bool,
    max_bytes: int,
) -> SearchResult:
    base = target if target.is_dir() else target.parent
    args = [rg, "--json", "--color", "never", "--max-count", str(max(1, max_matches))]
    if not regex:
        args.append("--fixed-strings")
    if not case_sensitive:
        args.append("--ignore-case")
    if include_hidden:
        args.append("--hidden")
    if glob:
        args += ["-g", glob]
    if context_lines > 0:
        args += ["-C", str(min(int(context_lines), 5))]
    search_cwd = target if target.is_dir() else base
    search_arg = "." if target.is_dir() else target.name
    args += ["--", query, search_arg]
    try:
        proc = subprocess.run(
            args, cwd=str(search_cwd), capture_output=True, timeout=20, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        return _search_python(
            target,
            query,
            regex=regex,
            case_sensitive=case_sensitive,
            max_matches=max_matches,
            glob=glob,
            context_lines=context_lines,
            include_hidden=include_hidden,
            max_bytes=max_bytes,
        )
    if proc.returncode == 2:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise ValueError(f"search_code failed (check query/glob): {err[:300]}")
    matches: list[SearchMatch] = []
    contexts: dict[tuple[str, int], str] = {}
    raw_matches: list[tuple[str, int, str]] = []
    files_seen: set[str] = set()
    for raw in proc.stdout.decode("utf-8", errors="replace").splitlines():
        try:
            evt = json.loads(raw)
        except json.JSONDecodeError:
            continue
        kind = evt.get("type")
        data = evt.get("data") or {}
        rel = str((data.get("path") or {}).get("text") or "").replace("\\", "/").lstrip("./")
        line_no = int(data.get("line_number") or 0)
        text = sanitize_match_text(str((data.get("lines") or {}).get("text") or ""))
        if not rel:
            continue
        if kind == "context":
            contexts[(rel, line_no)] = text
        elif kind == "match":
            files_seen.add(rel)
            raw_matches.append((rel, line_no, text))

    truncated = False
    used = 0
    for rel, line_no, text in raw_matches:
        before = [
            contexts[(rel, n)]
            for n in range(line_no - context_lines, line_no)
            if (rel, n) in contexts
        ]
        after = [
            contexts[(rel, n)]
            for n in range(line_no + 1, line_no + 1 + context_lines)
            if (rel, n) in contexts
        ]
        used += len(rel) + len(text) + 12 + sum(len(x) for x in before + after)
        matches.append(
            SearchMatch(
                path=rel, line=line_no, text=text, context_before=before, context_after=after
            )
        )
        if len(matches) >= max_matches or used >= max_bytes:
            truncated = True
            break
    return SearchResult(
        query=query, matches=matches, truncated=truncated, scanned_files=len(files_seen)
    )


def search_local(
    target: Path,
    query: str,
    *,
    regex: bool = False,
    case_sensitive: bool = False,
    max_matches: int = 50,
    glob: str | None = None,
    context_lines: int = 0,
    include_hidden: bool = False,
    max_bytes: int = 6144,
) -> SearchResult:
    """Prefer ripgrep --json when installed; otherwise fall back to os.walk."""
    rg = shutil.which("rg")
    if rg:
        return _search_rg(
            rg,
            target,
            query,
            regex=regex,
            case_sensitive=case_sensitive,
            max_matches=max_matches,
            glob=glob,
            context_lines=context_lines,
            include_hidden=include_hidden,
            max_bytes=max_bytes,
        )
    return _search_python(
        target,
        query,
        regex=regex,
        case_sensitive=case_sensitive,
        max_matches=max_matches,
        glob=glob,
        context_lines=context_lines,
        include_hidden=include_hidden,
        max_bytes=max_bytes,
    )
