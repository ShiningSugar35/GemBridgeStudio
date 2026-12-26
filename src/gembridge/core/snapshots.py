"""Content-Addressable Storage (CAS) incremental snapshots and atomic rollback."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import uuid
from collections.abc import Iterable
from pathlib import Path

from gembridge.core.models import SnapshotFileEntry, SnapshotManifest, utc_now_iso
from gembridge.core.security import ensure_within_root, resolve_local_canonical

DEFAULT_CAS_MAX_BYTES = 50 * 1024 * 1024  # 50 MB LRU cap
_HEX64 = frozenset("0123456789abcdef")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".gb_tmp_", dir=str(target.parent))
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _atomic_write_json(target: Path, payload: dict) -> None:
    encoded = (json.dumps(payload, indent=2, ensure_ascii=True) + "\n").encode("utf-8")
    _atomic_write_bytes(target, encoded)


def _is_cas_hash(name: str) -> bool:
    return len(name) == 64 and all(ch in _HEX64 for ch in name)


class CASSnapshotStore:
    """Per-file incremental copy-on-write snapshot store under .gembridge/cas/."""

    def __init__(self, root_path: str | Path, *, max_bytes: int = DEFAULT_CAS_MAX_BYTES) -> None:
        self.root_path = resolve_local_canonical(root_path)
        self.max_bytes = max(1024, int(max_bytes))
        self.cas_dir = self.root_path / ".gembridge" / "cas"
        self.manifests_dir = self.cas_dir / "manifests"
        self.index_path = self.cas_dir / "index.json"
        self._access_seq = 0
        self._ensure_dirs()

    def _ensure_dirs(self) -> None:
        self.cas_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)

    def _load_index(self) -> dict[str, dict[str, int]]:
        if not self.index_path.is_file():
            return {}
        try:
            raw = json.loads(self.index_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                return raw
        except (OSError, json.JSONDecodeError):
            pass
        return {}

    def _save_index(self, index: dict[str, dict[str, int]]) -> None:
        _atomic_write_json(self.index_path, index)

    def _next_tick(self, index: dict[str, dict[str, int]]) -> int:
        max_existing = max((entry.get("tick", 0) for entry in index.values()), default=0)
        self._access_seq = max(self._access_seq, max_existing) + 1
        return self._access_seq

    def blob_path(self, digest: str) -> Path:
        if not _is_cas_hash(digest):
            raise ValueError(f"Invalid SHA-256 digest: {digest!r}")
        return self.cas_dir / digest

    def store_blob(self, data: bytes, *, pinned: set[str] | None = None) -> str:
        """Store raw bytes once under .gembridge/cas/<sha256> and enforce LRU cap."""
        self._ensure_dirs()
        digest = sha256_bytes(data)
        target = self.blob_path(digest)
        index = self._load_index()
        tick = self._next_tick(index)

        if not target.is_file():
            _atomic_write_bytes(target, data)

        index[digest] = {"size": len(data), "tick": tick}
        self._evict_lru(index, pinned=(pinned or set()) | {digest})
        self._save_index(index)
        return digest

    def read_blob(self, digest: str) -> bytes:
        path = self.blob_path(digest)
        if not path.is_file():
            raise FileNotFoundError(f"CAS blob missing or evicted: {digest}")
        data = path.read_bytes()
        if sha256_bytes(data) != digest:
            raise ValueError(f"CAS blob integrity mismatch for {digest}")
        index = self._load_index()
        if digest in index:
            index[digest]["tick"] = self._next_tick(index)
            self._save_index(index)
        return data

    def _sync_index(self, index: dict[str, dict[str, int]]) -> None:
        # Remove stale entries whose files vanished
        for key in list(index.keys()):
            if not _is_cas_hash(key) or not (self.cas_dir / key).is_file():
                index.pop(key, None)
        # Register any orphaned blob files on disk
        for child in self.cas_dir.iterdir():
            if child.is_file() and _is_cas_hash(child.name) and child.name not in index:
                try:
                    stat = child.stat()
                except OSError:
                    continue
                index[child.name] = {"size": stat.st_size, "tick": self._next_tick(index)}

    def _evict_lru(self, index: dict[str, dict[str, int]], *, pinned: set[str]) -> int:
        self._sync_index(index)
        total = sum(entry["size"] for entry in index.values())
        evicted = 0
        if total <= self.max_bytes:
            return 0
        candidates = sorted(
            ((digest, meta) for digest, meta in index.items() if digest not in pinned),
            key=lambda item: item[1].get("tick", 0),
        )
        for digest, meta in candidates:
            if total <= self.max_bytes:
                break
            blob = self.cas_dir / digest
            try:
                blob.unlink(missing_ok=True)
            except OSError:
                continue
            total -= meta["size"]
            index.pop(digest, None)
            evicted += 1
        if evicted:
            self.prune_manifests()
        return evicted

    def total_blob_bytes(self) -> int:
        index = self._load_index()
        self._sync_index(index)
        return sum(entry["size"] for entry in index.values())

    def blob_count(self) -> int:
        index = self._load_index()
        self._sync_index(index)
        return len(index)

    def _rel_posix(self, path: str | Path) -> tuple[Path, str]:
        canon = ensure_within_root(path, self.root_path)
        rel = canon.relative_to(self.root_path).as_posix()
        return canon, rel

    def create_snapshot(
        self,
        paths: Iterable[str | Path],
        *,
        task_id: str | None = None,
        note: str = "",
        snapshot_id: str | None = None,
    ) -> SnapshotManifest:
        """Snapshot only the specified candidate files before modification."""
        self._ensure_dirs()
        snap_id = snapshot_id or f"snap_{uuid.uuid4().hex[:12]}"
        entries: list[SnapshotFileEntry] = []
        seen_rel: set[str] = set()
        pinned: set[str] = set()

        for raw_path in paths:
            canon, rel = self._rel_posix(raw_path)
            if rel in seen_rel:
                continue
            seen_rel.add(rel)

            if canon.is_file():
                data = canon.read_bytes()
                digest = self.store_blob(data, pinned=pinned)
                pinned.add(digest)
                mode = canon.stat().st_mode
                entries.append(
                    SnapshotFileEntry(
                        rel_path=rel,
                        existed_before=True,
                        sha256_before=digest,
                        size_before=len(data),
                        mode_before=mode,
                    )
                )
            else:
                entries.append(
                    SnapshotFileEntry(
                        rel_path=rel,
                        existed_before=False,
                    )
                )

        manifest = SnapshotManifest(
            snapshot_id=snap_id,
            task_id=task_id,
            root_path=str(self.root_path),
            created_at=utc_now_iso(),
            note=note,
            entries=entries,
        )
        self._save_manifest(manifest)
        self.prune_manifests()
        return manifest

    def prune_manifests(self, max_manifests: int = 50) -> int:
        """Drop manifests whose pre-state blobs were evicted, then cap count by oldest."""
        if not self.manifests_dir.is_dir():
            return 0
        valid: list[tuple[str, Path]] = []
        removed = 0
        for path in sorted(self.manifests_dir.glob("*.json")):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                manifest = SnapshotManifest.model_validate(raw)
            except (OSError, json.JSONDecodeError, ValueError):
                continue
            broken = False
            for entry in manifest.entries:
                if entry.existed_before:
                    digest = entry.sha256_before or ""
                    if not _is_cas_hash(digest) or not (self.cas_dir / digest).is_file():
                        broken = True
                        break
            if broken:
                try:
                    path.unlink(missing_ok=True)
                    removed += 1
                except OSError:
                    pass
            else:
                try:
                    mtime = path.stat().st_mtime
                except OSError:
                    mtime = 0.0
                valid.append((f"{manifest.created_at or ''}|{mtime:.6f}", path))
        limit = max(0, int(max_manifests))
        if len(valid) > limit:
            valid.sort(key=lambda item: item[0])
            for _, old_path in valid[: len(valid) - limit]:
                try:
                    old_path.unlink(missing_ok=True)
                    removed += 1
                except OSError:
                    continue
        return removed

    def record_post_state(
        self,
        snapshot_id: str,
        *,
        extra_paths: Iterable[str | Path] = (),
    ) -> SnapshotManifest:
        """Update manifest with post-operation SHA-256 digests."""
        manifest = self.load_manifest(snapshot_id)
        by_rel = {entry.rel_path: entry for entry in manifest.entries}
        for raw_path in extra_paths:
            _, rel = self._rel_posix(raw_path)
            if rel not in by_rel:
                entry = SnapshotFileEntry(rel_path=rel, existed_before=False)
                manifest.entries.append(entry)
                by_rel[rel] = entry

        for entry in manifest.entries:
            canon = ensure_within_root(self.root_path / entry.rel_path, self.root_path)
            if canon.is_file():
                entry.existed_after = True
                entry.sha256_after = sha256_file(canon)
            else:
                entry.existed_after = False
                entry.sha256_after = None

        self._save_manifest(manifest)
        return manifest

    def _manifest_path(self, snapshot_id: str) -> Path:
        if not snapshot_id or "/" in snapshot_id or "\\" in snapshot_id or ".." in snapshot_id:
            raise ValueError(f"Invalid snapshot_id: {snapshot_id!r}")
        return self.manifests_dir / f"{snapshot_id}.json"

    def _save_manifest(self, manifest: SnapshotManifest) -> None:
        _atomic_write_json(self._manifest_path(manifest.snapshot_id), manifest.model_dump())

    def load_manifest(self, snapshot_id: str) -> SnapshotManifest:
        path = self._manifest_path(snapshot_id)
        if not path.is_file():
            raise FileNotFoundError(f"Snapshot manifest not found: {snapshot_id}")
        raw = json.loads(path.read_text(encoding="utf-8"))
        return SnapshotManifest.model_validate(raw)

    def list_manifests(self) -> list[SnapshotManifest]:
        if not self.manifests_dir.is_dir():
            return []
        manifests: list[SnapshotManifest] = []
        for path in sorted(self.manifests_dir.glob("*.json")):
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                manifests.append(SnapshotManifest.model_validate(raw))
            except (OSError, json.JSONDecodeError, ValueError):
                continue
        return manifests

    def rollback(self, snapshot_id: str) -> dict[str, list[str]]:
        """Atomically restore all files recorded in a snapshot manifest."""
        manifest = self.load_manifest(snapshot_id)
        restored: list[str] = []
        deleted: list[str] = []
        skipped: list[str] = []

        # Validate all required blobs before mutating the workspace
        pending_writes: list[tuple[Path, str, bytes, int | None]] = []
        for entry in manifest.entries:
            canon = ensure_within_root(self.root_path / entry.rel_path, self.root_path)
            if entry.existed_before:
                if entry.sha256_before is None:
                    raise ValueError(f"Snapshot entry missing sha256_before: {entry.rel_path}")
                # Skip disk write if already identical
                if canon.is_file() and sha256_file(canon) == entry.sha256_before:
                    skipped.append(entry.rel_path)
                    continue
                data = self.read_blob(entry.sha256_before)
                pending_writes.append((canon, entry.rel_path, data, entry.mode_before))

        for canon, rel, data, mode in pending_writes:
            _atomic_write_bytes(canon, data)
            if mode is not None and os.name != "nt":
                try:
                    os.chmod(canon, mode)
                except OSError:
                    pass
            restored.append(rel)

        for entry in manifest.entries:
            if not entry.existed_before:
                canon = ensure_within_root(self.root_path / entry.rel_path, self.root_path)
                if canon.is_file() or canon.is_symlink():
                    canon.unlink(missing_ok=True)
                    deleted.append(entry.rel_path)
                else:
                    skipped.append(entry.rel_path)

        return {"restored": restored, "deleted": deleted, "skipped": skipped}
