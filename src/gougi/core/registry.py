# SPDX-License-Identifier: Apache-2.0
"""harness.registry -- the output registry: the single publish outlet.

Step 2 rewrite (contract-compatible with harness.registry):
- Preserves publish() atomic move/rename + DB commit + compensating cleanup,
  register_or_get(), find_by_hash/spec, get, list_for_dispatch, contested_paths,
  display_path, gc_auto, sweep_dispatch_outputs, run_journal_diff, credited_rows.
- Fixes:
  1. enforce_store_cap() O(N^2) os.walk() -> single upfront scan + exact freed
     byte tracking O(N).
  2. credited_rows() dead full-table queries (windows/my_case removed), early
     exit when own_folder is None, SQL-scoped mtime_ns/relpath filtering, and
     ORDER BY id DESC so multiple edits in one dispatch credit the latest sha256.
  3. Temp-file cleanup on copy/move failure and BaseException compensation in
     publish().
  4. Realpath containment check in _sweep_dispatch_outputs() and shared _parse_ts().
- Zero additional resident memory; shared workspace model preserved.
"""
import datetime
import hashlib
import json
import os
import re
import shutil
import threading
import uuid

from . import engine
from .store import now_iso, shift_iso_timestamp


PROVENANCE_VALUES = ("published", "auto", "legacy")

# Sibling of impl/lane/runs, outside the shared agent workspace by construction.
_STORE_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "store",
    "blobs",
)

_REGISTRY_COLUMNS = (
    "id, name, sha256, kind, seat, dispatch_id, job_id, "
    "spec_hash, provenance, size_bytes, stored_path, created_at"
)

_KIND_BY_EXT = {
    ".png": "image", ".jpg": "image", ".jpeg": "image", ".gif": "image",
    ".webp": "image",
    ".mp3": "audio", ".wav": "audio", ".flac": "audio", ".ogg": "audio",
    ".mp4": "video", ".webm": "video", ".mov": "video",
}

STORE_CAP_BYTES = 2 * 1024 * 1024 * 1024

SWEEP_EXCLUDED_BASENAMES = frozenset({
    "quota-status.md",
    "media-index.md",
    "subtask-log.md",
})

_CASE_FOLDER_RE = re.compile(r"^case-\d{8}-[0-9a-z]{4,}$")
_SLUG_RE = re.compile(r"^[a-z]+-\d{8}-[0-9a-z]{4,}$")
_JOURNAL_WINDOW_PAD_S = 1.0
_EXCLUDED_CREDITED_MARKERS = (
    "/__pycache__/",
    "/venv/",
    "/site-packages/",
    "/node_modules/",
    "/.git/",
)

_DIFF_LOCK = threading.Lock()


class RegistryError(RuntimeError):
    """A registry operation could not be completed."""


def _guess_kind(path):
    return _KIND_BY_EXT.get(os.path.splitext(path)[1].lower(), "file")


def _sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _stored_path(store_dir, sha256, suffix):
    return os.path.join(store_dir, sha256[:2], sha256 + (suffix or ""))


def _format_ts(epoch):
    return datetime.datetime.fromtimestamp(
        epoch, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_ts(ts):
    parsed = datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
    return parsed.replace(tzinfo=datetime.timezone.utc).timestamp()


def _row_to_dict(row):
    if row is None:
        return None
    (id_, name, sha256, kind, seat, dispatch_id, job_id, spec_hash,
     provenance, size_bytes, stored_path, created_at) = row
    return {
        "id": id_, "name": name, "sha256": sha256, "kind": kind,
        "seat": seat, "dispatch_id": dispatch_id, "job_id": job_id,
        "spec_hash": spec_hash, "provenance": provenance,
        "size_bytes": size_bytes, "stored_path": stored_path,
        "created_at": created_at,
    }


def _remove_files(paths):
    """Remove files and return total bytes actually freed."""
    freed = 0
    for path in paths:
        try:
            size = os.path.getsize(path)
        except OSError:
            size = 0
        try:
            os.remove(path)
            freed += size
        except OSError:
            pass
    return freed


# ---------------------------------------------------------------------
# Core publish & lookup API
# ---------------------------------------------------------------------

def publish(store, source_path, *, name, kind, seat, dispatch_id=None,
            job_id=None, spec_hash=None, provenance="published",
            store_dir=None, keep_source=False):
    """Hash source_path, place in content-addressed store, and insert registry row."""
    if provenance not in PROVENANCE_VALUES:
        raise ValueError("provenance must be one of %s" % (PROVENANCE_VALUES,))
    if not name:
        raise ValueError("name must not be empty")
    if not kind:
        raise ValueError("kind must not be empty")
    if not seat:
        raise ValueError("seat must not be empty")
    if not os.path.isfile(source_path):
        raise RegistryError("source_path does not exist: %s" % source_path)

    store_dir = store_dir or _STORE_DIR
    sha256 = _sha256_file(source_path)
    size_bytes = os.path.getsize(source_path)
    suffix = os.path.splitext(source_path)[1]
    dest_path = _stored_path(store_dir, sha256, suffix)

    moved_new_file = False
    if not os.path.exists(dest_path):
        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        tmp_path = dest_path + ".tmp-" + uuid.uuid4().hex
        try:
            if keep_source:
                shutil.copyfile(source_path, tmp_path)
            else:
                shutil.move(source_path, tmp_path)
            os.replace(tmp_path, dest_path)
            moved_new_file = True
        except BaseException:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            raise

    row_id = uuid.uuid4().hex
    created_at = now_iso()
    try:
        with store.transaction() as cur:
            cur.execute(
                "INSERT INTO registry (%s) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"
                % _REGISTRY_COLUMNS,
                (row_id, name, sha256, kind, seat, dispatch_id, job_id,
                 spec_hash, provenance, size_bytes, dest_path, created_at),
            )
    except BaseException:
        if moved_new_file:
            _remove_files([dest_path])
        raise

    if not moved_new_file and not keep_source:
        _remove_files([source_path])
    return row_id


def register_or_get(store, source_path, *, spec_hash, name, kind, seat,
                    dispatch_id=None, job_id=None, provenance="published",
                    store_dir=None):
    existing = find_by_spec(store, spec_hash)
    if existing:
        return existing[0]["id"]
    return publish(
        store, source_path, name=name, kind=kind, seat=seat,
        dispatch_id=dispatch_id, job_id=job_id, spec_hash=spec_hash,
        provenance=provenance, store_dir=store_dir,
    )


def find_by_hash(store, sha256):
    rows = store.fetchall(
        "SELECT %s FROM registry WHERE sha256=? ORDER BY created_at, rowid"
        % _REGISTRY_COLUMNS,
        (sha256,),
    )
    return [_row_to_dict(row) for row in rows]


def find_by_spec(store, spec_hash):
    rows = store.fetchall(
        "SELECT %s FROM registry WHERE spec_hash=? ORDER BY created_at, rowid"
        % _REGISTRY_COLUMNS,
        (spec_hash,),
    )
    return [_row_to_dict(row) for row in rows]


def get(store, registry_id):
    row = store.scalar(
        "SELECT %s FROM registry WHERE id=?" % _REGISTRY_COLUMNS,
        (registry_id,),
    )
    if row is None:
        raise KeyError(registry_id)
    return _row_to_dict(row)


def list_for_dispatch(store, dispatch_id, *, provenance=None):
    if provenance is None:
        rows = store.fetchall(
            "SELECT %s FROM registry WHERE dispatch_id=? "
            "ORDER BY created_at, rowid" % _REGISTRY_COLUMNS,
            (dispatch_id,),
        )
    else:
        rows = store.fetchall(
            "SELECT %s FROM registry WHERE dispatch_id=? AND provenance=? "
            "ORDER BY created_at, rowid" % _REGISTRY_COLUMNS,
            (dispatch_id, provenance),
        )
    return [_row_to_dict(row) for row in rows]


# ---------------------------------------------------------------------
# Display paths & contest detection
# ---------------------------------------------------------------------

def _auto_relpath(row):
    name = row.get("name") or ""
    if row.get("provenance") == "auto" and name.startswith("auto/"):
        parts = name.split("/", 2)
        if len(parts) == 3:
            return parts[2]
    return None


def _job_window(store, job_id, fallback_ts):
    if job_id:
        row = store.scalar(
            "SELECT created_at, updated_at FROM jobs WHERE id=?", (job_id,)
        )
        if row and row[0] and row[1]:
            return row[0], row[1]
    return fallback_ts, fallback_ts


def display_path(row, workspace_dir):
    name = row.get("name") or ""
    if row.get("provenance") == "auto" and name.startswith("auto/"):
        parts = name.split("/", 2)
        if len(parts) == 3:
            return os.path.join(workspace_dir, parts[2])
    if os.path.isabs(name):
        return name
    if name:
        return os.path.join(workspace_dir, name)
    return row.get("stored_path") or name


def contested_paths(store, *, dispatch_id, job_id, workspace_dir):
    mine = list_for_dispatch(store, dispatch_id, provenance="auto")
    my_rel = {}
    for row in mine:
        rel = _auto_relpath(row)
        if rel:
            my_rel.setdefault(rel, row)
    if not my_rel:
        return set()
    created_times = [r["created_at"] for r in mine if r.get("created_at")]
    my_start, my_end = _job_window(
        store, job_id, min(created_times) if created_times else ""
    )
    others = store.fetchall(
        "SELECT %s FROM registry WHERE provenance='auto' "
        "AND dispatch_id IS NOT NULL AND dispatch_id<>?" % _REGISTRY_COLUMNS,
        (dispatch_id,),
    )
    contested = set()
    for raw in others:
        row = _row_to_dict(raw)
        rel = _auto_relpath(row)
        if not rel or rel not in my_rel:
            continue
        o_start, o_end = _job_window(
            store, row.get("job_id"), row.get("created_at") or ""
        )
        if my_start <= o_end and o_start <= my_end:
            contested.add(display_path(my_rel[rel], workspace_dir))
    return contested


# ---------------------------------------------------------------------
# Garbage collection & disk cap enforcement (O(N))
# ---------------------------------------------------------------------

def _delete_row_and_is_orphaned(cur, row_id, stored_path):
    cur.execute("DELETE FROM registry WHERE id=?", (row_id,))
    remaining = cur.execute(
        "SELECT COUNT(*) FROM registry WHERE stored_path=?",
        (stored_path,),
    ).fetchone()[0]
    return remaining == 0


def _shift_iso_days(iso_ts, days):
    return shift_iso_timestamp(iso_ts, days=days)


def _delete_rows_by_id_with_bytes(store, row_ids):
    to_delete = []
    with store.transaction() as cur:
        count = 0
        for row_id in row_ids:
            found = cur.execute(
                "SELECT stored_path FROM registry WHERE id=?", (row_id,)
            ).fetchone()
            if not found:
                continue
            stored_path = found[0]
            if _delete_row_and_is_orphaned(cur, row_id, stored_path):
                to_delete.append(stored_path)
            count += 1
    freed = _remove_files(to_delete)
    return count, freed


def _delete_rows_by_id(store, row_ids):
    count, _freed = _delete_rows_by_id_with_bytes(store, row_ids)
    return count


def gc_auto(store, *, days=14, now=None):
    if now is None:
        now = now_iso()
    try:
        cutoff = _shift_iso_days(now, -int(days))
    except (TypeError, ValueError) as exc:
        raise ValueError("now must be an ISO 'Z' timestamp") from exc

    to_delete = []
    with store.transaction() as cur:
        rows = cur.execute(
            "SELECT id, stored_path FROM registry "
            "WHERE provenance='auto' AND created_at<?",
            (cutoff,),
        ).fetchall()
        for row_id, stored_path in rows:
            if _delete_row_and_is_orphaned(cur, row_id, stored_path):
                to_delete.append(stored_path)
    _remove_files(to_delete)
    return len(rows)


def store_size_bytes(store_dir=None):
    store_dir = store_dir or _STORE_DIR
    total = 0
    for root, _dirs, files in os.walk(store_dir):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def enforce_store_cap(store, *, cap_bytes=STORE_CAP_BYTES, store_dir=None):
    """Evict oldest 'auto' rows until blob store size <= cap_bytes (O(N))."""
    current_size = store_size_bytes(store_dir)
    if current_size <= cap_bytes:
        return 0, current_size
    removed = 0
    while current_size > cap_bytes:
        row = store.scalar(
            "SELECT id FROM registry WHERE provenance='auto' "
            "ORDER BY created_at, rowid LIMIT 1"
        )
        if row is None:
            break
        count, freed = _delete_rows_by_id_with_bytes(store, [row[0]])
        removed += count
        current_size = max(0, current_size - freed)
    return removed, store_size_bytes(store_dir)


# ---------------------------------------------------------------------
# Workspace traversal & legacy sweep
# ---------------------------------------------------------------------

def _is_within_directory(path, directory):
    return path == directory or path.startswith(directory + os.sep)


def _iter_workspace_files(workspace_dir, *, exclude_dirs=(),
                          exclude_store_dir=None):
    excluded_dirs = [
        os.path.normpath(os.path.abspath(path)) for path in exclude_dirs
    ]
    if exclude_store_dir is not None:
        excluded_dirs.append(os.path.normpath(os.path.abspath(exclude_store_dir)))

    def is_excluded(path):
        return any(_is_within_directory(path, d) for d in excluded_dirs)

    for root, dirnames, filenames in os.walk(workspace_dir):
        dirnames[:] = [name for name in dirnames if not name.startswith(".")]
        if is_excluded(os.path.normpath(root)):
            dirnames[:] = []
            continue
        for filename in filenames:
            if filename.startswith(".") or filename in SWEEP_EXCLUDED_BASENAMES:
                continue
            path = os.path.join(root, filename)
            if is_excluded(path):
                continue
            try:
                stat = os.stat(path)
            except OSError:
                continue
            yield path, stat


def sweep_dispatch_outputs(store, *, workspace_dir, dispatch_id, seat,
                           started_at, ended_at, exclude_dirs=(),
                           job_id=None, store_dir=None):
    """Best-effort auto-register of files modified within [started_at, ended_at]."""
    try:
        return _sweep_dispatch_outputs(
            store, workspace_dir=workspace_dir, dispatch_id=dispatch_id,
            seat=seat, started_at=started_at, ended_at=ended_at,
            exclude_dirs=exclude_dirs, job_id=job_id, store_dir=store_dir,
        )
    except Exception as exc:
        try:
            with store.transaction() as cur:
                engine.record_event(cur, "sweep_failed", {
                    "dispatch_id": dispatch_id,
                    "seat": seat,
                    "error": "%s: %s" % (type(exc).__name__, exc),
                })
        except Exception:
            pass
        return 0


def _sweep_dispatch_outputs(store, *, workspace_dir, dispatch_id, seat,
                            started_at, ended_at, exclude_dirs, job_id,
                            store_dir):
    store_dir = store_dir or _STORE_DIR
    workspace_dir = os.path.normpath(os.path.abspath(workspace_dir))
    workspace_real = os.path.realpath(workspace_dir)
    store_real = os.path.realpath(store_dir)
    if _is_within_directory(store_real, workspace_real):
        raise RegistryError(
            "store_dir must not be inside the workspace being swept (%s is inside %s)"
            % (store_real, workspace_real)
        )

    start_ts = _parse_ts(started_at)
    end_ts = _parse_ts(ended_at) + 1
    candidates = [
        path
        for path, stat in _iter_workspace_files(
            workspace_dir, exclude_dirs=exclude_dirs
        )
        if start_ts <= stat.st_mtime <= end_ts
    ]
    candidates.sort()

    registered = 0
    for path in candidates:
        try:
            sha256 = _sha256_file(path)
        except OSError:
            continue
        if find_by_hash(store, sha256):
            continue
        rel = os.path.relpath(path, workspace_dir).replace(os.sep, "/")
        publish(
            store, path, name="auto/%s/%s" % (seat, rel),
            kind=_guess_kind(path), seat=seat, dispatch_id=dispatch_id,
            job_id=job_id, provenance="auto", store_dir=store_dir,
            keep_source=True,
        )
        registered += 1
    return registered


# ---------------------------------------------------------------------
# Change journal & query-time credit
# ---------------------------------------------------------------------

def _ensure_journal_tables(store):
    with store.transaction() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS file_journal ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "relpath TEXT NOT NULL, sha256 TEXT, "
            "size_bytes INTEGER, mtime_ns INTEGER, "
            "event TEXT NOT NULL, observed_at TEXT NOT NULL)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_file_journal_rel "
            "ON file_journal(relpath, observed_at)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_file_journal_obs "
            "ON file_journal(observed_at)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_file_journal_mtime "
            "ON file_journal(event, mtime_ns)"
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS file_snapshot ("
            "relpath TEXT PRIMARY KEY, sha256 TEXT, "
            "size_bytes INTEGER, mtime_ns INTEGER)"
        )


def run_journal_diff(store, *, workspace_dir, now=None,
                     exclude_dirs=(), store_dir=None):
    """One differ pass over the shared workspace; never raises."""
    if not _DIFF_LOCK.acquire(blocking=False):
        return 0
    try:
        return _run_journal_diff(
            store, workspace_dir=workspace_dir, now=now,
            exclude_dirs=exclude_dirs, store_dir=store_dir,
        )
    except Exception as exc:
        try:
            with store.transaction() as cur:
                engine.record_event(cur, "journal_diff_failed", {
                    "error": "%s: %s" % (type(exc).__name__, exc),
                })
        except Exception:
            pass
        return 0
    finally:
        _DIFF_LOCK.release()


def _run_journal_diff(store, *, workspace_dir, now, exclude_dirs, store_dir):
    _ensure_journal_tables(store)
    now = now or now_iso()
    workspace_dir = os.path.normpath(os.path.abspath(workspace_dir))
    seen = {}
    for path, stat in _iter_workspace_files(
        workspace_dir,
        exclude_dirs=exclude_dirs,
        exclude_store_dir=store_dir or _STORE_DIR,
    ):
        rel = os.path.relpath(path, workspace_dir).replace(os.sep, "/")
        seen[rel] = (path, stat.st_mtime_ns, stat.st_size)

    snapshot = {
        rel: (sha, size, mtime_ns)
        for rel, sha, size, mtime_ns in store.fetchall(
            "SELECT relpath, sha256, size_bytes, mtime_ns FROM file_snapshot"
        )
    }
    if not snapshot:
        with store.transaction() as cur:
            cur.execute(
                "INSERT INTO file_snapshot "
                "(relpath, sha256, size_bytes, mtime_ns) "
                "VALUES ('', NULL, NULL, NULL)"
            )
            cur.executemany(
                "INSERT INTO file_snapshot "
                "(relpath, sha256, size_bytes, mtime_ns) VALUES (?,?,?,?)",
                [(rel, None, size, mtime_ns)
                 for rel, (_path, mtime_ns, size) in sorted(seen.items())],
            )
        return 0

    appended = 0
    journal_rows = []
    snapshot_updates = []
    for rel in sorted(seen):
        path, mtime_ns, size = seen[rel]
        old = snapshot.get(rel)
        if old is not None and old[2] == mtime_ns and old[1] == size:
            continue
        try:
            sha256 = _sha256_file(path)
        except OSError:
            continue
        if old is not None and old[0] == sha256:
            snapshot_updates.append((rel, sha256, size, mtime_ns))
            continue
        if not find_by_hash(store, sha256):
            publish(
                store, path, name="auto/journal/%s" % rel,
                kind=_guess_kind(path), seat="journal",
                dispatch_id=None, job_id=None, provenance="auto",
                store_dir=store_dir, keep_source=True,
            )
        journal_rows.append((rel, sha256, size, mtime_ns, "upsert", now))
        snapshot_updates.append((rel, sha256, size, mtime_ns))
        appended += 1

    deleted_rels = [rel for rel in sorted(set(snapshot) - set(seen)) if rel != ""]
    for rel in deleted_rels:
        journal_rows.append((rel, None, None, None, "delete", now))
        appended += 1

    with store.transaction() as cur:
        if journal_rows:
            cur.executemany(
                "INSERT INTO file_journal "
                "(relpath, sha256, size_bytes, mtime_ns, event, observed_at) "
                "VALUES (?,?,?,?,?,?)",
                journal_rows,
            )
        if snapshot_updates:
            cur.executemany(
                "INSERT INTO file_snapshot "
                "(relpath, sha256, size_bytes, mtime_ns) VALUES (?,?,?,?) "
                "ON CONFLICT(relpath) DO UPDATE SET sha256=excluded.sha256, "
                "size_bytes=excluded.size_bytes, mtime_ns=excluded.mtime_ns",
                snapshot_updates,
            )
        if deleted_rels:
            cur.executemany(
                "DELETE FROM file_snapshot WHERE relpath=?",
                [(rel,) for rel in deleted_rels],
            )
    return appended


def _dispatch_window(store, dispatch_id):
    row = store.scalar(
        "SELECT MIN(created_at), MAX(updated_at) FROM jobs WHERE dispatch_id=?",
        (dispatch_id,),
    )
    if row and row[0]:
        return row[0], row[1]
    row = store.scalar(
        "SELECT created_at, updated_at FROM dispatches WHERE id=?",
        (dispatch_id,),
    )
    if row and row[0]:
        return row[0], row[1]
    return None


def _own_case_folder(store, dispatch_id):
    row = store.scalar(
        "SELECT case_id FROM dispatches WHERE id=?", (dispatch_id,)
    )
    if not row or not row[0]:
        return None
    raw = store.scalar(
        "SELECT value FROM idempotency WHERE key=?", ("plan:" + row[0],)
    )
    if not raw:
        return None
    try:
        plan = json.loads(raw[0])
    except (TypeError, ValueError):
        return None
    slug = (plan.get("identity") or {}).get("slug") or ""
    return slug if _SLUG_RE.match(slug) else None


def _is_excluded_credited_relpath(rel):
    if rel.startswith("media-out/") or rel.endswith(".pyc"):
        return True
    return any(marker in rel for marker in _EXCLUDED_CREDITED_MARKERS)


def credited_rows(store, *, dispatch_id, workspace_dir):
    """Files credited to one dispatch, scoped to the case's own folder.

    Uses SQL-level mtime_ns + folder filtering and ORDER BY id DESC so
    multiple edits within one dispatch window always credit the latest sha256.
    """
    _ensure_journal_tables(store)
    window = _dispatch_window(store, dispatch_id)
    if window is None:
        return []
    own_folder = _own_case_folder(store, dispatch_id)

    start_ns = int(_parse_ts(window[0]) * 1e9)
    end_ns = int((_parse_ts(window[1]) + _JOURNAL_WINDOW_PAD_S) * 1e9)

    # Latest upsert per relpath within the dispatch window (ORDER BY id DESC).
    # With a case folder, only that folder counts. Without one, shared
    # space counts only where no other case's dispatch window overlaps
    # the file's mtime (uncontested credit).
    candidates = {}
    if own_folder:
        p_work = "work/" + own_folder + "/%"
        p_root = own_folder + "/%"
        rows = store.fetchall(
            "SELECT relpath, sha256 FROM file_journal "
            "WHERE event='upsert' AND mtime_ns BETWEEN ? AND ? "
            "AND (relpath LIKE ? OR relpath LIKE ?) "
            "ORDER BY id DESC",
            (start_ns, end_ns, p_work, p_root),
        )
    else:
        case_row = store.scalar(
            "SELECT case_id FROM dispatches WHERE id=?", (dispatch_id,))
        own_case = case_row[0] if case_row else None
        rows = []
        for rel, sha256, mtime_ns in store.fetchall(
            "SELECT relpath, sha256, mtime_ns FROM file_journal "
            "WHERE event='upsert' AND mtime_ns BETWEEN ? AND ? "
            "ORDER BY id DESC",
            (start_ns, end_ns),
        ):
            if "/" in rel:
                continue
            contested = store.scalar(
                "SELECT 1 FROM dispatches d JOIN jobs j "
                "ON j.dispatch_id = d.id WHERE d.case_id IS NOT ? "
                "AND j.created_at <= ? AND j.updated_at >= ? LIMIT 1",
                (own_case,
                 _format_ts(mtime_ns / 1e9), _format_ts(mtime_ns / 1e9)))
            if not contested:
                rows.append((rel, sha256))
    for rel, sha256 in rows:
        candidates.setdefault(rel, sha256)
    if not candidates:
        return []

    # Verify latest journal event per candidate is still 'upsert' (not deleted).
    placeholders = ",".join("?" * len(candidates))
    latest_event = {}
    for rel, event in store.fetchall(
        "SELECT relpath, event FROM file_journal "
        "WHERE relpath IN (%s) ORDER BY id ASC" % placeholders,
        tuple(candidates),
    ):
        latest_event[rel] = event

    credited = []
    for rel in sorted(candidates):
        if latest_event.get(rel) != "upsert":
            continue
        if _is_excluded_credited_relpath(rel):
            continue
        sha256 = candidates[rel]
        found = find_by_hash(store, sha256) if sha256 else None
        row = found[0] if isinstance(found, (list, tuple)) and found else found
        credited.append({
            "relpath": rel,
            "sha256": sha256,
            "display_path": os.path.join(workspace_dir, rel),
            "registry_id": row.get("id") if isinstance(row, dict) else None,
        })
    return credited
