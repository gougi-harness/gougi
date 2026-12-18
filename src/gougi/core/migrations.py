# SPDX-License-Identifier: Apache-2.0
"""SQLite schema for the harness core (design v2). Single source of truth:
cases, dispatches, jobs, outbox, inbox, channel_cursors, system_flags,
lane_runtime, idempotency, events.

cases carries the per-root-case control data (design v2 section 7):
declaration (chain limits), budget_used_tokens / budget_cap_tokens and
blocked_from (status to restore when a BLOCKED case is released). Schema v6
adds cases.phase: the orchestration pipeline state (PLAN, DRAFT, WORK,
FINALIZE, CLOSED) of work cases; non-pipeline cases keep it NULL.
"""
SCHEMA_VERSION = 10

SCHEMA = """
CREATE TABLE IF NOT EXISTS cases (
    id TEXT PRIMARY KEY,
    version INTEGER NOT NULL DEFAULT 0,
    root_id TEXT,
    owner_user_id TEXT,
    status TEXT NOT NULL,
    state_reason TEXT,
    declaration TEXT,
    budget_used_tokens INTEGER NOT NULL DEFAULT 0,
    budget_cap_tokens INTEGER NOT NULL DEFAULT 0,
    blocked_from TEXT,
    phase TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dispatches (
    id TEXT PRIMARY KEY,
    case_id TEXT NOT NULL,
    source_turn_id TEXT NOT NULL,
    target_user_id TEXT,
    input_ref TEXT NOT NULL,
    status TEXT NOT NULL,
    result TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (case_id) REFERENCES cases(id)
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    dispatch_id TEXT,
    job_type TEXT NOT NULL,
    status TEXT NOT NULL,
    lease_epoch INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_expires_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    quota_defers INTEGER NOT NULL DEFAULT 0,
    recovery_mode TEXT NOT NULL DEFAULT 'restart',
    hard_deadline TEXT,
    result TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    id TEXT PRIMARY KEY,
    case_id TEXT,
    record_type TEXT NOT NULL,
    record_id TEXT NOT NULL,
    dispatch_id TEXT,
    channel_id TEXT,
    message TEXT NOT NULL,
    props TEXT NOT NULL,
    created_at TEXT NOT NULL,
    sent INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS inbox (
    mm_post_id TEXT PRIMARY KEY,
    channel_id TEXT,
    cursor TEXT,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_cursors (
    channel_id TEXT PRIMARY KEY,
    cursor TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS system_flags (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lane_runtime (
    lane_name TEXT PRIMARY KEY,
    cooldown_until TEXT,
    budget_used_tokens INTEGER NOT NULL DEFAULT 0,
    budget_cap_tokens INTEGER NOT NULL DEFAULT 0,
    cooldown_streak INTEGER NOT NULL DEFAULT 0,
    cooldown_kind TEXT
);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS idempotency (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS registry (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    kind TEXT NOT NULL,
    seat TEXT NOT NULL,
    dispatch_id TEXT,
    job_id TEXT,
    spec_hash TEXT,
    provenance TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    stored_path TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_registry_sha256 ON registry(sha256);
CREATE INDEX IF NOT EXISTS idx_registry_spec_hash ON registry(spec_hash);
CREATE INDEX IF NOT EXISTS idx_registry_dispatch_id ON registry(dispatch_id);
CREATE INDEX IF NOT EXISTS idx_registry_provenance_created_at
    ON registry(provenance, created_at);
CREATE TABLE IF NOT EXISTS plan_nodes (
    case_id        TEXT NOT NULL,
    plan_rev       INTEGER NOT NULL,
    node_id        TEXT NOT NULL,
    seq            INTEGER NOT NULL,
    seat           TEXT NOT NULL,
    participation  TEXT NOT NULL,
    status         TEXT NOT NULL,
    attempt        INTEGER NOT NULL DEFAULT 0,
    dispatch_id    TEXT,
    input_snapshot TEXT,
    reason         TEXT,
    ready_at TEXT, started_at TEXT, ended_at TEXT, updated_at TEXT NOT NULL,
    PRIMARY KEY (case_id, plan_rev, node_id)
);
CREATE TABLE IF NOT EXISTS artifact_commits (
    case_id      TEXT NOT NULL,
    plan_rev     INTEGER NOT NULL,
    artifact_id  TEXT NOT NULL,
    attempt      INTEGER NOT NULL,
    registry_id  TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    path         TEXT NOT NULL,
    stored_path  TEXT,
    committed_at TEXT NOT NULL,
    superseded   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (case_id, plan_rev, artifact_id, attempt)
);
CREATE INDEX IF NOT EXISTS ix_commits_live
    ON artifact_commits(case_id, plan_rev, superseded);
CREATE TABLE IF NOT EXISTS audit_events (
    id TEXT PRIMARY KEY,
    case_id TEXT NOT NULL,
    plan_rev INTEGER,
    node_id TEXT,
    dispatch_id TEXT,
    attempt INTEGER,
    kind TEXT NOT NULL,
    severity TEXT NOT NULL,
    path TEXT,
    sha256 TEXT,
    registry_id TEXT,
    detail TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_audit_case ON audit_events(case_id, kind);
"""

# Incremental migrations for databases created before SCHEMA_VERSION.
# Each key is the version the statements upgrade TO; they must be idempotent
# in effect because a crash between ALTER and version bump replays them.
MIGRATIONS = {
    3: (
        "ALTER TABLE cases ADD COLUMN declaration TEXT",
        "ALTER TABLE cases ADD COLUMN budget_used_tokens INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE cases ADD COLUMN budget_cap_tokens INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE cases ADD COLUMN blocked_from TEXT",
    ),
    # registry's gen/publish output outlet (design-amendment-20261207.md
    # step 2). CREATE TABLE/INDEX IF NOT EXISTS are naturally idempotent,
    # and the same statements also live in SCHEMA for a brand-new database.
    4: (
        "CREATE TABLE IF NOT EXISTS registry ("
        "id TEXT PRIMARY KEY, name TEXT NOT NULL, sha256 TEXT NOT NULL, "
        "kind TEXT NOT NULL, seat TEXT NOT NULL, dispatch_id TEXT, "
        "job_id TEXT, spec_hash TEXT, provenance TEXT NOT NULL, "
        "size_bytes INTEGER NOT NULL, stored_path TEXT NOT NULL, "
        "created_at TEXT NOT NULL)",
        "CREATE INDEX IF NOT EXISTS idx_registry_sha256 ON registry(sha256)",
        "CREATE INDEX IF NOT EXISTS idx_registry_spec_hash ON registry(spec_hash)",
        "CREATE INDEX IF NOT EXISTS idx_registry_dispatch_id ON registry(dispatch_id)",
        "CREATE INDEX IF NOT EXISTS idx_registry_provenance_created_at "
        "ON registry(provenance, created_at)",
    ),
    5: (),  # media tables are not part of the public core
    # cases.phase: the orchestration pipeline state (contract 2026-12-07).
    # Plain ADD COLUMN; the store's migration runner skips it when the
    # column already exists (crash between ALTER and version bump).
    6: (
        "ALTER TABLE cases ADD COLUMN phase TEXT",
    ),
    # plan v2 stage 1 (design §3.1): node states and artifact commits
    # for the dataflow gate. CREATE IF NOT EXISTS keeps the replay
    # after a crash between DDL and version bump harmless.
    7: (
        "CREATE TABLE IF NOT EXISTS plan_nodes ("
        "case_id TEXT NOT NULL, plan_rev INTEGER NOT NULL, "
        "node_id TEXT NOT NULL, seq INTEGER NOT NULL, "
        "seat TEXT NOT NULL, participation TEXT NOT NULL, "
        "status TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 0, "
        "dispatch_id TEXT, input_snapshot TEXT, reason TEXT, "
        "ready_at TEXT, started_at TEXT, ended_at TEXT, "
        "updated_at TEXT NOT NULL, "
        "PRIMARY KEY (case_id, plan_rev, node_id))",
        "CREATE TABLE IF NOT EXISTS artifact_commits ("
        "case_id TEXT NOT NULL, plan_rev INTEGER NOT NULL, "
        "artifact_id TEXT NOT NULL, attempt INTEGER NOT NULL, "
        "registry_id TEXT NOT NULL, sha256 TEXT NOT NULL, "
        "path TEXT NOT NULL, stored_path TEXT, "
        "committed_at TEXT NOT NULL, "
        "superseded INTEGER NOT NULL DEFAULT 0, "
        "PRIMARY KEY (case_id, plan_rev, artifact_id, attempt))",
        "CREATE INDEX IF NOT EXISTS ix_commits_live "
        "ON artifact_commits(case_id, plan_rev, superseded)",
    ),
    8: (
        "CREATE TABLE IF NOT EXISTS audit_events ("
        "id TEXT PRIMARY KEY, case_id TEXT NOT NULL, "
        "plan_rev INTEGER, node_id TEXT, dispatch_id TEXT, "
        "attempt INTEGER, kind TEXT NOT NULL, severity TEXT NOT NULL, "
        "path TEXT, sha256 TEXT, registry_id TEXT, detail TEXT, "
        "created_at TEXT NOT NULL)",
        "CREATE INDEX IF NOT EXISTS ix_audit_case "
        "ON audit_events(case_id, kind)",
    ),
    # quota-streak (2026-12-10): consecutive-cooldown streak per lane
    # (escalating parks for long exhaustions) and per-job quota defer
    # count (escalation out of the defer loop). Plain ADD COLUMN; the
    # runner skips columns that already exist.
    9: (
        "ALTER TABLE lane_runtime ADD COLUMN cooldown_streak "
        "INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE lane_runtime ADD COLUMN cooldown_kind TEXT",
        "ALTER TABLE jobs ADD COLUMN quota_defers "
        "INTEGER NOT NULL DEFAULT 0",
    ),
    10: (
        "CREATE INDEX IF NOT EXISTS idx_dispatches_status_case "
        "ON dispatches(status, case_id)",
        "CREATE INDEX IF NOT EXISTS idx_jobs_status_created "
        "ON jobs(status, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_jobs_dispatch_id "
        "ON jobs(dispatch_id)",
        "CREATE INDEX IF NOT EXISTS idx_outbox_sent_created "
        "ON outbox(sent, created_at)",
        "CREATE INDEX IF NOT EXISTS idx_events_kind_ts "
        "ON events(kind, ts)",
    ),
}


def pending_migrations(from_version):
    """Ordered (version, statements) needed to reach SCHEMA_VERSION."""
    upgrades = []
    version = int(from_version)
    while version < SCHEMA_VERSION:
        nxt = version + 1
        if nxt not in MIGRATIONS:
            raise RuntimeError(
                "no migration path from schema version %s to %s"
                % (version, SCHEMA_VERSION))
        upgrades.append((nxt, MIGRATIONS[nxt]))
        version = nxt
    return upgrades
