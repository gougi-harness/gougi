-- execution_traces: dispatch_id をキーにした「実行内イベント」追記専用ログ
--
-- 設計書 v2 §1 により「events は監査ログで再構築には使わない」とされているため、
-- 本テーブルは events とは完全に別物の新設テーブルとして置く（再構成専用）。
-- UPDATE / DELETE は想定しない（追記専用）。アプリ側でも UPDATE/DELETE 文を発行しない。
--
-- 対象: SQLite（当面）。PostgreSQL 移行時の差分は末尾コメント参照。

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS execution_traces (
    -- グローバル挿入順。デバッグ・障害調査用（ビジネスキーとしては使わない）。
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,

    -- dispatches.id への参照。
    -- 注意: 設計書 v2 は §1 のテーブル一覧で dispatches と jobs を別テーブルとして
    -- 列挙しているが、どちらが lease_epoch を保持する実体で、dispatch_id が
    -- jobs 側の再試行（attempt）単位とどう対応するかは本文に明記がない。
    -- 本モジュールは「dispatch_id は再試行をまたいで不変の識別子であり、
    -- lease_epoch が試行の世代を区別する」という前提で設計している。
    -- この前提は dispatches/jobs の最終スキーマ確定時に要確認（納品メッセージ側で指摘）。
    dispatch_id         TEXT    NOT NULL,

    -- 書き込み時点でライターが保持していたリースの世代番号。
    -- フェンシング方針: 書き込み時点では古い世代を拒否しない（下記モジュール側コメント参照）。
    -- 正本となる世代は読み手が dispatches.lease_epoch（終端時）または
    -- MAX(lease_epoch)（実行中）から決定する。
    lease_epoch         INTEGER NOT NULL,

    -- dispatch_id 内での出来事の順序。1 始まり、欠番なし。
    -- UNIQUE(dispatch_id, seq) により同一 seq の二重採番を防ぐ。
    seq                 INTEGER NOT NULL,

    -- イベント種別。拡張可能な文字列（CHECK制約はかけない。
    -- 既知の値は execution_traces.py の KNOWN_EVENT_TYPES を参照）。
    event_type          TEXT    NOT NULL,

    -- DB時刻。SQLite では strftime('now') はプロセス内の時計を使う関数呼び出しであり、
    -- PostgreSQL の NOW()（サーバ評価）のような独立したDBサーバ時計ではない点に注意
    -- （納品メッセージ側で指摘）。
    created_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f', 'now')),

    -- ペイロード本体（JSON）。payload_size_bytes が inline_limit 以下ならここに全文。
    payload_json         TEXT,

    -- payload_json が NULL の場合（しきい値超過）、先頭 N 文字のプレビューを必ず埋める。
    payload_preview       TEXT,

    -- payload_json が NULL の場合、全文を永続ボリューム配下に書いた相対パス。
    payload_blob_path     TEXT,

    -- 全文のバイト数。inline/blob どちらでも常に埋める。
    payload_size_bytes    INTEGER NOT NULL,

    -- 全文のSHA256。整合性検証・重複検出・将来のGC判断に使う。常に埋める。
    payload_sha256        TEXT    NOT NULL,

    UNIQUE (dispatch_id, seq)
);

CREATE INDEX IF NOT EXISTS ix_execution_traces_dispatch_epoch
    ON execution_traces (dispatch_id, lease_epoch, seq);

-- ============================================================
-- PostgreSQL 移行時の差分（将来用メモ。今回は実装しない）:
--   - id: INTEGER PRIMARY KEY AUTOINCREMENT -> BIGSERIAL / GENERATED ALWAYS AS IDENTITY
--   - created_at の DEFAULT: strftime(...) -> NOW() / statement_timestamp()
--     （PostgreSQL ならサーバ時計を使えるため、設計書 v2 の「時刻判定はDB時刻」が
--      文字通り成立する。SQLiteでは前述の注意点が残る）
--   - BEGIN IMMEDIATE による seq 採番の直列化 -> SELECT ... FOR UPDATE、
--     もしくは dispatch_id 単位のシーケンス/アドバイザリロックに置き換え可能
--   - UNIQUE(dispatch_id, seq) 制約はそのまま有効
-- ============================================================
