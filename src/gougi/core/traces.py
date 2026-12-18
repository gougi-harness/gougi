# SPDX-License-Identifier: Apache-2.0
"""execution_traces: 設計書 v2 §1 追補 — 実行トレースの追記・再構成モジュール。

Target: the gougi core. Storage is SQLite.

前提として受け取ったもの（設計書 v2 の確定事項）:
  - 状態の正本は状態テーブル。events は監査ログで再構築には使わない。
    本モジュールのトレースは events とは別物。
  - dispatch は QUEUED -> LEASED -> RUNNING -> 終端の状態機械を持ち、
    結果コミットは lease_epoch によるフェンシング（id と lease_epoch が
    一致する時だけ UPDATE が通る）で守られる。
  - 時刻判定は DB 時刻。冪等キーは DB に置く。

本モジュールが独自に決めた設計判断（根拠つき）:

  1. 書き込み時のフェンシング方針 ＝ 拒否しない。
     結果コミット（dispatches/jobs の状態更新）は「id と lease_epoch が一致する
     時だけ」通すことで二重実行を防ぐ、というのが設計書の方針だが、これは
     “状態を変える書き込み” の話であり、トレースは “追記専用の観測ログ” で
     性質が異なる。トレース書き込み時に dispatches テーブルへ毎回同期的に
     epoch 照合をかけると (a) 書き込みごとに追加のラウンドトリップが生じる、
     (b) 照合そのものにも别のレースが残る（照合直後にepochが進む可能性）。
     そこで、書き込みは常に許可し、どの epoch で書かれたかだけを記録する。
     "正本" の決定は読み手側に委ね、dispatches の最終コミット epoch
     （終端状態の場合）または記録された最大 epoch（実行中の場合）で絞り込む。
     古い epoch の行は削除せず残す（ゾンビ実行の事後調査に使えるため）。

  2. トレース書き込み失敗はジョブ本体を落とさない（ベストエフォート）。
     根拠: トレースはUXのための観測データであり、状態の正しさ
     （cases/dispatches/outbox/inbox の整合性）には関与しない。
     万一トレース書き込みが失敗した場合にジョブ実行そのものを中断すると、
     観測機能の不具合が可用性問題に転化してしまう。また、DB接続自体が
     死んでいるような根本原因であれば、後続の本体の状態コミット（こちらは
     当然ジョブを失敗させるべき）で別途失敗するため、ここで重複して
     落とす必要はない。append() は既定で例外を外に出さず
     TraceAppendResult(ok=False) を返す。strict=True はテスト/デバッグ用の
     オプトインで例外を伝播させる。

  3. 大ペイロードの扱い。
     INLINE_PAYLOAD_LIMIT_BYTES（既定16KB）を超える場合、行には先頭
     PREVIEW_CHARS 文字のプレビューのみを保存し、全文は永続ボリューム配下の
     ブロブファイルに書く（設計書 v2 §6「成果物は永続領域」のパターンに
     揃える）。sha256 を必ず記録し、整合性検証・将来のGCに使える形にする。

  4. tool_call のペアリング契約。
     tool_call_start / tool_call_end のペイロードは "call_id" フィールドを
     持つ契約とする（本モジュールの要求。呼び出し側で保証する必要がある）。
     reconstruct_timeline() はこれを使って開始・終了をペアリングする。

  5. dispatches と jobs の関係は 2026-12-06 に確定した（1対1、
     lease_epoch の持ち主は jobs、attempts も jobs のカウンタ列、
     フォールバックは同一 dispatch 内の lease_epoch++）。
     本モジュールの読み手はこの確定に従い jobs.lease_epoch を
     正本として引く。残る既知の齟齬は次の1点のみ:
     - SQLite の「DB時刻」はプロセス内時計であり、PostgreSQL の NOW()の
       ようなサーバ評価ではない。設計書の「時刻判定はDB時刻」という原則は
       SQLite下では文字通りには成立しない（将来のPostgres移行で強化される）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional

INLINE_PAYLOAD_LIMIT_BYTES = 16 * 1024  # 16KB
PREVIEW_CHARS = 2000

# 参考用の既知イベント種別一覧。CHECK制約はかけておらず、ここに無い値も書ける
# （将来の種別追加を妨げないため）。
KNOWN_EVENT_TYPES = {
    "reasoning",
    "tool_call_start",
    "tool_call_end",
    "message",
    "usage",
    "cancel_requested",
    "cancel_acknowledged",
}

_TERMINAL_DISPATCH_STATUSES = {"SUCCEEDED", "FAILED", "CANCELLED", "DEAD"}


# ----------------------------------------------------------------------------
# 書き手 API
# ----------------------------------------------------------------------------

@dataclass
class TraceAppendResult:
    ok: bool
    trace_id: Optional[int] = None
    error: Optional[str] = None


class TraceWriter:
    """実行中ジョブがトレースを追記するためのライター。

    1つの TraceWriter は1つの sqlite3.Connection を保持する。接続のライフ
    サイクル（オープン・クローズ）は呼び出し元（dispatch実行ループ）が管理する。
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        blob_root: str,
        *,
        inline_limit_bytes: int = INLINE_PAYLOAD_LIMIT_BYTES,
        preview_chars: int = PREVIEW_CHARS,
        logger=None,
    ):
        self._conn = conn
        self._blob_root = blob_root
        self._inline_limit = inline_limit_bytes
        self._preview_chars = preview_chars
        self._logger = logger
        # 同一プロセス内の複数スレッドからの追記に備える（BEGIN IMMEDIATE自体も
        # 直列化するが、tmpファイル作成〜renameの区間も含めて明示的に守る）。
        self._lock = threading.Lock()

    def append(
        self,
        dispatch_id: str,
        lease_epoch: int,
        event_type: str,
        payload: Any,
        *,
        strict: bool = False,
    ) -> TraceAppendResult:
        """1件のトレース行を追記する。

        フェンシング: lease_epoch の正当性はここでは検証しない（書き込み時に
        拒否しない。モジュール docstring の設計判断1を参照）。

        失敗時: strict=False（既定）なら例外を外に出さず
        TraceAppendResult(ok=False, error=...) を返す（ジョブ本体を落とさない
        方針。設計判断2を参照）。strict=True は例外を伝播させる
        （テスト・デバッグ用途）。
        """
        try:
            trace_id = self._append_unsafe(dispatch_id, lease_epoch, event_type, payload)
            return TraceAppendResult(ok=True, trace_id=trace_id)
        except Exception as e:  # noqa: BLE001 - ベストエフォート方針（設計判断2）
            msg = (
                f"execution_traces: append failed dispatch_id={dispatch_id} "
                f"lease_epoch={lease_epoch} event_type={event_type}: {e!r}"
            )
            if self._logger is not None:
                self._logger.warning(msg)
            if strict:
                raise
            return TraceAppendResult(ok=False, error=str(e))

    def _append_unsafe(
        self, dispatch_id: str, lease_epoch: int, event_type: str, payload: Any
    ) -> int:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)
        body_bytes = body.encode("utf-8")
        size = len(body_bytes)
        digest = hashlib.sha256(body_bytes).hexdigest()

        tmp_path: Optional[str] = None
        if size > self._inline_limit:
            payload_json = None
            preview = body[: self._preview_chars]
            dispatch_dir = os.path.join(self._blob_root, str(dispatch_id))
            os.makedirs(dispatch_dir, exist_ok=True)
            tmp_path = os.path.join(dispatch_dir, f".tmp-{uuid.uuid4().hex}.json")
            with open(tmp_path, "w", encoding="utf-8") as f:
                f.write(body)
        else:
            payload_json = body
            preview = None

        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                seq = cur.execute(
                    "SELECT COALESCE(MAX(seq), 0) + 1 FROM execution_traces "
                    "WHERE dispatch_id = ?",
                    (dispatch_id,),
                ).fetchone()[0]

                blob_rel_path = None
                if tmp_path is not None:
                    safe_type = "".join(
                        c if c.isalnum() or c in "_-" else "_" for c in event_type
                    )
                    final_name = f"{seq:08d}_{safe_type}.json"
                    final_path = os.path.join(self._blob_root, str(dispatch_id), final_name)
                    os.replace(tmp_path, final_path)  # POSIX上atomic。同名があれば上書き
                    tmp_path = None  # rename済みなのでfinally節で消さない
                    blob_rel_path = os.path.join(str(dispatch_id), final_name)

                cur.execute(
                    "INSERT INTO execution_traces "
                    "(dispatch_id, lease_epoch, seq, event_type, "
                    " payload_json, payload_preview, payload_blob_path, "
                    " payload_size_bytes, payload_sha256) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        dispatch_id,
                        lease_epoch,
                        seq,
                        event_type,
                        payload_json,
                        preview,
                        blob_rel_path,
                        size,
                        digest,
                    ),
                )
                trace_id = cur.lastrowid
                self._conn.commit()
                return trace_id
            except Exception:
                self._conn.rollback()
                raise
            finally:
                if tmp_path is not None and os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass


# ----------------------------------------------------------------------------
# 読み手 API
# ----------------------------------------------------------------------------

@dataclass
class TraceEvent:
    seq: int
    event_type: str
    created_at: str
    payload: Any
    truncated: bool
    payload_size_bytes: int
    payload_sha256: str


@dataclass
class ReconstructedTimeline:
    dispatch_id: str
    canonical_lease_epoch: Optional[int]
    status: Optional[str]
    started_at: Optional[str]
    finished_at: Optional[str]
    duration_s: Optional[float]
    events: list = field(default_factory=list)       # list[TraceEvent]
    model_usage: list = field(default_factory=list)  # usage payloadの一覧
    tool_calls: list = field(default_factory=list)   # ペアリング済みtool_call


def _parse_ts(ts: str) -> datetime:
    return datetime.fromisoformat(ts)


def _pair_tool_calls(events: list) -> list:
    """tool_call_start/end を call_id でペアリングする。

    契約: tool_call_start / tool_call_end のpayloadは "call_id" を持つこと
    （設計判断4）。ペイロードがtruncated（プレビューのみ、detail="summary"）の
    場合はdictとしてcall_idを読めないため、ペアリングはスキップされる
    （呼び出し側がdetail="full"で読み直せば解決する）。
    """
    starts: dict = {}
    pairs: list = []
    for ev in events:
        if ev.event_type not in ("tool_call_start", "tool_call_end"):
            continue
        if ev.truncated or not isinstance(ev.payload, dict):
            continue
        call_id = ev.payload.get("call_id")
        if call_id is None:
            continue
        if ev.event_type == "tool_call_start":
            starts[call_id] = ev
        else:
            start_ev = starts.pop(call_id, None)
            pairs.append(
                {
                    "call_id": call_id,
                    "start": start_ev.payload if start_ev else None,
                    "end": ev.payload,
                    "start_seq": start_ev.seq if start_ev else None,
                    "end_seq": ev.seq,
                }
            )
    # 終了していない呼び出し（実行中、または異常終了でend無し）も結果に含める
    for call_id, start_ev in starts.items():
        pairs.append(
            {
                "call_id": call_id,
                "start": start_ev.payload,
                "end": None,
                "start_seq": start_ev.seq,
                "end_seq": None,
            }
        )
    return pairs


def _resolve_canonical_epoch(
    conn: sqlite3.Connection, dispatch_id: str
) -> tuple:
    """正本の lease_epoch と、分かる範囲でのdispatch状態を決定する。

    スキーマ確定（2026-12-06、dispatches ⇄ jobs は1対1）により、
    lease_epoch の持ち主は jobs に一意に決まった。正本は常に
    jobs.lease_epoch を引く（終端／実行中で分岐しない）。
    status は dispatches から読む（表示用の所要時間計算のため）。
    jobs テーブルが無い環境（単体テスト等）でのみ、トレースに
    記録された最大 epoch へフォールバックする。
    """
    status = None
    try:
        row = conn.execute(
            "SELECT status FROM dispatches WHERE id = ?", (dispatch_id,)
        ).fetchone()
        if row is not None:
            status = row[0]
    except sqlite3.OperationalError:
        # dispatchesテーブルが無い環境（単体テスト等）でも動作するようにする
        pass

    try:
        row = conn.execute(
            "SELECT lease_epoch FROM jobs WHERE dispatch_id = ?",
            (dispatch_id,),
        ).fetchone()
        if row is not None:
            return row[0], status
    except sqlite3.OperationalError:
        pass

    row = conn.execute(
        "SELECT MAX(lease_epoch) FROM execution_traces WHERE dispatch_id = ?",
        (dispatch_id,),
    ).fetchone()
    max_epoch = row[0] if row else None
    return max_epoch, status


def reconstruct_timeline(
    conn: sqlite3.Connection,
    blob_root: str,
    dispatch_id: str,
    *,
    detail: str = "summary",
) -> ReconstructedTimeline:
    """dispatch_id から「Worked for Ns」展開表示を再構成する。

    detail="summary"（既定）: 大ペイロードはプレビューのみ展開（ブロブは読まない。
        タイムライン一覧表示のような軽量な用途向け）。
    detail="full": 大ペイロードもブロブから全文を読み込む（展開後の詳細表示向け）。

    プロセス再起動・DB再接続の後でも、同じ (conn, blob_root, dispatch_id) に対し
    同じ結果を返す（DB行とブロブファイルのみに依存し、プロセス内状態に依存しない）。
    """
    if detail not in ("summary", "full"):
        raise ValueError(f"unknown detail level: {detail!r}")

    canonical_epoch, status = _resolve_canonical_epoch(conn, dispatch_id)
    if canonical_epoch is None:
        return ReconstructedTimeline(
            dispatch_id=dispatch_id,
            canonical_lease_epoch=None,
            status=status,
            started_at=None,
            finished_at=None,
            duration_s=None,
        )

    rows = conn.execute(
        "SELECT seq, event_type, created_at, payload_json, payload_preview, "
        "       payload_blob_path, payload_size_bytes, payload_sha256 "
        "FROM execution_traces "
        "WHERE dispatch_id = ? AND lease_epoch = ? "
        "ORDER BY seq ASC",
        (dispatch_id, canonical_epoch),
    ).fetchall()

    events: list = []
    for seq, etype, created_at, pjson, preview, blob_path, size, sha in rows:
        if pjson is not None:
            payload = json.loads(pjson)
            truncated = False
        elif detail == "full" and blob_path:
            full_path = os.path.join(blob_root, blob_path)
            with open(full_path, encoding="utf-8") as f:
                payload = json.loads(f.read())
            truncated = False
        else:
            payload = preview
            truncated = True
        events.append(
            TraceEvent(
                seq=seq,
                event_type=etype,
                created_at=created_at,
                payload=payload,
                truncated=truncated,
                payload_size_bytes=size,
                payload_sha256=sha,
            )
        )

    started_at = events[0].created_at if events else None
    finished_at = (
        events[-1].created_at if events and status in _TERMINAL_DISPATCH_STATUSES else None
    )
    duration_s = None
    if started_at and finished_at:
        duration_s = (_parse_ts(finished_at) - _parse_ts(started_at)).total_seconds()

    model_usage = [
        ev.payload for ev in events if ev.event_type == "usage" and not ev.truncated
    ]
    tool_calls = _pair_tool_calls(events)

    return ReconstructedTimeline(
        dispatch_id=dispatch_id,
        canonical_lease_epoch=canonical_epoch,
        status=status,
        started_at=started_at,
        finished_at=finished_at,
        duration_s=duration_s,
        events=events,
        model_usage=model_usage,
        tool_calls=tool_calls,
    )


def ensure_schema(conn: sqlite3.Connection, schema_sql: str) -> None:
    """execution_traces_schema.sql の内容を適用するヘルパー（テスト・初期化用）。"""
    conn.executescript(schema_sql)
    conn.commit()


# ----------------------------------------------------------------------------
# Harness integration helpers (landed 2026-12-06, Phase 1)
#
# Connection contract (from the module's verification): connections used
# with TraceWriter must be created with check_same_thread=False (or be
# per-thread). writer_for() below owns a dedicated connection per DB path.
# ----------------------------------------------------------------------------

_SCHEMA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            "execution_traces_schema.sql")
_writers = {}
_writers_lock = threading.Lock()


def blob_root_for(db_path: str) -> str:
    return os.path.join(os.path.dirname(os.path.abspath(db_path)),
                        "trace-blobs")


def writer_for(db_path: str) -> TraceWriter:
    """Return the process-wide TraceWriter for a harness DB (best-effort).

    Creates the execution_traces schema on first use. Callers must treat
    appends as observational only (strict=False): a trace failure never
    fails the job (design decision 2 of this module).
    """
    key = os.path.abspath(db_path)
    with _writers_lock:
        writer = _writers.get(key)
        if writer is None:
            conn = sqlite3.connect(key, check_same_thread=False)
            with open(_SCHEMA_PATH, encoding="utf-8") as f:
                ensure_schema(conn, f.read())
            os.makedirs(blob_root_for(key), exist_ok=True)
            writer = TraceWriter(conn, blob_root_for(key))
            _writers[key] = writer
        return writer


def timeline_for(db_path: str, dispatch_id: str, detail: str = "summary"):
    """Read-only reconstruction for console/reporting callers."""
    conn = sqlite3.connect("file:%s?mode=ro" % os.path.abspath(db_path),
                           uri=True)
    try:
        return reconstruct_timeline(conn, blob_root_for(db_path),
                                    dispatch_id, detail=detail)
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc):
            raise
        return ReconstructedTimeline(
            dispatch_id=dispatch_id, canonical_lease_epoch=None,
            status=None, started_at=None, finished_at=None, duration_s=None)
    finally:
        conn.close()
