# SPDX-License-Identifier: Apache-2.0
"""Single-process runner: the 9-step recovery sequence and the main loop.

Step 4 rewrite (contract-compatible with harness.runner):
- Preserves SingletonLock, HarnessLanes (trace + identity callback forwarding
  + relay), GatedTransport (working placeholder, claim_row/unclaim_row,
  adopt_unsent_turn_row, edit_placeholder_if_failed, edit_placeholder),
  9-step recovery order, Audit #4 safe shutdown drain, Audit #15 parallel-mode
  dead-dispatch reconciliation, and SPEC-INVENTORY #11 safe restart drain.
- Fixes:
  1. Interruptible waits via threading.Event (_stop_event) in both the main
     poll loop and worker loops so SIGTERM/SIGINT and /harness stop wake
     idle workers immediately while still draining in-flight turns.
  2. GatedTransport.post_placeholder() unclaims the outbox row on
     BaseException as well as Exception so an interrupted placeholder post
     never leaves a row stuck sent=1.
  3. Removes redundant second self.lock.release() in run() finally block and
     cleans up repeated _backstage_client / _turn_row lookups.
"""
import argparse
import fcntl
import json
import os
import signal
import sys
import threading
import time

from . import (board, settings, control, inbox, transport,
               orchestrate, outbox, queue, worker)
from .store import Store

CRASH_POINT_ENV = "GOUGI_CRASH_POINT"
RELAY_ENV = "GOUGI_RELAY"

_PLACEHOLDER_WORKING = "（作業中）"
_PLACEHOLDER_TERMINAL_NOTICES = ("（失敗しました）", "（中止されました）")


def _is_dispatch_directive(text):
    """True when a mock instruction itself is a structured dispatch payload."""
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return False
    if not isinstance(value, dict):
        return False
    if isinstance(value.get("dispatches"), list):
        return True
    return "target_resident" in value and "instruction" in value


class HarnessLanes:
    """run_lane port with the opt-in relay hook."""

    def __init__(self, relay=False):
        self.relay = relay

    def set_trace_callback(self, cb):
        from . import hooks as _hooks
        lanes_module = _hooks.get("lanes")
        if lanes_module is None:
            raise RuntimeError("no provider lanes registered")
        fn = getattr(lanes_module, "set_trace_callback", None)
        return fn(cb) if fn is not None else None

    def reset_trace_callback(self, token):
        from . import hooks as _hooks
        lanes_module = _hooks.get("lanes")
        if lanes_module is None:
            raise RuntimeError("no provider lanes registered")
        fn = getattr(lanes_module, "reset_trace_callback", None)
        if fn is not None and token is not None:
            fn(token)

    def set_identity_callback(self, cb):
        from . import hooks as _hooks
        lanes_module = _hooks.get("lanes")
        if lanes_module is None:
            raise RuntimeError("no provider lanes registered")
        fn = getattr(lanes_module, "set_identity_callback", None)
        return fn(cb) if fn is not None else None

    def reset_identity_callback(self, token):
        from . import hooks as _hooks
        lanes_module = _hooks.get("lanes")
        if lanes_module is None:
            raise RuntimeError("no provider lanes registered")
        fn = getattr(lanes_module, "reset_identity_callback", None)
        if fn is not None and token is not None:
            fn(token)

    def run_lane(self, lane_name, input_snapshot, timeout_s):
        from . import hooks as _hooks
        lanes_module = _hooks.get("lanes")
        if lanes_module is None:
            raise RuntimeError("no provider lanes registered")
        snapshot = input_snapshot
        if (
            self.relay
            and str(lane_name).lower() == "mock"
            and isinstance(snapshot, dict)
            and snapshot.get("mock_response") is None
            and _is_dispatch_directive(snapshot.get("instruction"))
        ):
            snapshot = {**snapshot, "mock_response": snapshot["instruction"]}
        return lanes_module.run_lane(lane_name, snapshot, timeout_s)


class GatedTransport:
    """Worker transport port with the chain-control gate on dispatch creation."""

    def __init__(self, default_kind="work", client_for=None):
        self.default_kind = default_kind
        self.client_for = client_for

    def enqueue(self, store, **kwargs):
        return outbox.enqueue(store, **kwargs)

    def create_dispatch(self, store, **kwargs):
        kwargs.setdefault("kind", self.default_kind)
        return control.gated_create_dispatch(store, **kwargs)

    # -- working placeholder posts ----------------------------------------

    def _turn_row(self, store, dispatch_id):
        rows = store.fetchall(
            "SELECT id FROM outbox WHERE dispatch_id=? AND record_type='turn' "
            "ORDER BY created_at,id",
            (dispatch_id,),
        )
        return rows[0][0] if rows else None

    def _placeholder_post_id(self, store, dispatch_id):
        row_id = self._turn_row(store, dispatch_id)
        if not row_id:
            return None, None
        row = store.scalar(
            "SELECT value FROM idempotency WHERE key=?",
            ("outbox_post:" + row_id,),
        )
        return row_id, (row[0] if row else None)

    def _turn_row_message(self, store, row_id):
        row = store.scalar("SELECT message FROM outbox WHERE id=?", (row_id,))
        return row[0] if row else None

    def _row_resident(self, store, row_id, default=None):
        row = store.scalar("SELECT props FROM outbox WHERE id=?", (row_id,))
        if row:
            try:
                return json.loads(row[0]).get("_harness_resident", default)
            except Exception:
                pass
        return default

    def post_placeholder(self, store, *, case_id, dispatch_id, channel_id,
                         resident, root_id):
        if self.client_for is None:
            return None
        existing, post_id = self._placeholder_post_id(store, dispatch_id)
        if existing:
            msg = self._turn_row_message(store, existing) if post_id else None
            if not post_id:
                outbox.unclaim_row(store, existing)
            if post_id and msg == _PLACEHOLDER_WORKING:
                return post_id
            if post_id and msg in _PLACEHOLDER_TERMINAL_NOTICES:
                if self.edit_placeholder(
                    store, dispatch_id=dispatch_id, message=_PLACEHOLDER_WORKING
                ):
                    return post_id
            return None

        payload = {"message": _PLACEHOLDER_WORKING, "root_id": root_id}
        if resident:
            payload["resident"] = resident
        outbox_id = outbox.enqueue(
            store, case_id=case_id, dispatch_id=dispatch_id,
            channel_id=channel_id, kind="turn", payload=payload,
            render_key=("turn", dispatch_id, worker.TURN_RENDER_REVISION),
        )
        if not outbox.claim_row(store, outbox_id):
            for _ in range(30):
                _, claimed_post_id = self._placeholder_post_id(
                    store, dispatch_id
                )
                if claimed_post_id:
                    return claimed_post_id
                time.sleep(0.1)
            return None

        row = store.scalar(
            "SELECT channel_id,message,props FROM outbox WHERE id=?",
            (outbox_id,),
        )
        ch, message, encoded = row
        props = json.loads(encoded)
        resident_name = props.pop("_harness_resident", resident or settings.DEFAULT_SEAT)
        rid = props.pop("_harness_root_id", None)
        props.pop("_harness_registry_ids", None)
        client = self.client_for(resident_name)
        try:
            post_id = client.post_message(ch, message, root_id=rid, props=props)
        except BaseException:
            outbox.unclaim_row(store, outbox_id)
            raise
        if not post_id:
            outbox.unclaim_row(store, outbox_id)
            return None
        outbox._record_sent(store, outbox_id, post_id)
        return post_id

    def adopt_unsent_turn_row(self, store, *, dispatch_id, message):
        """Adopt an unsent placeholder outbox row by replacing its message."""
        row_id, post_id = self._placeholder_post_id(store, dispatch_id)
        if not row_id or post_id:
            return False
        if self._turn_row_message(store, row_id) != _PLACEHOLDER_WORKING:
            return False
        with store.transaction() as cur:
            cur.execute(
                "UPDATE outbox SET message=? WHERE id=? AND sent=0",
                (message, row_id),
            )
        return True

    def edit_placeholder_if_failed(self, store, *, dispatch_id, message):
        """Supersede a previous attempt's failure/cancel notice with the result."""
        row_id, post_id = self._placeholder_post_id(store, dispatch_id)
        if not post_id:
            return False
        if self._turn_row_message(store, row_id) not in _PLACEHOLDER_TERMINAL_NOTICES:
            return False
        return self.edit_placeholder(
            store, dispatch_id=dispatch_id, message=message
        )

    def edit_placeholder(self, store, *, dispatch_id, message):
        if self.client_for is None:
            return False
        row_id, post_id = self._placeholder_post_id(store, dispatch_id)
        if not post_id:
            return False
        client = self.client_for(self._row_resident(store, row_id))
        edit = getattr(client, "edit_message", None)
        if not callable(edit):
            return False
        edit(post_id, message)
        with store.transaction() as cur:
            cur.execute(
                "UPDATE outbox SET message=? WHERE id=?", (message, row_id)
            )
        return True


class SingletonLock:
    """flock-based singleton guard; the OS releases it when the holder dies."""

    def __init__(self, path):
        self.path = path
        self._file = None

    def acquire(self, blocking=True):
        self._file = open(self.path, "a+")
        flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
        try:
            fcntl.flock(self._file.fileno(), flags)
        except OSError:
            self._file.close()
            self._file = None
            return False
        return True

    def release(self):
        if self._file is not None:
            try:
                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
            finally:
                self._file.close()
                self._file = None


class Runner:
    """The main loop. Owns the lock, recovery, and the cycle."""

    def __init__(self, db_path=None, store=None, *, channels=None,
                 poll_interval=1.0, lanes=None, transport=None,
                 client_for=None, worker_id=None, relay=None,
                 lock_path=None, quiet=True):
        self.db_path = db_path or settings.DB_PATH
        self._injected_store = store
        self.store = store
        self.channels = list(channels) if channels else None
        self.poll_interval = float(poll_interval)
        relay = self._relay(relay)
        self.lanes = lanes or HarnessLanes(relay=relay)
        self.client_for = client_for or self._default_client_for
        self.transport = transport or GatedTransport(
            default_kind="work" if relay else "consult",
            client_for=self.client_for,
        )
        self.worker_id = worker_id or "runner-%d" % os.getpid()
        self.lock = SingletonLock(lock_path or (self.db_path + ".lock"))
        self.quiet = quiet
        self._stop_requested = False
        self._stop_event = threading.Event()
        self._last_journal_ts = 0.0
        self._backstage_client_cache = None

    @staticmethod
    def _relay(explicit):
        if explicit is not None:
            return bool(explicit)
        return os.environ.get(RELAY_ENV) == "1"

    @staticmethod
    def _default_client_for(resident):
        return transport.client_for_resident(resident)

    # -- lifecycle ---------------------------------------------------------

    def log(self, message):
        if not self.quiet:
            print(message, file=sys.stderr, flush=True)

    def request_stop(self, *_args):
        self._stop_requested = True
        self._stop_event.set()

    def acquire_lock(self, blocking=True):
        return self.lock.acquire(blocking=blocking)

    def open_store(self):
        """Step 2: schema check / migration (raises on a version mismatch)."""
        if self.store is None:
            self.store = Store(self.db_path)
        return self.store

    def recover(self):
        """Steps 3-8 of the fixed recovery order."""
        # Audit #16: recovery modes first -- reclaiming first requeues
        # no_retry jobs to QUEUED, where handle_recovery_modes (which
        # skips QUEUED) can no longer see them, so they re-run.
        modes = control.handle_recovery_modes(self.store)
        recovered = queue.reclaim_expired(self.store)
        recovered += control.reclaim_previous_generation(self.store)
        queue.reconcile_orphaned_dispatches(self.store)
        reconciled = 0
        try:
            reconciled = outbox.flush_once(self.store, self.client_for)
        except Exception as exc:
            self.log("outbox reconciliation failed: %s" % exc)
        control.watch_stagnation(self.store)
        try:
            filled = orchestrate.backfill_bridge_fields(self.store)
            if filled:
                self.log("bridge backfill: %d case(s) updated" % filled)
        except Exception as exc:
            self.log("bridge backfill failed: %s" % exc)
        if recovered or reconciled:
            control.record_recovery_notice(self.store, recovered, reconciled)
        return {
            "leases_reclaimed": recovered,
            "recovery_modes": modes,
            "outbox_reconciled": reconciled,
        }

    def _journal_diff(self):
        now = time.time()
        if now - self._last_journal_ts < 45:
            return 0
        self._last_journal_ts = now
        from . import hooks, registry
        return registry.run_journal_diff(
            self.store,
            workspace_dir=orchestrate.WORKSPACE_DIR,
            exclude_dirs=hooks.get("instruction_overlay") or (),
        )

    def cycle(self, run_worker=True):
        """One inbox -> worker -> outbox sweep. Returns per-step counts."""
        counts = {}
        try:
            counts["leases_reclaimed"] = queue.reclaim_expired(self.store)
        except Exception as exc:
            self.log("lease reclaim failed: %s" % exc)

        for channel_id in self.watch_channels():
            try:
                client = self.client_for(settings.DEFAULT_SEAT)
                self._bootstrap_channel_cursor(client, channel_id)
                counts["inbox_caught_up"] = (
                    counts.get("inbox_caught_up", 0)
                    + inbox.catch_up(self.store, client, channel_id)
                )
            except Exception as exc:
                self.log("inbox catch-up failed for %s: %s" % (channel_id, exc))

        counts["commands"] = len(control.handle_commands(self.store))
        try:
            counts["journal"] = self._journal_diff()
        except Exception as exc:
            self.log("journal diff failed: %s" % exc)
        try:
            sweep = hooks.get("backstage_sweep")
            if sweep is not None:
                counts["backstage"] = sweep(
                    self.store, self._backstage_client()
                )
        except Exception as exc:
            self.log("backstage sweep failed: %s" % exc)
        try:
            counts["board"] = board.sweep(self.store, self.client_for)
        except Exception as exc:
            self.log("board sweep failed: %s" % exc)

        counts["inbox_processed"] = inbox.process_inbox(self.store)
        try:
            counts["orchestrate"] = orchestrate.advance(
                self.store, self.client_for(settings.DEFAULT_SEAT)
            )
        except Exception as exc:
            self.log("orchestrate advance failed: %s" % exc)

        ran = 0
        if run_worker and not (
            self._stop_requested or control.is_stopped(self.store)
        ):
            while not (self._stop_requested or control.is_stopped(self.store)):
                gate, cooling = control.quota_gate(self.store)
                counts["quota_gate"] = gate
                if gate != "run":
                    if cooling:
                        self.log("quota gate: all lanes cooling %s" % cooling)
                    break
                try:
                    processed = worker.run_once(
                        self.store, self.lanes, self.transport,
                        worker_id=self.worker_id,
                        exclude_lanes=cooling,
                    )
                except Exception as exc:
                    self.log("worker crashed: %s" % exc)
                    break
                if not processed:
                    break
                ran += 1

        # Audit #15: always run even in parallel mode (run_worker=False).
        control.reconcile_dead_dispatches(self.store)
        control.notify_dead_jobs(self.store)
        try:
            from . import hooks
            notify = hooks.get("consult_notify")
            if notify is not None:
                counts["consult_notices"] = notify(self.store)
        except Exception as exc:
            self.log("consult notify sweep failed: %s" % exc)
        counts["turns_run"] = ran
        counts["budget_charged"] = control.account_turn_budget(self.store)
        counts["outbox_flushed"] = self._drain_outbox()
        control.watch_stagnation(self.store)
        return counts

    def _bootstrap_channel_cursor(self, client, channel_id):
        """A fresh DB starts from now: channel history is never replayed."""
        if self.store.scalar(
            "SELECT 1 FROM channel_cursors WHERE channel_id=?", (channel_id,)
        ):
            return
        recent = client.recent_posts(channel_id, 1)
        latest = max(
            (int(post.get("create_at", 0)) for post in recent), default=0
        )
        with self.store.transaction() as cur:
            cur.execute(
                "INSERT OR IGNORE INTO channel_cursors (channel_id, cursor) "
                "VALUES (?,?)",
                (channel_id, str(latest)),
            )
        self.log("bootstrapped cursor for %s at %s" % (channel_id, latest))

    def _backstage_client(self):
        """Lite bot client for backstage posts, falling back to admin."""
        if self._backstage_client_cache is None:
            try:
                self._backstage_client_cache = transport.client_for_resident(
                    "lite"
                )
            except Exception:
                factory = hooks.get("admin_client")
                if factory is None:
                    raise RuntimeError("no admin client factory registered")
                self._backstage_client_cache = factory(
                    settings.admin_token())
        return self._backstage_client_cache

    def _drain_outbox(self):
        try:
            return outbox.flush_once(self.store, self.client_for)
        except Exception as exc:
            self.log("outbox flush failed: %s" % exc)
            return 0

    def watch_channels(self):
        if self.channels is not None:
            return self.channels
        try:
            return list(settings.channel_ids().values())
        except Exception:
            return []

    # -- parallel turn workers ---------------------------------------------

    def _worker_loop(self, index):
        wid = "%s-w%d" % (self.worker_id, index)
        while not self._stop_requested:
            try:
                if control.is_stopped(self.store):
                    self._stop_event.wait(0.5)
                    continue
                gate, cooling = control.quota_gate(self.store)
                if gate != "run":
                    self._stop_event.wait(1.0)
                    continue
                did = worker.run_once(
                    self.store, self.lanes, self.transport, worker_id=wid,
                    exclude_lanes=cooling,
                )
            except Exception as exc:
                self.log("worker %s failed: %s" % (wid, exc))
                did = False
            if not did:
                self._stop_event.wait(0.4)

    def _start_workers(self, count=6):
        if getattr(self, "_workers_started", False):
            return
        self._workers_started = True
        self._worker_threads = []
        for i in range(count):
            t = threading.Thread(
                target=self._worker_loop, args=(i,),
                daemon=True, name="harness-worker-%d" % i,
            )
            t.start()
            self._worker_threads.append(t)

    def run(self, max_cycles=None, blocking_lock=True):
        """Full lifecycle: lock, open, recover, loop, drain. Returns a summary."""
        if not self.acquire_lock(blocking=blocking_lock):
            return {"started": False, "reason": "another runner holds the lock"}
        try:
            self.open_store()
            recovery = self.recover()
            self.log("recovery: %s" % recovery)
            if max_cycles is None:
                self._start_workers()
            cycles = 0
            while True:
                self.cycle(
                    run_worker=not getattr(self, "_workers_started", False)
                )
                cycles += 1
                if self._stop_requested or control.is_stopped(self.store):
                    break
                if max_cycles is not None and cycles >= max_cycles:
                    break
                self._stop_event.wait(self.poll_interval)
            return {"started": True, "cycles": cycles, "recovery": recovery}
        finally:
            # Audit #4 & SPEC-INVENTORY #11: signal idle workers to exit,
            # release lock for blue-green successor, then drain active turns.
            self.request_stop()
            self.lock.release()
            for t in getattr(self, "_worker_threads", []):
                t.join()
            try:
                if getattr(self, "store", None) is not None:
                    n = queue.requeue_for_restart(self.store, self.worker_id)
                    if n:
                        self.log("requeued %d running job(s) for restart" % n)
            except Exception as exc:
                self.log("restart requeue failed: %s" % exc)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Run the harness loop against the configured transport."
    )
    parser.add_argument("--db", default=settings.DB_PATH)
    parser.add_argument(
        "--channel", action="append", default=None,
        help="channel name from config (repeatable)",
    )
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--max-cycles", type=int, default=None)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)

    channels = None
    if args.channel:
        ids = settings.channel_ids()
        channels = [ids[name] for name in args.channel if name in ids]

    runner = Runner(
        db_path=args.db, channels=channels,
        poll_interval=args.poll_interval, quiet=not args.verbose,
    )
    signal.signal(signal.SIGINT, runner.request_stop)
    signal.signal(signal.SIGTERM, runner.request_stop)
    summary = runner.run(max_cycles=args.max_cycles)
    if not summary.get("started"):
        print(
            "runner did not start: %s" % summary.get("reason"),
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

