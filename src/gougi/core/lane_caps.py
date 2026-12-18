# SPDX-License-Identifier: Apache-2.0
"""Daily cap ledgers and leg expiry helpers for harness.lanes.

Extracts duplicated daily-cap JSON counters (
providers) from the provider layer into a single thread-safe, atomic-write
ledger while preserving SPEC-INVENTORY #7:
- Daily cap exhaustion raises QuotaError(retry_after_s=600) so the worker
  parks the job 10 minutes without spending job attempts or draft budget.
- Some caps count ATTEMPTS (before calling the leg) because billing is
  workload-proportional; others count successes only.
- Atomic temp-file + os.replace() writes under a process lock prevent JSON
  corruption when 6 parallel workers bump counters concurrently.
"""
from datetime import datetime, timedelta, timezone
import json
import os
import threading

_JST = timezone(timedelta(hours=9))
_LEDGER_LOCK = threading.Lock()


class DailyCapSpec:
    """Declarative specification for one JST daily cap."""

    __slots__ = ("name", "limit", "path", "reason", "counts_attempts",
                 "retry_after_s")

    def __init__(self, name, limit, path, reason, *,
                 counts_attempts=False, retry_after_s=600):
        self.name = name
        self.limit = int(limit)
        self.path = path
        self.reason = reason
        self.counts_attempts = bool(counts_attempts)
        self.retry_after_s = int(retry_after_s)

    def _today_jst(self, now=None):
        dt = now if now is not None else datetime.now(_JST)
        return dt.astimezone(_JST).strftime("%Y-%m-%d")

    def read_count(self, *, path=None, now=None):
        target = path or self.path
        today = self._today_jst(now)
        try:
            with open(target, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, dict) and data.get("date") == today:
                return int(data.get("count") or 0)
        except Exception:
            pass
        return 0

    def bump(self, *, path=None, now=None):
        target = path or self.path
        today = self._today_jst(now)
        with _LEDGER_LOCK:
            count = self.read_count(path=target, now=now) + 1
            try:
                tmp = "%s.%d.%d.tmp" % (
                    target, os.getpid(), threading.get_ident()
                )
                with open(tmp, "w", encoding="utf-8") as fh:
                    json.dump({"date": today, "count": count}, fh)
                os.replace(tmp, target)
            except Exception:
                pass
            return count

    def reached(self, *, path=None, now=None):
        return self.read_count(path=path, now=now) >= self.limit

    def error_message(self):
        return "%s daily cap reached (%d/day, %s)" % (
            self.name, self.limit, self.reason,
        )


DEFAULT_CAPS = {}  # hosts register their own caps


def leg_expired(leg, *, now=None):
    """True when a leg's UTC ISO-8601 'until' deadline has passed."""
    until = (leg or {}).get("until")
    if not until:
        return False
    try:
        deadline = datetime.strptime(
            str(until), "%Y-%m-%dT%H:%M:%SZ"
        ).replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return False
    current = now if now is not None else datetime.now(timezone.utc)
    return current >= deadline


def leg_daily_cap_reached(leg, *, caps=None, now=None):
    registry = DEFAULT_CAPS if caps is None else caps
    spec = registry.get((leg or {}).get("daily_cap"))
    return spec.reached(now=now) if spec is not None else False


def leg_daily_cap_error(leg, quota_error_cls, *, caps=None):
    registry = DEFAULT_CAPS if caps is None else caps
    spec = registry.get((leg or {}).get("daily_cap"))
    if spec is None:
        return None
    return quota_error_cls(spec.error_message(), retry_after_s=spec.retry_after_s)


def leg_daily_cap_bump(leg, *, caps=None, now=None):
    registry = DEFAULT_CAPS if caps is None else caps
    spec = registry.get((leg or {}).get("daily_cap"))
    return spec.bump(now=now) if spec is not None else 0


def leg_daily_cap_counts_attempts(leg, *, caps=None):
    registry = DEFAULT_CAPS if caps is None else caps
    spec = registry.get((leg or {}).get("daily_cap"))
    return spec.counts_attempts if spec is not None else False

