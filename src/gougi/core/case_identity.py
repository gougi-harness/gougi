# SPDX-License-Identifier: Apache-2.0
"""Case identity (orchestration v2, stage 0).

Every planned case gets a frozen identity: a deterministic slug and
a brief whose source quote is the human's own instruction, stored in
the kv row brief:<case_id> at plan time and never changed after.
Every dispatch issued for the case (work, repair, integration, and
resident-originated consultations) carries the same header, so a
seat can always tell which case a task belongs to and what was
actually asked -- the failure mode behind the invented music
project of 2026-12-08, where ten seats worked on a topic no human
had named.

The identity is a coordination device, not a fence: it fixes the
case's name and the human's words, nothing about how seats work.
"""

import hashlib
import re
from datetime import datetime, timezone

_TYPE_KEYWORDS = (
    ("music", ("song", "music", "melody")),
    ("doc", ("document", "report", "writeup")),
    ("code", ("code", "bug", "implement")),
    ("research", ("research", "survey", "compare")),
)

_JA_KIND = {
    "music": ("曲", "作曲", "編曲", "歌詞", "ミックス", "楽曲", "音楽"),
    "doc": ("文書", "レポート", "設計書", "まとめ", "ドキュメント"),
    "code": ("実装", "プログラム", "コード", "バグ", "アプリ"),
    "research": ("調査", "リサーチ", "比較"),
}


def _kind_for(instruction):
    text = instruction or ""
    keyword_groups = (*_TYPE_KEYWORDS, *_JA_KIND.items())
    for name, words in keyword_groups:
        if any(word in text for word in words):
            return name
    return "case"


def build_identity(case_id, instruction, now=None):
    """Pure: the identity a case with this id and instruction gets."""
    instruction = instruction or ""
    moment = now or datetime.now(timezone.utc)
    day = moment.strftime("%Y%m%d")
    suffix = re.sub(r"[^0-9a-f]", "", (case_id or "").lower())[-4:]
    slug = "%s-%s-%s" % (_kind_for(instruction), day, suffix or "0000")
    return {
        "slug": slug,
        "brief_text": instruction,
        "sha256": hashlib.sha256(
            instruction.encode("utf-8")).hexdigest(),
        "source_quote": instruction,
        "frozen_at": moment.isoformat(),
    }


def header(identity, plan_ref=None):
    """The header block prepended to a case's dispatch instructions."""
    if not identity:
        return ""
    quote = (identity.get("source_quote") or "").strip()
    if len(quote) > 200:
        quote = quote[:200] + "..."
    ref = "（plan_ref: %s）" % plan_ref if plan_ref else ""
    return (
        "【案件】%s%s\n"
        "【確定 brief】sha256:%s\n"
        "依頼原文: 「%s」\n"
        "※ brief に無い題材・条件を足さないこと。\n"
        % (identity.get("slug") or "", ref,
           (identity.get("sha256") or "")[:12], quote))
