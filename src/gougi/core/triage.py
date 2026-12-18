# SPDX-License-Identifier: Apache-2.0
"""Agenda classification, valve judgment, and subtask-plan validation.

Rewritten Step-1 module (contract-compatible with harness.triage):
- Preserves all public entry points, test stub boundaries (_lite_plan_text),
  and SPEC-INVENTORY invariants (nominee coverage, skip_valve).
- Fixes: hardcoded DB path & leaked sqlite3 connection in _seat_profile_lines,
  fragile brace-counting JSON parser in _decode_json_answer (now raw_decode),
  duplicated env flag parsing, duplicated Lite tuple unpacking, and duplicated
  planner prompt assembly.
- Zero additional resident memory (stateless helpers, short-lived read-only
  SQLite connection with explicit close).
"""
import json
import os
import re
import urllib.request

from . import settings, seats


# ------------------------------------------------------------------
# Constants & environment flags
# ------------------------------------------------------------------

NON_ASSIGNABLE_SEATS = settings.NON_ASSIGNABLE_SEATS
ASSIGNABLE_SEATS = [
    seat for seat in seats.seat_ids()
    if seat not in NON_ASSIGNABLE_SEATS
]

_SUBTASK_URL = os.environ.get("GOUGI_SUBTASK_URL", "")
_SUBTASK_TIMEOUT_S = 120

CONVERSATION_MARKER = "会話モードで"

_DELIVERABLE_KEYWORDS = (
    "作って", "作成", "生成", "実装", "書いて", "描いて", "プログラム",
    "コード", "画像", "動画", "レンダ", "設計", "調査して", "まとめて",
    "SONG", "SPEAK", "Blender",
)
_DELIVERABLE_SIGNALS = (
    "作って", "作る", "作成", "書いて", "実装", "開発",
    "プログラム", "アプリ", "ゲーム", "ツール", "スクリプト",
    "ファイル", "ページ", "サイト", "楽譜", "納品",
    "レポートを", "文書を", "コードを", "システム",
)
_NONFILE_DELIVERABLE_SIGNALS = (
    "判定して", "結論を出", "案を出", "一覧に", "リストに",
    "ランキング",
)
_EXCHANGE_SIGNALS = (
    "ディベート", "討論", "議論し", "議論して", "議論し合",
    "話し合", "対話し", "意見交換", "会話実験", "雑談",
)
_EXCHANGE_NEGATIONS = (
    "いらない", "不要", "しない", "じゃなく", "ではなく",
    "せずに", "なしで", "止めて", "やめて", "いりません",
)
DISCUSSION_MARKERS = (
    "話し合い", "話し合って", "話し合う", "ディベート", "意見交換",
    "座談", "相談に乗", "相談させて", "相談です", "議論して",
    "意見を聞かせ", "意見を聞き", "どう思いますか", "どう思うか",
    "壁打ち",
)
TEST_PURPOSE_MARKERS = (
    "速度テスト", "動作テスト", "測定テスト", "テストです",
    "テストとして", "お試し", "試しに作", "試しにや",
    "ベンチマークとして", "平常速度", "速度を測", "時間を測",
)
_EXPLICIT_SKIP_VALVE_MARKERS = (
    "草案不要", "valve不要", "skip valve", "no valve",
)

_GREETING_RE = re.compile(
    r"^(?:hi|hello|hey|こんにちは|こんばんは|おはよう(?:ございます)?|"
    r"やあ|どうも|ありがとう|thanks|thank you|お疲れ様|おつかれさま)"
    r"[!！。\s]*$",
    re.IGNORECASE,
)
_QUESTION_RE = re.compile(
    r"(?:[?？]\s*|(?:ですか|ますか|でしょうか|かな|って何|とは|教えて|"
    r"わかる|できますか|いいですか)[。！!\s]*)$",
    re.IGNORECASE,
)
_FENCE_EDGE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE | re.DOTALL)
_CANDIDATE_WRAPPER_KEYS = ("content", "text", "answer", "response", "output")
_JSON_DECODER = json.JSONDecoder()

# Operational seat profiles are host configuration: seat rows may
# carry a "profile" note; core ships none.
SEAT_PROFILES = {}

_DIVISION_CRAFT = (
    "分担の作法: まず議題の形式を見て、その形式が要求する役割から"
    "分担を組み立ててください。定型の役割表から選ぶのではありま"
    "せん。例: 討論・ディベートなら賛成側と反対側に席を分け、"
    "残りを審判・論点整理・事実確認に回す（賛成3席・反対3席・"
    "審判4席のような配分もできます）。調査なら観点や情報源ごとに"
    "分ける。制作なら工程（素材づくり→加工→検証→統合）で分ける。"
    "文章なら観点ごとの執筆と校正・統合に分ける。\n"
    "議題と無関係な定型ロールの流用は禁止です（例: ディベートの"
    "議題にフロントエンド実装・バックエンド開発・コードレビュー"
    "などを割り当てること）。全席に振る場合も、余った席には"
    "その形式の中で意味のある役（審判・検証・反対意見・要約"
    "など）を与えてください。\n"
    "先行者: 分担の最初に、最も適した席を先行者として置き、"
    "その席が最初に動いて骨格（草案の役割）を成果物として"
    "出すようにしてください。他の席はその骨格を土台に編集・"
    "拡張・検証する分担にしてください。\n"
)


def _env_flag(name, allowed=("off", "on"), default="off"):
    value = str(os.environ.get(name, default)).strip().lower()
    return value if value in allowed else default


def conversation_flag():
    """GOUGI_CONVERSATION: off (default) / shadow / on."""
    return _env_flag("GOUGI_CONVERSATION", ("off", "shadow", "on"))


def work_reply_flag():
    """GOUGI_WORK_REPLY: off (default) / shadow / on."""
    return _env_flag("GOUGI_WORK_REPLY", ("off", "shadow", "on"))


def promote_flag():
    """GOUGI_PROMOTE: on / off (code default off)."""
    return _env_flag("GOUGI_PROMOTE", ("off", "on"))


def consult_flag():
    """GOUGI_CONSULT: on / off (code default off)."""
    return _env_flag("GOUGI_CONSULT", ("off", "on"))


# ------------------------------------------------------------------
# Backstage Lite & shadow helpers
# ------------------------------------------------------------------

def _unwrap_lite_answer(answer):
    if isinstance(answer, (tuple, list)):
        return answer[0] if answer else ""
    return answer


def _call_backstage_lite(prompt):
    """Boundary to the host lite-model hook (returns text or None)."""
    try:
        from . import hooks
        lite = hooks.get("lite_text")
        if lite is None:
            return None
        return _unwrap_lite_answer(lite(prompt))
    except Exception:
        return None


def _lite_plan_text(prompt):
    """Isolated Flash Lite boundary (stubbed in unit tests)."""
    return _call_backstage_lite(prompt)


def _note_shadow(text, field, value):
    try:
        from . import hooks
        shadow = hooks.get("decision_shadow")
        if shadow is not None:
            shadow.note_lite(text, field, value)
    except Exception:
        pass


# ------------------------------------------------------------------
# Text signals & agenda classification
# ------------------------------------------------------------------

def _as_str(value):
    if isinstance(value, str):
        return value
    return "" if value is None else str(value)


def _strip_quoted(text):
    """Remove fenced code, inline code, and blockquote lines."""
    text = re.sub(r"```.*?```", " ", text, flags=re.DOTALL)
    text = re.sub(r"`[^`\n]*`", " ", text)
    return "\n".join(
        line for line in text.splitlines()
        if not line.lstrip().startswith(">")
    )


def _sentences(text):
    return [s for s in re.split(r"[。！？\n]+", text) if s.strip()]


def _exchange_sentences(cleaned):
    hits = []
    for sentence in _sentences(cleaned):
        if any(neg in sentence for neg in _EXCHANGE_NEGATIONS):
            continue
        if any(sig in sentence for sig in _EXCHANGE_SIGNALS):
            hits.append(sentence)
    return hits


def deliverable_signal(instruction):
    """Deterministic deliverable hint used to gate the length fallback."""
    text = _as_str(instruction)
    return any(marker in text for marker in _DELIVERABLE_SIGNALS)


def discussion_signal(instruction):
    """Deterministic discussion-form hint (closes valve before Lite)."""
    text = _as_str(instruction)
    return any(marker in text for marker in DISCUSSION_MARKERS)


def test_purpose_signal(instruction):
    """Deterministic test/measurement-purpose hint (closes valve before Lite)."""
    text = _as_str(instruction)
    return any(marker in text for marker in TEST_PURPOSE_MARKERS)


def _deliverable_present(cleaned):
    if deliverable_signal(cleaned):
        return True
    lowered = cleaned.casefold()
    if any(kw.casefold() in lowered for kw in _DELIVERABLE_KEYWORDS):
        return True
    return any(sig in cleaned for sig in _NONFILE_DELIVERABLE_SIGNALS)


def _lite_conversation_verdict(text):
    prompt = (
        "次の投稿を判定してください。部屋の住人同士のやり取り"
        "（会話や対話の実験、ディベートや議論、相談、検証の"
        "やり取り）で完結する依頼なら CONVERSATION、成果物"
        "（ファイルとして作って渡すもの）や実行作業が主目的なら "
        "WORK とだけ返してください。一語だけ返し、説明は不要です。"
        "\n\n投稿:\n" + text
    )
    raw = _call_backstage_lite(prompt)
    if raw is None:
        return None
    answer = str(raw).strip().upper()
    if answer.startswith("CONVERSATION"):
        return True
    if answer.startswith("WORK"):
        return False
    return None


def conversation_check(text, nominees=None):
    """Return (is_conversation, reason). Requires >= 2 assignable nominees."""
    text = _as_str(text)
    roster = [seat for seat in (nominees or ()) if seat in ASSIGNABLE_SEATS]
    if len(roster) < 2:
        return False, "conversation needs two or more nominees"
    cleaned = _strip_quoted(text)
    if CONVERSATION_MARKER in text:
        return True, "explicit conversation marker"
    if _exchange_sentences(cleaned):
        if not _deliverable_present(cleaned):
            return True, "exchange signal without a deliverable signal"
        if _lite_conversation_verdict(cleaned) is True:
            return True, "Lite judged the exchange itself the point"
        return False, "deliverable signal present; not a conversation"
    if _lite_conversation_verdict(cleaned) is True:
        return True, "Lite classified as conversation"
    return False, "no exchange signal"


def classify(text, nominees=None):
    kind, reason = _classify(text, nominees=nominees)
    _note_shadow(text, "kind", kind)
    return kind, reason


def _classify(text, nominees=None):
    """Return (kind, reason) for chat, light, work, or conversation."""
    stripped = _as_str(text).strip()
    if not stripped or len(stripped) <= 2:
        return "chat", "empty or very short text"
    if stripped.startswith("/"):
        return "chat", "command prefix"
    if _GREETING_RE.fullmatch(stripped):
        return "chat", "pure greeting"
    if conversation_flag() == "on":
        is_conv, why = conversation_check(stripped, nominees)
        if is_conv:
            return "conversation", why
    lowered = stripped.casefold()
    if any(kw.casefold() in lowered for kw in _DELIVERABLE_KEYWORDS):
        return "work", "deliverable keyword"
    if len(stripped) >= 120:
        return "work", "long instruction (at least 120 characters)"
    if _QUESTION_RE.search(stripped):
        return "light", "short question form"

    prompt = (
        "次の投稿を分類してください。実行可能な作業・成果物を求めているなら WORK、"
        "短い質問や会話だけなら LIGHT のどちらか一語だけを返してください。"
        "説明や前置きは不要です。\n\n投稿:\n" + stripped
    )
    raw = _call_backstage_lite(prompt)
    if raw is not None:
        answer = str(raw).strip().upper()
        if re.match(r"^LIGHT(?:\b|$)", answer) or re.match(r"^(?:軽い|会話|質問)", answer):
            return "light", "backstage Lite classified as light"
        if re.match(r"^WORK(?:\b|$)", answer) or re.match(r"^作業", answer):
            return "work", "backstage Lite classified as work"
    return "work", "ambiguous text; defaulting to work"


# ------------------------------------------------------------------
# JSON decoding & candidate unwrapping
# ------------------------------------------------------------------

def _decode_json_answer(value):
    """Decode a model answer (plain JSON, fenced JSON, or prose-wrapped object).

    Uses json.JSONDecoder.raw_decode so braces inside JSON strings never
    corrupt extraction and worst-case scanning stays linear over valid blocks.
    """
    if isinstance(value, (dict, list)):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.startswith("```"):
        text = _FENCE_EDGE_RE.sub("", text).strip()
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        pass
    pos = text.find("{")
    while pos >= 0:
        try:
            parsed, _end = _JSON_DECODER.raw_decode(text, pos)
        except ValueError:
            pos = text.find("{", pos + 1)
            continue
        if isinstance(parsed, dict):
            return parsed
        pos = text.find("{", pos + 1)
    return None


def _answer_candidates(payload):
    """Extract answer alternatives from common tool response shapes."""
    if isinstance(payload, list):
        return list(payload)
    if not isinstance(payload, dict):
        return [payload]
    for key in ("answers", "results", "responses", "candidates"):
        value = payload.get(key)
        if isinstance(value, list):
            return value
    for key in ("data", "result"):
        value = payload.get(key)
        if isinstance(value, (dict, list)):
            return _answer_candidates(value)
    return [payload]


def _unwrap_candidate(candidate, *, required_key=None, nested_types=None):
    decoded = _decode_json_answer(candidate)
    if not isinstance(decoded, dict):
        return None
    if required_key is not None and required_key in decoded:
        return decoded
    for key in _CANDIDATE_WRAPPER_KEYS:
        if key not in decoded:
            continue
        value = decoded[key]
        if nested_types is not None and not isinstance(value, nested_types):
            continue
        nested = _unwrap_candidate(
            value, required_key=required_key, nested_types=nested_types
        )
        if nested is not None:
            return nested
    return decoded if required_key is None else None


def _candidate_verdict(candidate):
    """Unwrap a small JSON verdict ({"heavy": ...} / {"task": ...})."""
    return _unwrap_candidate(candidate, nested_types=(str, dict))


def _candidate_plan(candidate):
    """Unwrap an answer item to a JSON plan containing 'assignments'."""
    return _unwrap_candidate(candidate, required_key="assignments")


# ------------------------------------------------------------------
# Valve judgment & content-free clarify guard
# ------------------------------------------------------------------

def judge_valve_tier(instruction):
    """Return 'none' | 'draft' | 'draft_finalize', or None when unjudgeable."""
    verdict = _judge_valve(instruction)
    if verdict is None:
        return None
    heavy, tier = verdict
    if not heavy:
        return "none"
    return tier if tier in ("draft", "draft_finalize") else "draft_finalize"


def judge_heavy(instruction):
    """Return True/False for heavy deliverable work, or None when unjudgeable."""
    verdict = _judge_valve(instruction)
    return None if verdict is None else verdict[0]


def _judge_valve(instruction):
    """Return (heavy, tier) or None when Lite cannot judge."""
    text_in = _as_str(instruction)
    if discussion_signal(text_in) or test_purpose_signal(text_in):
        return (False, "none")
    if any(k in text_in for k in _EXPLICIT_SKIP_VALVE_MARKERS):
        return (False, "none")

    prompt = (
        "次の依頼について判定し、JSONだけを返してください。"
        "説明文は不要です。\n"
        "形式: {\"deliverable\": true, \"heavy\": true, "
        "\"purpose\": \"production\", \"routine\": false, "
        "\"design\": true, \"skip_valve\": false, "
        "\"tier\": \"draft_finalize\"} "
        "のように返してください。\n"
        "deliverable=true: 依頼が成果物を求めている。成果物とは、"
        "ファイルとして作って渡すもの（コード、文書の本文、楽譜、"
        "遊べるページ、アプリ、データ等）。deliverable=false: "
        "会話や対話の実験、ディベートや議論、質問への回答、相談、"
        "検証のやり取りなど、部屋の中のやり取りで完結する依頼。"
        "長さや複雑さは deliverable の判定には関係ありません。\n"
        "purpose: 依頼の目的。production=本番の成果物が目的。"
        "test=テスト・測定・試行・速度確認が目的で、成果物の質"
        "より素の実行や所要時間が知りたいもの。conversation="
        "やり取り自体が目的。依頼文にテスト・測定・試し等の"
        "明示があれば test にしてください。\n"
        "routine=true: 工程が複数あっても、各工程が定型手順"
        "（作る→変換する→配置する→確認する等）の繰り返しで、"
        "担当席が単独で進められる作業。routine=false: 手順自体"
        "を考えたり、未知の問題を解いたりする必要がある作業。\n"
        "design=true: 成果物の設計判断・構成の統合・仕様の"
        "決定が要る。design=false: やることが決まっていて"
        "実行するだけ。\n"
        "heavy=true: design が必要な重い作業。工程の多さや"
        "要素の多さだけでは heavy にしないでください。各工程が"
        "定型なら heavy=false です。heavy=false: 単純な確認、"
        "短い作業、定型工程の組み合わせ。\n"
        "tier: heavy な場合の層。draft=品質の下限は担保すべき"
        "重い作業だが、細部を詰めても価値があまり上がらない"
        "もの。草案で骨組みと判断を固めれば十分で、仕上げは"
        "担当席の統合で足ります。draft_finalize=本当にがちがち"
        "に良いものを作る時。具体的には、(a) 依頼文自体に最高"
        "品質・徹底的に詰める等の細部への強い要求がある場合、"
        "(b) 基盤・全体設計で、後工程全体がその判断に依存し、"
        "設計ミスの手戻りが大きい場合（新しいゲームやシステム"
        "の全体設計、シミュレータの数値手法選定など）。"
        "単に工程が多い・成果物が大きいだけでは draft です。"
        "調査・比較・まとめは、設計判断を伴わない限り原則"
        "heavy=false（草案も不要）としてください。\n"
        "判定例: 実在物の3Dモデル制作=draft、新作ゲームの全体"
        "設計+実装=draft_finalize、シミュレータの数値手法を含む"
        "設計書=draft_finalize、選択肢の調査と比較表=none、"
        "既存機能のバグ修正=draft、既存アプリへの機能追加="
        "draft、代表作級の最高品質要求=draft_finalize。"
        "heavy=false の時は tier は draft で構いません。\n"
        "skip_valve=true: 依頼者が草案工程を"
        "使わないよう明示している（言い回しは問わない）。"
        "担当席一人でやらせる指示も含む。\n"
        "依頼:\n%s" % text_in
    )
    raw = _lite_plan_text(prompt)
    if not raw:
        return None
    candidate = _candidate_verdict(raw)
    if (not isinstance(candidate, dict)
            or "heavy" not in candidate
            or "deliverable" not in candidate):
        return None
    try:
        from . import hooks
        shadow = hooks.get("decision_shadow")
        if shadow is not None:
            shadow.observe(instruction, candidate)
    except Exception:
        pass
    if candidate.get("skip_valve") is True:
        return (False, "none")
    if not (bool(candidate["deliverable"]) and bool(candidate["heavy"])):
        return (False, "none")
    purpose = str(candidate.get("purpose") or "").strip().lower()
    if purpose and purpose != "production":
        return (False, "none")
    if candidate.get("routine") is True or candidate.get("design") is False:
        return (False, "none")
    tier = str(candidate.get("tier") or "").strip().lower()
    return (True, tier if tier in ("draft", "draft_finalize") else "draft_finalize")


def clarify_question(instruction):
    question = _clarify_question(instruction)
    _note_shadow(instruction, "clarify_asked", question is not None)
    return question


def _clarify_question(instruction):
    """Return a one-line question if the instruction names no object of work."""
    prompt = (
        "次の投稿に、実行できる具体的な作業の対象（作る物・直す物・"
        "調べる物・書く物など）が示されているかを判定し、JSONだけを"
        "返してください。説明文は不要です。\n"
        "形式: {\"task\": true} または "
        "{\"task\": false, \"question\": \"<聞き返す一文>\"}\n"
        "task=false は、道具や機能の名前・使い方の希望だけが書かれて"
        "いて対象が何も無い場合と、挨拶や相づちだけの場合に限ります。"
        "「これを直して」のように対象が代名詞でも、作業の動詞と対象が"
        "あれば task=true です。question は投稿者への丁寧な一文で"
        "書いてください。\n"
        "投稿:\n%s" % _as_str(instruction)
    )
    raw = _lite_plan_text(prompt)
    if not raw:
        return None
    candidate = _candidate_verdict(raw)
    if not isinstance(candidate, dict) or "task" not in candidate:
        return None
    if candidate["task"]:
        return None
    question = str(candidate.get("question") or "").strip()
    return question or None


# ------------------------------------------------------------------
# Seat profiles & assignment plan validation / generation
# ------------------------------------------------------------------

def _cooling_lanes(db_path=None):
    """Delegate to store.cooling_lanes (Step 0 consolidation)."""
    from . import store as _store
    return _store.cooling_lanes(db_path=db_path)


def _seat_profile_lines(seats, db_path=None):
    """Planner-facing seat lines: residents 'aa' + operational profile + cooldown."""
    cooling = _cooling_lanes(db_path=db_path)
    lines = []
    for seat in seats or ():
        try:
            aa = seats.get(seat).get("aa") or ""
        except Exception:
            aa = ""
        ops = SEAT_PROFILES.get(seat, "")
        parts = []
        if aa:
            parts.append("能力: " + aa)
        if ops:
            parts.append("運用: " + ops)
        if seat in cooling:
            parts.append("上限中: %s まで使用不可" % cooling[seat])
        lines.append("- %s: %s" % (seat, " ／ ".join(parts)))
    return "\n".join(lines)


def validate_plan(plan, seats, max_assignments=None, required_seats=None):
    """Return (ok, errors) after validating an assignment plan.

    SPEC-INVENTORY #1: every seat in required_seats (human nominees) must
    receive an assignment; a plan missing any nominee is invalid.
    """
    errors = []
    valid_seats = set(seats or ()) - NON_ASSIGNABLE_SEATS
    cap = 3 if max_assignments is None else max_assignments
    if not isinstance(plan, dict):
        return False, ["plan must be an object"]
    assignments = plan.get("assignments")
    if not isinstance(assignments, list):
        return False, ["assignments must be a list"]
    if not 1 <= len(assignments) <= cap:
        errors.append("assignments must contain 1..%d entries" % cap)

    assigned_seats = []
    has_required = False
    for index, assignment in enumerate(assignments):
        label = "assignment %d" % (index + 1)
        if not isinstance(assignment, dict):
            errors.append(label + " must be an object")
            continue
        seat = assignment.get("seat")
        if not isinstance(seat, str) or seat not in valid_seats:
            errors.append("%s has invalid seat %r" % (label, seat))
        else:
            assigned_seats.append(seat)
        for field in ("task", "scope"):
            value = assignment.get(field)
            if not isinstance(value, str) or not value.strip():
                errors.append("%s requires non-empty %s" % (label, field))
        required = assignment.get("required")
        if not isinstance(required, bool):
            errors.append("%s requires a boolean required field" % label)
        elif required:
            has_required = True

    if len(assigned_seats) != len(set(assigned_seats)):
        errors.append("assignment seats must be unique")
    missing = [seat for seat in (required_seats or ()) if seat not in assigned_seats]
    if missing:
        errors.append("missing nominated seats: %s" % ", ".join(missing))
    integrator = plan.get("integrator")
    if not isinstance(integrator, str) or integrator not in assigned_seats:
        errors.append("integrator must be one of the assigned seats")
    if not has_required:
        errors.append("at least one assignment must be required")
    return not errors, errors


def _nominee_coverage_clause(seat_list, all_addressed=False):
    if all_addressed or not seat_list:
        return ""
    return (
        "候補seatは依頼者が指名した席です。全員を必ずassignmentsに"
        "含めてください（関係の薄い席は軽い確認・レビュー役で"
        "構いません）。assignmentsはちょうど%d件で、1席でも欠けた"
        "計画は無効です。\n" % len(seat_list)
    )


def _build_plan_prompt(instruction, seat_list, *, all_addressed=False, for_lite=True):
    """Single prompt builder shared by Lite primary and SUBTASK fallback."""
    header = (
        "あなたは作業の役割分担を決める裏方です。各席の強み弱みを踏まえ、"
        "分担計画を作成し、JSONだけを返してください。説明文やMarkdownは"
        "不要です。\n"
        if for_lite else
        "分担計画を作成し、JSONだけを返してください。説明文やMarkdownは不要です。\n"
    )
    scope_note = (
        "scopeは席ごとに重ならない書き込み範囲にしてください。\n"
        if for_lite else ""
    )
    addressee_note = (
        "この投稿はメンションなし＝あなた（裏方）宛てです。あなたが"
        "役割を分担して各席を召喚するのが返答になります。分担は"
        "全席を対象に振ってください（軽い確認・レビュー担当でも"
        "構いません）。\n"
        if all_addressed else
        _nominee_coverage_clause(seat_list, all_addressed)
    )
    quality_note = (
        "分担の質: 席の強みと無関係な実作業を割り当てないでください。"
        "関係の薄い席は軽い確認・レビュー役に留めてください。"
        "先行プロトタイプがある議題では、それを土台に編集・拡張・"
        "補強する作業を優先してください。\n"
        if for_lite else ""
    )
    return (
        header
        + "形式: {\"assignments\":[{\"seat\":\"<id>\",\"task\":\"...\","
          "\"scope\":\"...\",\"required\":true}],\"integrator\":\"<id>\",\"announce\":\"...\"}\n"
        + "announceには、部屋に分担を知らせる一言を、あなた自身の"
          "言葉で1〜2文で書いてください（箇条書きではなく普通の文で）。\n"
        + "taskとscopeは日本語で簡潔に書いてください。"
          "assignmentsは1〜%d件、seatは候補から重複なく選び、少なくとも1件を"
          "required=trueにしてください。integratorは割当済みseatの1つです。"
          % len(seat_list)
        + scope_note
        + addressee_note
        + quality_note
        + _DIVISION_CRAFT
        + "制作系の制約: 歌唱（歌声）は生成できません。楽曲はインストゥルメンタル"
          "として作ってください。歌詞だけの分担は歌唱とセットでなければ成果物に"
          "ならないため、原則として割り当てないでください。\n"
        + "候補seatと強み弱み:\n%s\n議題:\n%s"
          % (_seat_profile_lines(seat_list), _as_str(instruction))
    )


def _plan_via_lite(instruction, seat_list, all_addressed=False):
    prompt = _build_plan_prompt(
        instruction, seat_list, all_addressed=all_addressed, for_lite=True
    )
    raw = _lite_plan_text(prompt)
    if not raw:
        return None
    candidate_plan = _candidate_plan(raw)
    if candidate_plan is None:
        return None
    valid, _errors = validate_plan(
        candidate_plan,
        seat_list,
        max_assignments=len(seat_list),
        required_seats=None if all_addressed else seat_list,
    )
    return candidate_plan if valid else None


def plan(instruction, seats, all_addressed=False):
    """Plan via Flash Lite first; fall back to the battle planner."""
    seat_list = list(seats or ())
    lite_plan = _plan_via_lite(instruction, seat_list, all_addressed=all_addressed)
    if lite_plan is not None:
        return lite_plan

    prompt = _build_plan_prompt(
        instruction, seat_list, all_addressed=all_addressed, for_lite=False
    )
    body = json.dumps(
        {"prompt": prompt, "requester": "triage"}, ensure_ascii=False
    ).encode("utf-8")
    request = urllib.request.Request(
        _SUBTASK_URL,
        data=body,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=_SUBTASK_TIMEOUT_S) as response:
            payload = json.loads(response.read().decode("utf-8"))
        for candidate in _answer_candidates(payload):
            candidate_plan = _candidate_plan(candidate)
            if candidate_plan is None:
                continue
            valid, _errors = validate_plan(
                candidate_plan,
                seat_list,
                max_assignments=len(seat_list),
                required_seats=None if all_addressed else seat_list,
            )
            if valid:
                return candidate_plan
    except Exception:
        return None
    return None


# ------------------------------------------------------------------
# Plan v2 template fills (Lite-only LLM boundary)
# ------------------------------------------------------------------

def _fill_prompt(ctx):
    from . import plan_v2
    catalog = plan_v2.load_catalog()
    lines = []
    for template_id in sorted(catalog):
        template = catalog[template_id]
        lines.append(
            "- %s（%s）" % (template_id, template.get("match_hint") or "")
        )
        for name, slot in (template.get("slots") or {}).items():
            lines.append(
                "  - %s%s: %s"
                % (
                    name,
                    "（任意）" if slot.get("optional") else "",
                    slot.get("task") or "",
                )
            )
    profiles = _seat_profile_lines(ctx.get("seats") or [])
    return (
        "あなたは作業の役割分担を決める裏方です。テンプレートを1つ"
        "選び、スロットに席を割り当てる fill を JSON だけを返して"
        "ください。説明文やMarkdownは不要です。\n"
        "形式: {\"template\":\"<id>\",\"brief\":{\"title\":\"...\","
        "\"deliverable\":\"...\",\"constraints\":[\"...\"],"
        "\"source_quote\":\"...\"},\"fill\":{\"<スロット名>\":"
        "{\"seat\":\"<席id>\",\"include\":true,\"note\":\"...\"}},"
        "\"announce\":\"...\"}\n"
        "- 出力は JSON 1個のみ。ファイルパス・依存関係・工程の追加は"
        "書かない（テンプレートが決める）。\n"
        "- 依頼に当てはまるテンプレートが無い場合は "
        "\"template\":\"solo\" を選ぶ。新しい工程を発明しない。\n"
        "- brief.source_quote には人間の依頼文から一字一句そのまま"
        "抜き出した部分を入れる。\n"
        "- 依頼文に書かれていない題材・ジャンル・条件を brief に"
        "足さない。\n"
        "- 全スロットにエントリを書く。任意スロットは不要なら "
        "include:false とし、使う場合は席を必ず入れる。必須スロット"
        "には必ず席を入れる。\n"
        "- announce には、部屋に分担を知らせる一言をあなた自身の"
        "言葉で1〜2文で書く。\n"
        "テンプレート目録:\n%s\n候補seatと強み弱み:\n%s\n依頼:\n%s"
        % ("\n".join(lines), profiles, ctx.get("instruction") or "")
    )


def request_fill(ctx):
    """First fill attempt for plan v2 (Lite). None when unusable."""
    raw = _lite_plan_text(_fill_prompt(ctx))
    return _decode_json_answer(raw) if raw else None


def request_repair(ctx, fill, errors):
    """Repair round: show validator errors and ask Lite for a fixed fill."""
    lines = "\n".join(
        "- [%s] %s: %s%s"
        % (
            e.code,
            e.path,
            e.message,
            "（%s）" % e.hint if e.hint else "",
        )
        for e in errors
    )
    prompt = (
        _fill_prompt(ctx)
        + "\n\n前回の出力に以下の問題がありました。問題の箇所だけ"
          "直した JSON を出力してください。\n"
        + lines
        + "\n前回の出力:\n"
        + json.dumps(fill, ensure_ascii=False)
    )
    raw = _lite_plan_text(prompt)
    return _decode_json_answer(raw) if raw else None

