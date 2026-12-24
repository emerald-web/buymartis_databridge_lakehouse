"""BuyMartis Copilot (preview) — the staff-facing front door.

One chat box: any question in plain English -> routed by the M03-graded brain
(supervisor.py) to Genie (analytics), the RAG endpoint (policy), fixed help text,
or a refusal. Ambiguity is a conversation (D11): the clarifying options include
"Both together", which composes the policy half + the data half in one answer,
each half citing its source. Every answer carries a relay-safe INTERNAL/SHAREABLE
tag (D10). Turns and feedback are logged for governance (D9/R2,R3). Failures
surface an escalation card with full context — never a silent retry, never a
blank screen (D9/R3).
"""
import time
import uuid
from datetime import datetime, timezone

import streamlit as st
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem

from backends import (
    CLARIFY_LEAD,
    CLARIFY_OPTIONS,
    HELP_TEXT,
    REFUSAL_TEXT,
    _decompose,
    ask_both,
    ask_genie,
    ask_rag,
    rewrite_question,
)
from supervisor import RoutingError, route

st.set_page_config(page_title="BuyMartis Copilot", page_icon="🛒", layout="centered")

WAREHOUSE_ID = "c490000b3aa83d10"
SESSIONS_TABLE = "databridge_catalog.routing.supervisor_sessions"
FEEDBACK_TABLE = "databridge_catalog.routing.supervisor_feedback"

ESCALATION = (
    "I couldn't complete that — the {which} is unavailable right now.\n\n"
    "**What happened (for the data team):** {err}\n\n"
    "This is usually temporary (a short rate limit or a busy service) — please ask again "
    "in a minute. Your conversation is not lost."
)


@st.cache_resource
def client():
    return WorkspaceClient()


def _exec(sql, params):
    client().statement_execution.execute_statement(
        statement=sql,
        warehouse_id=WAREHOUSE_ID,
        parameters=[StatementParameterListItem(name=k, value=v) for k, v in params.items()],
        wait_timeout="30s",
    )


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log_turn(sid, question, decision, backend, confidence, latency_s, answer):
    """D9/R2 — every turn lands in the governed sessions table. Best-effort: logging
    trouble must never block or lose the answer itself."""
    try:
        _exec(
            f"INSERT INTO {SESSIONS_TABLE} "
            "(logged_at, session_id, question_text, decision, backend, confidence, latency_s, answer_text) "
            "VALUES (:ts, :sid, :q, :dec, :be, :conf, :lat, :ans)",
            {
                "ts": _now(), "sid": str(sid), "q": str(question),
                "dec": str(decision), "be": str(backend),
                "conf": "" if confidence is None else str(confidence),
                "lat": "" if latency_s is None else str(latency_s),
                "ans": (answer or "")[:4000],
            },
        )
    except Exception as e:
        st.warning(f"Session logging is temporarily unavailable ({str(e)[:120]}) — your answer below is unaffected.")


def log_feedback(sid, question, decision, rating):
    """D9/R3 — thumbs feedback lands in the governed feedback table."""
    try:
        _exec(
            f"INSERT INTO {FEEDBACK_TABLE} "
            "(logged_at, session_id, question_text, decision, rating) "
            "VALUES (:ts, :sid, :q, :dec, :r)",
            {"ts": _now(), "sid": str(sid), "q": str(question), "dec": str(decision), "r": rating},
        )
        st.toast("Thanks — feedback recorded.")
    except Exception as e:
        st.warning(f"Could not record feedback ({str(e)[:120]}) — please mention it to the data team.")


def tag_note(tag):
    if tag == "INTERNAL":
        return "🔴 **INTERNAL** — for BuyMartis staff only. If a customer needs context, summarise in your own words."
    return "🟢 **SHAREABLE** — safe to relay to customers and suppliers."


def _turn_answer(t):
    k = t["kind"]
    if k in ("help", "refusal"):
        return t.get("answer")
    if k == "composed":
        parts = [h.get("answer") or h.get("error", "") for h in t["result"]["halves"]]
        if t["result"].get("recommendation"):
            parts.append("RECOMMENDATION: " + str(t["result"]["recommendation"]))
        return " | ".join(parts)
    if k in ("rag", "genie"):
        return t["result"].get("answer")
    return t.get("error") or ""


def _turn_backend(t):
    if t.get("result"):
        if t["kind"] == "composed":
            return "composed_rag_genie"
        return t["result"].get("backend")
    return {
        "help": "supervisor_fixed_text", "refusal": "refusal", "clarify": "clarifying_question",
        "router_error": "router_unavailable", "backend_error": "specialist_unavailable",
    }.get(t["kind"], t["kind"])


def commit(t):
    """Append a completed turn to history AND log it to the sessions table (D9/R2)."""
    ss = st.session_state
    ss.history.append(t)
    r = t.get("route")
    log_turn(
        ss.sid,
        t["question"],
        r["decision"] if r else t["kind"],
        _turn_backend(t),
        r.get("confidence") if r else None,
        r.get("latency_s") if r else None,
        _turn_answer(t),
    )


def escalate(which, err):
    st.error(ESCALATION.format(which=which, err=str(err)[:400]))


def _route_with_retry(question, *, waits=(8, 20)):
    """Route with app-level backoff on 429 rate limits (correction 2026-12-24: one 429
    from the AI gateway killed the whole turn during live use, twice in a row). The
    graded supervisor module stays untouched — the retry lives HERE, and a real
    failure still escalates with full context (D9)."""
    for i in range(len(waits) + 1):
        try:
            return route(question)
        except RoutingError as e:
            if "429" in str(e) and i < len(waits):
                time.sleep(waits[i])
                continue
            raise


def render_result(r, header):
    st.markdown(f"**{header}**")
    if r.get("refused"):
        st.info("That policy area isn't covered by the BuyMartis documents. Try rephrasing, or ask about refunds, warranty, loyalty tiers, payments or store hours.")
    else:
        st.markdown(r.get("answer") or "")
        cites = r.get("citations") or []
        if cites:
            with st.expander("Sources"):
                for c in cites:
                    st.markdown(f"• {c}")
    st.caption(f"{tag_note(r.get('tag'))} · {r.get('latency_ms', 0) / 1000:.1f}s · via {r.get('backend')}")


def process_question(q):
    """One question -> one routed, tagged, logged turn. The ONLY entry point."""
    ss = st.session_state
    # D11 follow-through: when a clarifying choice is pending, a typed CONVERSATIONAL
    # answer resolves it instead of routing a new question. People type sentences
    # ("i would like both, give me both response"), not bare keywords — so match on
    # the option word anywhere in the message (correction logged 2026-12-21).
    if ss.pending_clarify:
        _t = q.strip().lower().rstrip("?.!")
        _choice = None
        if "both" in _t:
            _choice = CLARIFY_OPTIONS[2]
        elif "policy" in _t:
            _choice = CLARIFY_OPTIONS[0]
        elif "sales" in _t or "data" in _t or "number" in _t or "figure" in _t:
            _choice = CLARIFY_OPTIONS[1]
        elif _t in ("a", "b", "c"):
            _choice = {"a": CLARIFY_OPTIONS[0], "b": CLARIFY_OPTIONS[1], "c": CLARIFY_OPTIONS[2]}[_t]
        if _choice:
            resolve_clarify(_choice)
            return
    # Follow-up handling (D7-compatible): the router is stateless by design, so the
    # APP composes a standalone question from session history; the router AND the
    # specialist backend both receive it. The user's original wording stays what we
    # display and log. Rewrite failure degrades to the original question (never blocks).
    q_ask = q
    # Correction 2026-12-23: capability questions ('what can you do?') are NEVER
    # rewritten - the rewrite model used to turn them into business-data questions from
    # chat history, which misrouted them to ANALYTICS instead of HELP.
    _help_intent = any(
        s in q.lower()
        for s in ("what can you do", "what can i ask", "who are you", "what are you", "how do you work")
    )
    if ss.history and not _help_intent:
        _rw = rewrite_question(q, ss.history)
        # Correction 2026-12-23: only genuinely context-DEPENDENT messages are rewritten;
        # standalone questions route their own words (self-contained asks picked up
        # entities from old turns, e.g. answering the previous question instead).
        if _rw and _rw.get("standalone_question") and _rw.get("is_follow_up"):
            q_ask = _rw["standalone_question"]
    try:
        d = _route_with_retry(q_ask)
    except RoutingError as e:
        commit({"question": q, "kind": "router_error", "error": str(e)})
        return
    dec = d["decision"]
    if dec == "HELP":
        commit({"question": q, "kind": "help", "route": d, "answer": HELP_TEXT, "tag": "SHAREABLE", "ask": q_ask})
    elif dec == "OUT_OF_SCOPE":
        commit({"question": q, "kind": "refusal", "route": d, "answer": REFUSAL_TEXT, "tag": "SHAREABLE", "ask": q_ask})
    elif dec == "AMBIGUOUS":
        commit({"question": q, "kind": "clarify", "route": d, "chosen": None, "ask": q_ask})
        ss.pending_clarify = {"question": q, "route": d, "ask": q_ask}
    elif dec == "POLICY_KNOWLEDGE":
        try:
            _res = ask_rag(q_ask)
            # Correction 2026-12-23 (user finding #15): when no SPECIFIC policy exists, fall
            # back to the GENERAL policy answer instead of 'not covered' — same behavior the
            # composed path already has. The fallback question is derived only on refusal.
            if _res.get("refused"):
                _fb = (_decompose(q_ask) or {}).get("policy_fallback")
                if _fb:
                    _retry = ask_rag(_fb)
                    if not _retry.get("refused"):
                        _res = _retry
            commit({"question": q, "kind": "rag", "route": d, "result": _res, "ask": q_ask})
        except Exception as e:
            commit({"question": q, "kind": "backend_error", "route": d, "error": str(e), "ask": q_ask})
    else:  # ANALYTICS
        try:
            commit({"question": q, "kind": "genie", "route": d, "result": ask_genie(q_ask), "ask": q_ask})
        except Exception as e:
            commit({"question": q, "kind": "backend_error", "route": d, "error": str(e), "ask": q_ask})


def resolve_clarify(choice):
    """D11 — answer a clarifying choice, including 'both together' (composed answer)."""
    ss = st.session_state
    pc = ss.pending_clarify
    ss.pending_clarify = None
    q0, d = pc["question"], pc["route"]
    qa = pc.get("ask") or q0  # the standalone version composed at clarify time
    for t in ss.history:
        if t["kind"] == "clarify" and t["question"] == q0 and t.get("chosen") is None:
            t["chosen"] = choice
    try:
        if choice == CLARIFY_OPTIONS[0]:
            commit({"question": q0, "kind": "rag", "route": d, "result": ask_rag(qa), "via": "clarify", "ask": qa})
        elif choice == CLARIFY_OPTIONS[1]:
            commit({"question": q0, "kind": "genie", "route": d, "result": ask_genie(qa), "via": "clarify", "ask": qa})
        else:
            commit({"question": q0, "kind": "composed", "route": d, "result": ask_both(qa), "via": "clarify", "ask": qa})
    except Exception as e:
        commit({"question": q0, "kind": "backend_error", "route": d, "error": str(e), "via": "clarify", "ask": qa})


# ---------- UI ----------

st.title("🛒 BuyMartis Copilot")
st.caption("One place for sales answers and policy answers — staff use only. Every answer is tagged 🔴 INTERNAL or 🟢 SHAREABLE for relaying.")

ss = st.session_state
if "sid" not in ss:
    ss.sid = uuid.uuid4().hex[:12]
if "history" not in ss:
    ss.history = []
if "pending_clarify" not in ss:
    ss.pending_clarify = None
if "clarify_choice_pending" not in ss:
    ss.clarify_choice_pending = None

# new question input (pinned to the bottom of the page by Streamlit).
# Processing runs AFTER the render loop so the status bubble shows at the END of the
# conversation — right above this input — instead of the top of the page, where it was
# invisible once the user scrolled past the first turns (correction 2026-12-24, user report).
q = st.chat_input("Ask anything — sales, policy, or both...")

# render conversation so far (backend calls already done — this loop only draws)
for i, t in enumerate(ss.history):
    with st.chat_message("user"):
        st.markdown(t["question"])
    with st.chat_message("assistant"):
        k = t["kind"]
        if k == "help" or k == "refusal":
            st.markdown(t["answer"])
            st.caption(tag_note(t["tag"]))
        elif k == "rag":
            render_result(t["result"], "From the policy documents (RAG):")
        elif k == "genie":
            render_result(t["result"], "From the sales analytics (Genie):")
        elif k == "composed":
            st.markdown("**Both together** — policy from the documents, sales from the data:")
            for h in t["result"]["halves"]:
                if "error" in h:
                    st.warning(f"One half ({h['backend']}) is unavailable right now: {h['error'][:200]} — the other half is shown below as normal.")
                elif h.get("backend") == "rag_endpoint":
                    render_result(h, "Policy documents (RAG):")
                else:
                    render_result(h, "Sales data (Genie):")
            _rec = t["result"].get("recommendation")
            if _rec:
                st.markdown("**What we recommend (policy + data together):**")
                st.markdown(_rec)
            st.caption(f"Composed answer · {t['result']['latency_ms'] / 1000:.1f}s total")
        elif k == "clarify":
            st.markdown(CLARIFY_LEAD)
            _pending_this = (
                ss.pending_clarify and ss.pending_clarify.get("question") == t["question"]
                and t.get("chosen") is None
            )
            if t.get("chosen"):
                st.caption(f"You chose: {t['chosen']}")
            elif _pending_this:
                # D11 buttons render INLINE with the clarifying question (correction
                # logged 2026-12-21: they used to appear detached at the top of the page).
                # 2026-12-23: they only set a flag — the choice is processed at the top of
                # the script (outside this render loop) with a visible status spinner.
                c1, c2, c3 = st.columns(3)
                if c1.button(f"(a) {CLARIFY_OPTIONS[0]}", key=f"cl_a_{i}_{ss.sid}"):
                    ss.clarify_choice_pending = CLARIFY_OPTIONS[0]
                    st.rerun()
                elif c2.button(f"(b) {CLARIFY_OPTIONS[1]}", key=f"cl_b_{i}_{ss.sid}"):
                    ss.clarify_choice_pending = CLARIFY_OPTIONS[1]
                    st.rerun()
                elif c3.button(f"(c) {CLARIFY_OPTIONS[2]}", key=f"cl_c_{i}_{ss.sid}"):
                    ss.clarify_choice_pending = CLARIFY_OPTIONS[2]
                    st.rerun()
        elif k == "router_error":
            escalate("routing service", t["error"])
        elif k == "backend_error":
            escalate("specialist backend", t["error"])
        # routing transparency line
        if t.get("route"):
            d = t["route"]
            if d.get("confidence") is not None:
                st.caption(f"routed → {d['decision']} · confidence {d['confidence']} · {d['latency_s']}s")
            else:
                st.caption(f"routed → {d['decision']} by rule ({d.get('reason')})")
        if t.get("ask") and t["ask"] != t["question"]:
            st.caption(f"understood as: {t['ask']}")
        # feedback buttons (D9/R3) — every answerable turn
        if k not in ("clarify",) and not t.get("fb_given"):
            fc1, fc2, _ = st.columns([1, 1, 8])
            if fc1.button("👍", key=f"fb_up_{i}", help="Helpful"):
                log_feedback(ss.sid, t["question"], t.get("route", {}).get("decision", k), "positive")
                t["fb_given"] = True
                st.rerun()
            elif fc2.button("👎", key=f"fb_down_{i}", help="Not helpful"):
                log_feedback(ss.sid, t["question"], t.get("route", {}).get("decision", k), "negative")
                t["fb_given"] = True
                st.rerun()

# ---------- processing — at the BOTTOM of the conversation, so feedback is always visible ----------
# New question: show it immediately, then route it inside a visible status bubble at the
# END of the chat (correction 2026-12-24: the status used to render at the top of the page,
# invisible once the user scrolled past the first turns). After the turn commits, a rerun
# draws it through the normal render loop above.
if q:
    with st.chat_message("user"):
        st.markdown(q)
    with st.chat_message("assistant"):
        with st.status("Working on your question — routing it and asking the right specialist (this can take up to a minute)...", expanded=False):
            process_question(q)
    st.rerun()

# Clarify choice made via BUTTON — processed OUTSIDE the render loop so heavy backend
# work never runs inside a button handler (correction 2026-12-23: clicking an option could
# produce no response, and double-clicks killed the run). Buttons only set a flag + rerun.
if ss.pending_clarify and ss.clarify_choice_pending:
    _choice = ss.clarify_choice_pending
    ss.clarify_choice_pending = None
    with st.chat_message("assistant"):
        with st.status("Composing your answer — policy, data, and a combined recommendation (this can take up to a minute)...", expanded=False):
            resolve_clarify(_choice)
    st.rerun()
elif ss.clarify_choice_pending:
    ss.clarify_choice_pending = None  # stale choice with no pending clarify — drop
