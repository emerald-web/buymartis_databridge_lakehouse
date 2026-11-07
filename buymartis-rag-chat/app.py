"""BuyMartis Knowledge Assistant — business-user chat over the buymartis-rag serving endpoint.

Client pattern (validated): w.serving_endpoints.query("buymartis-rag", inputs={"question": ...})
  -> resp.predictions[0] = {question, answer, citations, cited, top_score,
                            gate, latency_ms, rag_version}
The app runtime authenticates as the app's own service principal (ambient
OAuth creds) — it only needs CAN_QUERY on the buymartis-rag endpoint.
"""
import re

import streamlit as st
from databricks.sdk import WorkspaceClient

ENDPOINT = "buymartis-rag"
REFUSAL_NOTE = (
    "This doesn't appear to be covered by the BuyMartis documents. Try rephrasing, "
    "or ask about returns, refunds, warranty, loyalty tiers, payments or store hours."
)
STARTERS = [
    "How long does a card refund take?",
    "What is the return window for electronics?",
    "How does the loyalty program work?",
    "What are the store opening hours?",
]

st.set_page_config(page_title="BuyMartis Knowledge Assistant", page_icon="🛒", layout="centered")


@st.cache_resource
def get_client():
    return WorkspaceClient()


def ask(question: str) -> dict:
    """Call the serving endpoint — the same call any consuming application makes."""
    resp = get_client().serving_endpoints.query(ENDPOINT, inputs={"question": question})
    p = resp.predictions
    return p[0] if isinstance(p, list) and len(p) == 1 and isinstance(p[0], dict) else p


def render_answer(answer: str):
    """Markdown with [n] citation markers emphasized."""
    st.markdown(re.sub(r"\[(\d+)\]", r" **[\1]**", answer))


def render_turn(q: str, r: dict | None, err: str | None = None):
    with st.chat_message("user"):
        st.markdown(q)
    with st.chat_message("assistant"):
        if err:
            st.error(f"Could not reach the knowledge service: {err}")
            return
        if r.get("gate") == "refused":
            st.info(REFUSAL_NOTE)
        else:
            render_answer(r.get("answer", ""))
            cites = r.get("citations") or []
            if cites:
                with st.expander("Sources"):
                    for c in cites:
                        st.markdown(f"• {c}")
        st.caption(
            f"confidence {r.get('top_score', 0):.2f}"
            f" · model v{r.get('rag_version', '?')}"
            f" · {r.get('latency_ms', 0) / 1000:.1f}s"
        )


st.title("🛒 BuyMartis Knowledge Assistant")
st.caption("Ask anything about BuyMartis policies — answers cite the source documents.")

if "history" not in st.session_state:
    st.session_state.history = []

# starter prompts
cols = st.columns(2)
for i, q in enumerate(STARTERS):
    if cols[i % 2].button(q, key=f"starter_{i}", use_container_width=True):
        st.session_state.pending_question = q

# render conversation so far
for turn in st.session_state.history:
    render_turn(turn["q"], turn.get("r"), turn.get("err"))

# collect new question (typed or starter)
user_q = st.chat_input("Type your question...")
if user_q:
    st.session_state.pending_question = user_q

if "pending_question" in st.session_state:
    q = st.session_state.pop("pending_question")
    with st.chat_message("user"):
        st.markdown(q)
    with st.chat_message("assistant"):
        with st.spinner("Searching BuyMartis documents..."):
            try:
                r = ask(q)
                err = None
            except Exception as e:  # surface endpoint errors to the business user
                r, err = None, str(e)[:300]
    turn = {"q": q, "r": r, "err": err}
    st.session_state.history.append(turn)
    if err:
        st.error(f"Could not reach the knowledge service: {err}")
    else:
        # re-render this turn inline (history loop catches it on next rerun)
        render_turn(q, r)
