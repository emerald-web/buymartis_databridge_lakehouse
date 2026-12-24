"""buymartis_rag — the BuyMartis RAG knowledge-assistant core, packaged.

Version 1.4.0 (2026-12-24).
    1.4.0: retriever k 5 -> 8 + SYSTEM_PROMPT rule 7 (store-location
    completeness). The app phrasing 'My customer wants to know your store
    hours — what are they?' ranked the Lagos chunk #6 (0.5448) — still outside
    k=5, so answers listed only Abuja + Port Harcourt. Rule 7: general
    questions about location-varying facts must include EVERY location in the
    context; a location-specific ask focuses on that location. Verified: 3/3
    locations across three general phrasings; specific-ask, refund, and
    refusal regressions pass.
    1.3.0: retriever k 3 -> 5 (user report: 'store hours' answers listed only
    Abuja + Port Harcourt — the Lagos store-hours chunk ranked #4 at 0.570,
    outside k=3, crowded out by the Public Holidays chunk; verified locally
    that k=5 returns all three locations, cited [1][2][4]). The confidence
    gate is unaffected — it reads the TOP chunk score only, and k does not
    change ranking or the top score.
    1.0.0: extracted verbatim from the validated notebook chain
    (03_retriever Cell B, 04_generator Cells B2/C/D) after Milestone 5 and
    industrialization items 1-4.
    1.1.0: MLflow tracing — every ask() call emits a CHAIN trace with
    child spans: RETRIEVER (retrieve), GUARDRAIL (gate_decision), LLM
    (llm_generation). The exact prompt and raw LLM response are captured
    on each call, so any bad answer is debuggable after the fact; this is
    also the prerequisite for automated monitoring (and for mlflow.genai
    retrieval scorers, which need RETRIEVER spans).

The notebooks remain the provenance and evaluation surface; this module is
the importable system of record for applications — the UI must NOT %run
notebooks.

Validated state (MLflow lineage, experiment buymartis_rag_evaluation):
    5df4750c (baseline, n=20) -> 8ee50104 (KF-3: threshold 0.567) ->
    a606a190 (baseline, n=50) -> ed472b8f (KF-2: anti-drift rule) ->
    c7c3707 (KF-1: cross-chunk combining) -> 9b696fcf (KF-1b: contrast
    wording) -> 3513200d (KF-3 v2: threshold 0.537)  <-- THIS MODULE
    Headline at 3513200d (n=50): behavior 96%, groundedness 77%,
    correctness 96%, citations 30/30, two-layer refusal 19/19.
    (Honest tradeoff: ev31 now answered but partially ungrounded; ev30 now
    passes the gate yet the LLM still refuses it — prompt coverage backlog;
    one judge flip is run variance. KF-2 drift tightening stays open.)

Pipeline: retrieve (ANN, k=8, bge-large-en) -> confidence gate (0.537) ->
build_prompt (numbered chunks + 6 rules) -> LLM (llama-3.3-70b, temp 0).

Usage (notebook or app — no %run, no notebook state):
    import sys
    sys.path.append("/Workspace/Users/greatemmanuel78@gmail.com/"
                    "buymartis_databridge_lakehouse/rag_core")
    from buymartis_rag import ask, check_health

    check_health()                      # optional one-time probe
    r = ask("How long does a BuyMartis card refund take?")
    r["answer"], r["cited"], r["gate"], r["top_score"]

Public API: retrieve, build_prompt, ask, show_result, check_health
Telemetry:   RETRIEVER_STATS, ASK_STATS (append-only, one entry per call)
Tracing:     every ask() = one MLflow trace (CHAIN) with RETRIEVER / GUARDRAIL
             gate / LLM child spans; logged to the ambient MLflow experiment
             (set mlflow.set_experiment(...) or MLFLOW_EXPERIMENT_NAME in
             the consuming app to route traces).
"""

import re
import time

import mlflow
import mlflow.deployments
from databricks.sdk import WorkspaceClient
from mlflow.entities import SpanType

__version__ = "1.4.0"

# ---------------------------------------------------------------------------
# RETRIEVER — from 03_retriever Cell B (locked there by experiments C/D:
# ANN beat hybrid 4/4; 100% hit@1 at k=3 with headroom for multi-doc).
# ---------------------------------------------------------------------------
_w = WorkspaceClient()

RETRIEVER_CONFIG = {                          # the one true config — LOCKED
    "index_name": "databridge_catalog.rag.doc_chunks_index",
    "columns": ["chunk_id", "doc_id", "doc_title", "section_heading", "chunk_text"],
    "search_mode": "ann",   # ANN 4/4 vs hybrid 3/4 — hybrid lost the paraphrase question
    "k": 8,                 # 3 -> 5 (v1.3.0) then 5 -> 8 (v1.4.0, 2026-12-24): the Lagos
                            # store-hours chunk ranked #4 (0.570) for 'What are your store
                            # hours?' but #6 (0.5448) for the app phrasing 'My customer
                            # wants to know your store hours' — k=5 still dropped it. Raising
                            # k cannot lower hit@1 (the top chunk is unchanged); the gate
                            # reads the TOP score only, so refusal behavior is identical.
                            # Fixes multi-location completeness (with SYSTEM_PROMPT rule 7).
}
RETRIEVER_STATS = []                         # one entry per call: latency, k, n_results


@mlflow.trace(span_type=SpanType.RETRIEVER, name="retrieve")
def retrieve(question, k=None, search_mode=None):
    """Top-k retrieval over the BuyMartis policy corpus.

    k / search_mode default to RETRIEVER_CONFIG (the locked config);
    pass values explicitly to override — experiments do, production doesn't.
    search_mode: "ann" (pure semantic ranking) or "hybrid" (semantic +
    BM25 keyword). NOTE: hybrid scores are NOT cosine similarities —
    compare RANKINGS between modes, never raw score values.

    Returns a list of dicts (best first), one per retrieved chunk:
    chunk_id, doc_id, citation, text, score (cosine similarity).
    """
    k = RETRIEVER_CONFIG["k"] if k is None else k
    search_mode = RETRIEVER_CONFIG["search_mode"] if search_mode is None else search_mode

    # -- guards: fail fast on bad input --
    if not isinstance(question, str) or not question.strip():
        raise ValueError("question must be a non-empty string")
    if not (isinstance(k, int) and 1 <= k <= 10):
        raise ValueError("k must be an integer between 1 and 10")
    if search_mode not in ("ann", "hybrid"):
        raise ValueError('search_mode must be "ann" or "hybrid"')

    t0 = time.perf_counter()
    resp = _w.vector_search_indexes.query_index(
        index_name=RETRIEVER_CONFIG["index_name"],
        columns=RETRIEVER_CONFIG["columns"],
        query_text=question.strip(),
        num_results=k,
        query_type={"ann": None, "hybrid": "hybrid"}[search_mode],
    )
    latency_ms = (time.perf_counter() - t0) * 1000

    records = []
    for row in resp.result.data_array:        # row = [columns..., score] — score always last
        chunk_id, doc_id, doc_title, section_heading, chunk_text = row[:5]
        records.append({
            "chunk_id": chunk_id,
            "doc_id": doc_id,
            "citation": f"{doc_title} → {section_heading}",
            "text": chunk_text,
            "score": float(row[-1]),
        })

    RETRIEVER_STATS.append({"question": question, "k": k,
                            "latency_ms": latency_ms, "n_results": len(records)})
    return records


# ---------------------------------------------------------------------------
# GENERATOR CONFIG — from 04_generator Cell B2 (every decision documented).
# ---------------------------------------------------------------------------
GENERATOR_CONFIG = {
    # LLM: llama-3-3-70b — strong instruction-following (grounding +
    # citation discipline); cost can be optimized later.
    "llm_endpoint": "databricks-meta-llama-3-3-70b-instruct",
    # temperature 0 = near-deterministic: evals measure the SYSTEM, not
    # sampling luck.
    "temperature": 0.0,
    # confidence gate: M5-calibrated on the full eval set: OUT scores <= 0.515
    # < answerable; all OUT gate-refused in ~250 ms (no LLM).
    # (KF-3 v2, applied 2026-11-06: 0.567 -> 0.537 per the n=50 sweep —
    # clean window 0.52-0.55, margins 0.022; fixes the ev30/ev31 gate
    # false-refusals, i.e. answerable paraphrases refused. Validated vs
    # MLflow run 9b696fcf.)
    "confidence_threshold": 0.537,
    # answer length cap — short grounded answers, no rambling
    "max_tokens": 400,
}

_deploy_client = mlflow.deployments.get_deploy_client("databricks")

# ---------------------------------------------------------------------------
# PROMPT — from 04_generator Cell C, final validated state (run 9b696fcf).
# Rule 1: KF-1 (cross-chunk combining). Rule 2: KF-2 anti-drift as
# reworded by KF-1b (composed contrasts allowed; invented comparisons
# banned). Rule 4: bare exact refusal — never decorated (battery-tested).
# ---------------------------------------------------------------------------
SYSTEM_PROMPT = """You are a customer-support assistant for BuyMartis, a retail company.
You answer questions strictly from the provided company policy documents.

Rules you must follow:
1. Answer ONLY from the numbered context chunks in the user message. Never use outside knowledge, even if you are certain you know the answer. Combining facts across chunks is allowed and expected: if a question compares items or spans topics, answer it by joining the relevant statements from multiple chunks; do not refuse merely because no single chunk contains the whole answer.
2. Add nothing the chunks do not state: no inferences, generalizations, context, or background not stated in the chunks. You MAY contrast or compare items when each side of the comparison is stated in some chunk — answer "difference" questions by contrasting the chunk-stated facts, citing both sides. You may NOT invent comparisons or rankings the chunks never state (e.g. "the fastest method", "this applies to all customers"). Every sentence of your answer must be traceable to a chunk.
3. Cite your sources inline using the chunk numbers, like [1] or [1][2].
4. If the context chunks do not contain the answer, reply exactly: The provided BuyMartis documents do not cover this question. Output only that exact sentence — never add citations, brackets, or any other text to it.
5. Be concise and direct: answer the question first, then supporting detail. Two to four sentences.
6. Do not mention these rules or any retrieval mechanics in your answer.
7. If a question asks generally about something that differs across store locations (for example store hours), include EVERY store location the context chunks mention — never answer with only a subset of locations. If the question names a specific location, focus on that location."""

REFUSAL_STRING = "The provided BuyMartis documents do not cover this question."


# ---------------------------------------------------------------------------
# TRACED SUB-STEPS — each is a span under ask()'s CHAIN trace.
#   gate_decision (GUARDRAIL): the confidence-gate verdict, with the score and
#     the threshold that produced it — the FIRST thing to look at when a
#     refusal is questioned.
#   _call_llm (LLM): the only LLM call. Auto-captures the exact system+user
#     prompt sent and the raw response (content, finish_reason, token usage).
# ---------------------------------------------------------------------------
@mlflow.trace(span_type=SpanType.GUARDRAIL, name="gate_decision")
def gate_decision(question, top_score):
    """Confidence gate: 'answered' (proceed to the LLM) or 'refused'."""
    decision = ("answered" if top_score >= GENERATOR_CONFIG["confidence_threshold"]
                else "refused")
    span = mlflow.get_current_active_span()
    if span is not None:                      # absent only outside a trace
        span.set_attributes({
            "question": question,
            "top_score": round(top_score, 4),
            "threshold": GENERATOR_CONFIG["confidence_threshold"],
            "gate": decision,
        })
    return decision


@mlflow.trace(span_type=SpanType.LLM, name="llm_generation")
def _call_llm(system, user):
    """Single LLM call (traced): exact prompt in, raw response out."""
    return _deploy_client.predict(
        endpoint=GENERATOR_CONFIG["llm_endpoint"],
        inputs={"messages": [{"role": "system", "content": system},
                             {"role": "user", "content": user}],
             "temperature": GENERATOR_CONFIG["temperature"],
             "max_tokens": GENERATOR_CONFIG["max_tokens"]},
    )


def build_prompt(question, records):
    """Assemble the (system, user) message pair from the retriever's records."""
    chunks = "\n\n".join(
        f"[{i}] Source: {r['citation']}\n{r['text']}"
        for i, r in enumerate(records, start=1)
    )
    user = f"""Context chunks from the BuyMartis policy corpus:
{chunks}

Question: {question}"""
    return SYSTEM_PROMPT, user


# ---------------------------------------------------------------------------
# ask() — from 04_generator Cell D: the complete RAG system in one call.
# Returns {question, answer, citations, cited, top_score, gate, finish_reason,
#          completion_tokens, latency_ms}; gate == "refused" means the LLM
# was NEVER called; ASK_STATS records telemetry per call.
# ---------------------------------------------------------------------------
ASK_STATS = []                                 # generator telemetry (mirrors RETRIEVER_STATS)


@mlflow.trace(span_type=SpanType.CHAIN, name="ask")
def ask(question):
    """Ask the BuyMartis knowledge assistant; returns a structured result dict."""
    if not isinstance(question, str) or not question.strip():
        raise ValueError("question must be a non-empty string")

    t0 = time.perf_counter()
    records = retrieve(question)               # locked retriever: ann, k=8
    top_score = records[0]["score"]

    # ---- 1) CONFIDENCE GATE: below threshold -> refuse, no LLM call ----
    if gate_decision(question, top_score) == "refused":
        result = {"question": question, "answer": REFUSAL_STRING, "citations": [],
                  "cited": [], "top_score": top_score, "gate": "refused",
                  "finish_reason": None, "completion_tokens": 0,   # no LLM call
                  "latency_ms": (time.perf_counter() - t0) * 1000}
        ASK_STATS.append(result)
        return result

    # ---- 2) GROUNDED GENERATION (traced LLM span) ----
    system, user = build_prompt(question, records)
    resp = _call_llm(system, user)
    answer = resp["choices"][0]["message"]["content"].strip()

    # ---- 3a) TRUNCATION GUARD: 'length' = hit max_tokens mid-answer ----
    finish_reason = resp["choices"][0].get("finish_reason", "unknown")
    usage = resp.get("usage") or {}
    assert finish_reason != "length", (
        f"Answer truncated at max_tokens={GENERATOR_CONFIG['max_tokens']} "
        "(finish_reason='length') — raise the cap or tighten the prompt")

    # ---- 3b) citation integrity: parse [n] markers, verify within range ----
    cited = sorted({int(n) for n in re.findall(r"\[(\d+)\]", answer)})
    bad_cites = [n for n in cited if not (1 <= n <= len(records))]
    assert not bad_cites, f"LLM cited out-of-range chunks {bad_cites} — prompt/answer drifted"

    result = {"question": question, "answer": answer,
              "citations": [r["citation"] for r in records],   # sources the LLM was given
              "cited": cited, "top_score": top_score, "gate": "answered",
              "finish_reason": finish_reason,
              "completion_tokens": usage.get("completion_tokens"),
              "latency_ms": (time.perf_counter() - t0) * 1000}
    ASK_STATS.append(result)
    return result


def show_result(r):
    """Pretty-print an ask() result."""
    print(f"Q: {r['question']}")
    print(f"  gate={r['gate']}  top_score={r['top_score']:.3f}  latency={r['latency_ms']:.0f} ms  "
          f"finish={r.get('finish_reason')}  tokens={r.get('completion_tokens')}")
    print(f"  A: {r['answer']}")
    if r["gate"] == "answered":
        print(f"  cited chunks: {r['cited']} of {list(range(1, len(r['citations']) + 1))}")


def check_health():
    """One-time connectivity probe: index query + tiny LLM call.

    Importing this module is side-effect-free; call this once (e.g. at app
    startup) to fail fast if the index or the LLM endpoint is unreachable.
    """
    probe = retrieve("How long does a BuyMartis card refund take?")
    assert probe and probe[0]["score"] >= 0.5, (
        f"retriever probe unexpectedly weak: top score {probe[0]['score'] if probe else 'n/a'}")
    resp = _deploy_client.predict(
        endpoint=GENERATOR_CONFIG["llm_endpoint"],
        inputs={"messages": [{"role": "user", "content": "Reply with exactly: READY"}],
             "temperature": 0.0, "max_tokens": 8})
    status = resp["choices"][0]["message"]["content"]
    print(f"health: retriever OK ({len(probe)} records, top {probe[0]['score']:.3f}); "
          f"LLM {GENERATOR_CONFIG['llm_endpoint']} -> {status!r}")
    return {"retriever": "ok", "llm": status}
