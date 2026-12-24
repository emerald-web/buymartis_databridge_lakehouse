"""buymartis_classify — the BuyMartis customer-feedback chain, packaged.

Version 0.1.0 (2026-12-08).
    0.1.0: extracted verbatim from the validated notebook chain —
    02_classify (Cells 2-3, 5-7), 03_validation_dq (Cells 2-5, 7-8),
    05_gold_layer (Cells 2-4, 6) — after Milestone 05 completed and the M06
    nightly-run compatibility audit (06_etl_integration Cell 2) passed.

The notebooks remain the provenance, teaching, and evaluation surface; this
module is the importable system of record for the nightly job
(BuyMartis_ETL_Pipeline, sibling task Feedback_Ingest) — the job must NOT
%run notebooks. Census asserts tied to the 300-message corpus (266/31/3
final states, 96/72/72 clean bands, 245/37/7/6/5 rescue tags, complaints per
branch, the locked sales-freeze constants) deliberately stay in the
notebooks; the module keeps only structural guards, so it can run on a
corpus that grows. Ground truth is NEVER a module input.

Cost discipline (the prime directive):
    classification is fingerprint-keyed incremental (classify-ONCE-store).
    The anti-join runs on message_sha256 BEFORE any AI call, so a night with
    no new feedback messages calls NO ai_classify function and pays 0 tokens
    — classify_incremental() returns 0. Each stage (sentiment, topic) is
    materialized exactly ONCE via .collect() and stored as JSON text;
    nothing ever re-invokes the model. ai_classify is pinned v2.1 and
    asserted per row. Empty messages never reach the model (the M02
    non-empty rule + the M06 audit's TRIM guard, so a whitespace-only
    message never costs a call).

No deletions, ever:
    silver MERGEs INSERT-ONLY on message_hash (once a row is classified it
    is frozen — the M02 contract); rating and validation MERGE idempotently
    on message_id — the GT-coupled columns (edge_case,
    expected_gate_outcome, expectation_met) are NEVER updated, so the
    historic 300 rows keep their pre-registered provenance while any NEW
    row is written honestly NULL (no answer key exists for messages born
    after M03); gold.fact_customer_feedback is the M05 deterministic full
    rebuild (CREATE OR REPLACE from its own CONTRACT-generated DDL, so a
    column cannot exist without a comment). The front-door view
    vw_sales_analytics is NOT rebuilt here — its 74-column 3-arm definition
    lives in the nightly chain (3_fact_gold), the Phase-2 landmine lesson.

Usage (notebook or job task — no %run, no notebook state):
    import sys
    sys.path.append("/Workspace/Users/greatemmanuel78@gmail.com/"
                    "buymartis_databridge_lakehouse/classify_core")
    from buymartis_classify import status, run_all

    s = status()              # read-only probe: backlogs, gates, gold census
    r = run_all()             # classify -> rescue+validate -> gold, one call
    r["ai_calls_paid"]        # == 2 * n_new_classified (0 on a
                              #  no-new-message night)

Public API: status, classify_incremental, rescue_and_validate,
            build_gold_feedback, run_all
Config:     CLASSIFY_CORE_CONFIG (the one true config) + the two taxonomy
            charters and instructions (the M02 classify contract, verbatim)
"""

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

__version__ = "0.1.0"

# ---------------------------------------------------------------------------
# THE ONE TRUE CONFIG — every table name, pinned AI version, and gate
# parameter lives HERE and nowhere else. Extracted verbatim from the notebook
# rulebooks (M02 Cell 2, M03 Cell 2, M05 Cell 2). Job wiring (M06 Cell 5)
# points at this module; it never re-declares any of these.
# ---------------------------------------------------------------------------
CLASSIFY_CORE_CONFIG = {
    # --- source & governed tables ---
    "bronze_table":     "databridge_catalog.bronze.brz_customer_feedback",            # M01 corpus: all-STRING, message_sha256 keyed
    "silver_table":     "databridge_catalog.silver.slv_customer_feedback",           # M02: labels + raw VARIANTs, classify-once-store
    "rating_table":     "databridge_catalog.silver.slv_customer_feedback_rating",    # M03: rescued ratings
    "validation_table": "databridge_catalog.silver.slv_customer_feedback_validation",# M03: gate verdicts
    "gold_table":       "databridge_catalog.gold.fact_customer_feedback",           # M05: classified-only feedback fact
    "sales_view":       "databridge_catalog.gold.vw_sales_analytics",                # the 74-column 3-arm front door (read-only here)

    # --- pinned AI function version ---
    "classify_version": "2.1",   # ai_classify (M02, pinned via MAP)

    # --- the ONE parameter M03 introduces (README: the floor powers needs_review) ---
    "confidence_floor": 0.60,     # sits well below the M02 averages (sentiment 0.82 / topic 0.80)
}

# ---------------------------------------------------------------------------
# THE CLASSIFY CONTRACT — verbatim from M02 Cell 2 (user-reviewed before any
# classification ran). House discipline: the classifier works on
# feedback_message ONLY — ground truth, rating and edge_case are never model
# inputs. ai_classify is never used inside a view; it runs once per message
# per axis and the VARIANT is stored verbatim.
# ---------------------------------------------------------------------------
# --- Axis 1: sentiment (4 labels, UPPER-CASE so M04 compares string-equal to ground truth) ---
SENTIMENT_LABELS = """{
  "NEGATIVE": "The customer is unhappy, disappointed, or complaining overall. Anger, frustration, regret and demands for a fix all count as negative.",
  "NEUTRAL": "The customer is neither happy nor unhappy. Factual reports, questions, status updates and indifferent remarks count as neutral.",
  "POSITIVE": "The customer is happy, satisfied, grateful, or praising overall.",
  "MIXED": "Genuine balance of praise and complaint where neither side dominates. Use only when the message truly sits on the fence."
}"""

SENTIMENT_INSTRUCTIONS = (
    "Inputs are short retail customer feedback messages from Nigerian stores; some are written in "
    "Nigerian Pidgin English. Judge the overall tone. When a message contains both praise and "
    "complaint, choose the side that dominates the overall point of the customer; reserve MIXED "
    "for truly balanced messages. Product names and branch cities are context, not sentiment."
)

# --- Axis 2: topic (6 labels, exactly the corpus ground-truth topic names) ---
TOPIC_LABELS = """{
  "shipping_delivery": "Getting the order: delays, missing or wrong deliveries, dispatch, pickup at the branch, courier problems.",
  "billing_refund": "Money matters: charges, overcharging, refunds, receipts, price errors at the till, payment issues.",
  "service_experience": "Treatment by staff and store: long queues, rude or unhelpful staff, being ignored, slow service desks.",
  "product_issue": "The item itself: faulty, damaged, poor quality, stopped working, not as described.",
  "loyalty_account": "Loyalty points, customer account records, profile or phone number updates.",
  "general_inquiry": "Questions or suggestions without a complaint: stock availability, gift cards, general questions, off-topic remarks."
}"""

TOPIC_INSTRUCTIONS = (
    "Inputs are short retail customer feedback messages from Nigerian stores; some are written in "
    "Nigerian Pidgin English. Pick the single subject the customer cares most about. If the message "
    "only asks a question with no complaint, choose general_inquiry."
)


# ai_classify v2.1 call builder — pinned version + confidence + rationale, per
# the README build decisions. Labels are flattened to a single-line JSON
# literal and the MAP starts on its own line: the Spark SQL parser
# deterministically rejects long single lines containing multi-line string
# literals (PARSE_SYNTAX_ERROR at the trailing AS, repro'd 2026-11-27).
def classify_expr(labels, instructions, version):
    flat = json.dumps(json.loads(labels), separators=(", ", ": "))
    return (
        "ai_classify(\n"
        "    feedback_message,\n"
        f"    '{flat}',\n"
        "    MAP('version','" + version + "',\n"
        "        'enableConfidenceScores','true',\n"
        "        'enableRationales','true',\n"
        f"        'instructions','{instructions}')\n"
        ")"
    )

# Taxonomy charter asserts (ai_classify contract: 2-500 labels, names 1-100
# chars, descriptions <=1000) — structural, so they run at import (M02 Cell 2).
for _label_set, _axis in ((SENTIMENT_LABELS, "sentiment"), (TOPIC_LABELS, "topic")):
    _parsed = json.loads(_label_set)
    assert 2 <= len(_parsed) <= 500, f"{_axis}: label count outside ai_classify limits"
    for _name, _desc in _parsed.items():
        assert 1 <= len(_name) <= 100, f"{_axis}: label name too long: {_name}"
        assert len(_desc) <= 1000, f"{_axis}: description too long: {_name}"
        assert "'" not in (_name + _desc), f"{_axis}: apostrophe breaks the SQL literal: {_name}"

# Gate-1 taxonomies — must mirror 02_classify exactly (M03 Cell 2, single source of truth)
SENTIMENT_TAXONOMY = frozenset(json.loads(SENTIMENT_LABELS))
TOPIC_TAXONOMY = frozenset(json.loads(TOPIC_LABELS))


def _spark():
    """The ambient Spark session (notebook task or job task); never builds a second one."""
    spark = SparkSession.getActiveSession()
    if spark is None:
        spark = SparkSession.builder.getOrCreate()
    return spark


# ---------------------------------------------------------------------------
# STAGE 1 — CLASSIFY (from 02_classify Cells 5-7). Bronze -> silver,
# fingerprint-keyed incremental, classify-ONCE-store: each axis runs ONCE per
# new message, the raw ai_classify VARIANT is stored VERBATIM beside the
# derived columns, and the MERGE is INSERT-ONLY on message_hash — once a row
# is classified it is frozen. A rerun classifies nothing (0 AI calls).
# ---------------------------------------------------------------------------
def classify_incremental():
    """Classify NEW non-empty bronze messages into silver via ai_classify v2.1.

    Returns the number of messages classified (AI calls paid == 2 per message,
    one per axis). A no-new-message night returns 0 and calls NO AI function.
    """
    cfg = CLASSIFY_CORE_CONFIG
    spark = _spark()
    bronze_table = cfg["bronze_table"]
    silver_table = cfg["silver_table"]
    version = cfg["classify_version"]

    # 1) the silver contract (M02 Cell 7, verbatim DDL) — needed before any MERGE
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {silver_table} (
        message_id           STRING    COMMENT 'Corpus message id FBK0001..FBK0300 — join key to bronze',
        message_hash         STRING    COMMENT 'sha256 of feedback_message — classify-once fingerprint = bronze.message_sha256',
        sentiment_variant    VARIANT   COMMENT 'ai_classify v2.1 raw sentiment response, verbatim',
        sentiment_label      STRING    COMMENT 'NEGATIVE | NEUTRAL | POSITIVE | MIXED — parsed from the stored variant, never re-invoked',
        sentiment_confidence DOUBLE    COMMENT '0-1 confidence for the sentiment label — powers the M03 confidence floor',
        sentiment_rationale  STRING    COMMENT 'Model rationale for the sentiment label — powers M04 error citations',
        topic_variant        VARIANT   COMMENT 'ai_classify v2.1 raw topic response, verbatim',
        topic_label          STRING    COMMENT 'billing_refund | shipping_delivery | service_experience | product_issue | loyalty_account | general_inquiry',
        topic_confidence     DOUBLE    COMMENT '0-1 confidence for the topic label',
        topic_rationale      STRING    COMMENT 'Model rationale for the topic label',
        classifier_version   STRING    COMMENT 'ai_classify function version (pinned 2.1)',
        ai_error             STRING    COMMENT 'ai_classify error_message if any axis failed; NULL on success — row kept, never dropped',
        classified_at        TIMESTAMP COMMENT 'When this message was classified'
      )
    """)

    n_before = spark.table(silver_table).count()
    n_err_before = spark.table(silver_table).filter(F.col("ai_error").isNotNull()).count()

    # 2) fingerprint anti-join — messages already in silver are excluded
    #    BEFORE any AI spend (M02 Cell 6, verbatim; the M06 audit's TRIM
    #    guard adopted so a whitespace-only message never costs a call)
    new_messages = spark.sql(f"""
      SELECT b.message_id, b.message_sha256 AS message_hash, b.feedback_message
      FROM {bronze_table} b
      WHERE b.feedback_message IS NOT NULL
        AND TRIM(b.feedback_message) != ''
        AND NOT EXISTS (SELECT 1 FROM {silver_table} s WHERE s.message_hash = b.message_sha256)
    """)
    n_new = new_messages.count()          # cheap: no AI column touched yet
    if not n_new:
        return 0

    new_messages.createOrReplaceTempView("m06_new_messages")

    # 3) Stage 1 — sentiment axis (single statement, single execution; the
    #    CTE is referenced exactly once — M02 Cell 6, verbatim)
    sentiment_rows = spark.sql(f"""
      WITH one_call AS (
        SELECT message_id, message_hash,
               {classify_expr(SENTIMENT_LABELS, SENTIMENT_INSTRUCTIONS, version)} AS result
        FROM m06_new_messages
      )
      SELECT
        message_id, message_hash,
        result::STRING                              AS raw_json,
        result:response[0].value::STRING            AS label,
        result:response[0].confidence_score::DOUBLE AS confidence,
        result:response[0].rationale::STRING        AS rationale,
        result:metadata:version::STRING             AS version,
        result:error_message::STRING                AS error_message
      FROM one_call
    """).collect()

    # 4) Stage 2 — topic axis (view re-registered first so stage 2 reads a
    #    FRESH plan — M02 Cell 6, verbatim)
    m06_new_messages_reloaded = spark.sql(
        "SELECT message_id, message_hash, feedback_message FROM m06_new_messages")
    m06_new_messages_reloaded.createOrReplaceTempView("m06_new_messages")
    topic_rows = spark.sql(f"""
      WITH one_call AS (
        SELECT message_id, message_hash,
               {classify_expr(TOPIC_LABELS, TOPIC_INSTRUCTIONS, version)} AS result
        FROM m06_new_messages
      )
      SELECT
        message_id, message_hash,
        result::STRING                              AS raw_json,
        result:response[0].value::STRING            AS label,
        result:response[0].confidence_score::DOUBLE AS confidence,
        result:response[0].rationale::STRING        AS rationale,
        result:metadata:version::STRING             AS version,
        result:error_message::STRING                AS error_message
      FROM one_call
    """).collect()

    assert len(sentiment_rows) == n_new, f"sentiment stage: {len(sentiment_rows)} != {n_new}"
    assert len(topic_rows) == n_new, f"topic stage: {len(topic_rows)} != {n_new}"

    # 5) pair the two stages per message (M02 Cell 6, verbatim) — version pin
    #    asserted per row; rows with an error are KEPT (ai_error), never dropped
    sent_by_hash = {r["message_hash"]: r for r in sentiment_rows}
    topic_by_hash = {r["message_hash"]: r for r in topic_rows}
    assert set(sent_by_hash) == set(topic_by_hash), "stage hash sets diverged"

    classified = []
    for h, sen in sent_by_hash.items():
        top = topic_by_hash[h]
        assert sen["message_id"] == top["message_id"]
        assert sen["version"] == version and top["version"] == version, "ai_classify version pin drifted"
        classified.append({
            "message_id": sen["message_id"],
            "message_hash": h,
            "sentiment_raw": sen["raw_json"],
            "sentiment_label": sen["label"],
            "sentiment_confidence": sen["confidence"],
            "sentiment_rationale": sen["rationale"],
            "topic_raw": top["raw_json"],
            "topic_label": top["label"],
            "topic_confidence": top["confidence"],
            "topic_rationale": top["rationale"],
            "classifier_version": sen["version"],
            "ai_error": sen["error_message"] or top["error_message"],
        })
    n_new_errored = sum(1 for c in classified if c["ai_error"] is not None)

    # 6) register the classified batch — EXPLICIT schema: ai_error is NULL on
    #    every row when no stage errored, and an all-NULL column cannot be
    #    type-inferred from a list of dicts (CANNOT_DETERMINE_TYPE — M02 gotcha)
    classified_schema = StructType([
        StructField("message_id", StringType()),
        StructField("message_hash", StringType()),
        StructField("sentiment_raw", StringType()),
        StructField("sentiment_label", StringType()),
        StructField("sentiment_confidence", DoubleType()),
        StructField("sentiment_rationale", StringType()),
        StructField("topic_raw", StringType()),
        StructField("topic_label", StringType()),
        StructField("topic_confidence", DoubleType()),
        StructField("topic_rationale", StringType()),
        StructField("classifier_version", StringType()),
        StructField("ai_error", StringType()),
    ])
    spark.createDataFrame(classified, classified_schema).createOrReplaceTempView("m06_classified")

    # 7) the classify-ONCE-store write (M02 Cell 7, verbatim MERGE): both raw
    #    VARIANTs round-trip via parse_json; INSERT-ONLY on message_hash —
    #    once classified, a row is frozen
    spark.sql(f"""
      MERGE INTO {silver_table} t
      USING m06_classified s
      ON t.message_hash = s.message_hash
      WHEN NOT MATCHED THEN INSERT (
        message_id, message_hash,
        sentiment_variant, sentiment_label, sentiment_confidence, sentiment_rationale,
        topic_variant, topic_label, topic_confidence, topic_rationale,
        classifier_version, ai_error, classified_at
      ) VALUES (
        s.message_id, s.message_hash,
        parse_json(s.sentiment_raw), s.sentiment_label, s.sentiment_confidence, s.sentiment_rationale,
        parse_json(s.topic_raw), s.topic_label, s.topic_confidence, s.topic_rationale,
        s.classifier_version, s.ai_error, current_timestamp()
      )
    """)

    # 8) guards — cheap reads of the PERSISTED silver table (structural only;
    #    the 297/297/0 census lives in the notebooks)
    slv = spark.table(silver_table)
    n_after = slv.count()
    assert n_after == n_before + n_new, (
        f"expected {n_before + n_new} silver rows, found {n_after}")
    assert slv.select("message_hash").distinct().count() == n_after, (
        "duplicate message_hash in silver — MERGE not idempotent")
    n_err_after = slv.filter(F.col("ai_error").isNotNull()).count()
    assert n_err_after == n_err_before + n_new_errored, "ai_error accounting broken"
    orphans = (slv.select("message_hash")
               .join(spark.table(bronze_table).select(F.col("message_sha256").alias("message_hash")),
                     on="message_hash", how="left_anti").count())
    assert orphans == 0, f"{orphans} silver row(s) not backed by bronze"
    n_rerun = (spark.table(bronze_table)
               .filter("feedback_message IS NOT NULL AND TRIM(feedback_message) != ''")
               .select(F.col("message_sha256").alias("message_hash"))
               .join(slv.select("message_hash"), on="message_hash", how="left_anti").count())
    assert n_rerun == 0, "incremental rule broken — a rerun would re-classify"
    return n_new


# ---------------------------------------------------------------------------
# STAGE 2 — RESCUE + VALIDATE (from 03_validation_dq Cells 3-5, 7-8). The
# locked rating rules at scale (every change tagged, bronze never edited)
# plus the four DQ gates over the STORED labels — zero AI calls. Incremental
# on message_id: the GT-coupled columns are never updated, so the historic
# 300 rows keep their pre-registered provenance and NEW rows are written
# honestly NULL. Ground truth is never read.
# ---------------------------------------------------------------------------
def rescue_and_validate():
    """Rescue ratings + run the four DQ gates over stored labels; MERGE into
        the rating and validation tables. Zero AI calls, zero GT reads.

        Returns a summary dict: batch size, rescue tags, gate outcomes,
        quality flags (full-table census after the merge).
        """
    cfg = CLASSIFY_CORE_CONFIG
    spark = _spark()
    bronze_table = cfg["bronze_table"]
    silver_table = cfg["silver_table"]
    rating_table = cfg["rating_table"]
    validation_table = cfg["validation_table"]
    floor = cfg["confidence_floor"]

    # 1) the M03 contracts (verbatim DDLs — every column commented) — idempotent
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {rating_table} (
        message_id       STRING  COMMENT 'Corpus message id FBK0001..FBK0300 (deterministic, SEED=42)',
        rating_raw        STRING  COMMENT 'Rating exactly as loaded in bronze - unmodified',
        rating_norm_0_10  INT     COMMENT 'Locked rescue: cap>10->10, negative->0, round half-up; NULL when never rated',
        rating_rescue_tag STRING  COMMENT 'What rescue did: capped_above_10 / capped_negative / rounded / unchanged / rating_absent',
        rating_band       STRING  COMMENT 'NEGATIVE 0-4 / NEUTRAL 5-7 / POSITIVE 8-10; NULL when never rated',
        rating_absent     BOOLEAN COMMENT 'TRUE when the message was never rated - coherence gate skips these',
        quality_flag      STRING  COMMENT 'Final state: classified / needs_review / unclassifiable_empty / ai_error'
      )
    """)
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {validation_table} (
        message_id             STRING  COMMENT 'Corpus message id FBK0001..FBK0300 (deterministic, SEED=42)',
        edge_case              STRING  COMMENT 'Edge census type from the answer key (clean / pii / pidgin_heavy / ...); NULL on rows born after M03 — no answer key exists for them',
        gate_label_valid       BOOLEAN COMMENT 'TRUE when both stored labels are inside the locked taxonomies',
        gate_coherence          STRING  COMMENT 'pass / mismatch / skipped (never rated) / not_evaluated (empty, ai_error or invalid label)',
        confidence_below_floor BOOLEAN COMMENT 'TRUE when min(sentiment, topic) confidence < the 0.60 floor',
        gate_outcome            STRING  COMMENT 'unclassifiable_empty / ai_error / invalid_label / rating_absent_gate_skips / coherence_mismatch / coherent',
        quality_flag           STRING  COMMENT 'Final state: classified / needs_review / unclassifiable_empty / ai_error',
        expected_gate_outcome   STRING  COMMENT 'Pre-registered expectation from docs.customer_feedback_ground_truth; NULL on rows born after M03',
        expectation_met        BOOLEAN COMMENT 'TRUE when the actual outcome matches the pre-registered expectation; NULL on rows born after M03'
      )
    """)

    # 2) the incremental batch: bronze messages with no validation row yet.
    #    Empties INCLUDED — the M03 contract rates and gates every message;
    #    empties land in 'unclassifiable_empty' by the gate CASE.
    spark.sql(f"""
      CREATE OR REPLACE TEMP VIEW m06_batch AS
      SELECT b.message_id
      FROM {bronze_table} b
      WHERE NOT EXISTS (SELECT 1 FROM {validation_table} v WHERE v.message_id = b.message_id)
    """)
    n_batch = spark.sql("SELECT COUNT(*) AS n FROM m06_batch").collect()[0]["n"]
    if not n_batch:
        return {"n_batch": 0, "rescue_tags": {}, "gate_outcomes": {}, "quality_flags": {}}

    # 3) rating rescue — the locked rules at scale, every change tagged (M03
    #    Cell 4, verbatim CASE logic incl. the GREATEST/LEAST NULL guard)
    spark.sql(f"""
      CREATE OR REPLACE TEMP VIEW m06_rating AS
      SELECT
        b.message_id,
        b.rating_raw,
        CASE
            WHEN b.rating_raw IS NULL                      THEN 'rating_absent'
            WHEN try_cast(b.rating_raw AS DOUBLE) > 10     THEN 'capped_above_10'
            WHEN try_cast(b.rating_raw AS DOUBLE) < 0      THEN 'capped_negative'
            WHEN ROUND(try_cast(b.rating_raw AS DOUBLE)) !=
                 try_cast(b.rating_raw AS DOUBLE)           THEN 'rounded'
            ELSE 'unchanged'
        END AS rating_rescue_tag,
        -- NULL GUARD REQUIRED: Spark GREATEST/LEAST ignore NULLs, so the bare
        -- formula would turn an unrated message into a fake 0. The locked rule
        -- is NULL-in -> NULL-out (the coherence gate skips) — caught by the
        -- M01 cross-check on 2026-11-30, fixed before any write.
        CASE WHEN b.rating_raw IS NULL THEN NULL
             ELSE CAST(ROUND(LEAST(GREATEST(try_cast(b.rating_raw AS DOUBLE), 0), 10)) AS INT)
        END AS rating_norm_0_10,
        -- NOTE: the band cut-offs are preserved VERBATIM from M03 (<=4 NEG,
        -- <=7 NEU => 0-4/5-7/8-10) even though the M05 gold contract comment
        -- reads 0-3/4-7/8-10 — a pre-registered comment drift, recorded, NOT
        -- changed. The code is authoritative.
        CASE
            WHEN try_cast(b.rating_raw AS DOUBLE) IS NULL THEN NULL
            WHEN CAST(ROUND(LEAST(GREATEST(try_cast(b.rating_raw AS DOUBLE), 0), 10)) AS INT) <= 4 THEN 'NEGATIVE'
            WHEN CAST(ROUND(LEAST(GREATEST(try_cast(b.rating_raw AS DOUBLE), 0), 10)) AS INT) <= 7 THEN 'NEUTRAL'
            ELSE 'POSITIVE'
        END AS rating_band,
        b.rating_norm AS m01_rating_norm
      FROM {bronze_table} b
      JOIN m06_batch t ON t.message_id = b.message_id
    """)

    # 4) cross-check (M03 Cell 4, verbatim): the rescue must equal M01's
    #    stored bronze normalization on every batch row — two implementations
    #    of the same locked rules must agree (NULL-safe both ways)
    n_disagree = spark.sql("""
      SELECT COUNT(*) AS n FROM m06_rating
      WHERE (m01_rating_norm IS NOT NULL AND CAST(m01_rating_norm AS INT) != rating_norm_0_10)
         OR (m01_rating_norm IS NULL) != (rating_norm_0_10 IS NULL)
    """).collect()[0]["n"]
    assert n_disagree == 0, f"rescue disagrees with M01 normalization on {n_disagree} rows"

    # 5) DQ gates (M03 Cell 5) — the GT join is REMOVED (ground truth is
    #    never a module input); label/coherence/floor logic verbatim
    sent_list = ", ".join(f"'{x}'" for x in sorted(SENTIMENT_TAXONOMY))
    topic_list = ", ".join(f"'{x}'" for x in sorted(TOPIC_TAXONOMY))
    spark.sql(f"""
      CREATE OR REPLACE TEMP VIEW m06_gates AS
      WITH joined AS (
        SELECT
          b.message_id, b.feedback_message,
          r.rating_norm_0_10, r.rating_band, r.rating_rescue_tag,
          s.sentiment_label, s.topic_label,
          s.sentiment_confidence, s.topic_confidence, s.ai_error,
          (s.sentiment_label IN ({sent_list}) AND s.topic_label IN ({topic_list})) AS label_valid
        FROM {bronze_table} b
        JOIN m06_batch t ON t.message_id = b.message_id
        LEFT JOIN m06_rating r ON r.message_id = b.message_id
        LEFT JOIN {silver_table} s ON s.message_id = b.message_id
      )
      SELECT
        *,
        CASE
          WHEN feedback_message IS NULL OR TRIM(feedback_message) = '' THEN 'unclassifiable_empty'  -- M06 TRIM adoption: a whitespace-only message is never classified (the M02/M06 TRIM rule) and must not fall through to 'coherent'
          WHEN ai_error IS NOT NULL                THEN 'ai_error'
          WHEN NOT label_valid                      THEN 'invalid_label'
          WHEN rating_norm_0_10 IS NULL             THEN 'rating_absent_gate_skips'
          WHEN sentiment_label != rating_band       THEN 'coherence_mismatch'
          ELSE 'coherent'
        END AS gate_outcome,
        CASE
          WHEN feedback_message IS NULL OR TRIM(feedback_message) = '' THEN 'unclassifiable_empty'  -- M06 TRIM adoption: a whitespace-only message is never classified (the M02/M06 TRIM rule) and must not fall through to 'coherent'
          WHEN ai_error IS NOT NULL                THEN 'ai_error'
          WHEN NOT label_valid                      THEN 'needs_review'
          WHEN sentiment_label != rating_band       THEN 'needs_review'
          WHEN LEAST(sentiment_confidence, topic_confidence) < {floor} THEN 'needs_review'
          ELSE 'classified'
        END AS quality_flag
      FROM joined
    """)

    # 5b) ordering guard — the gates assume every classifiable message has a
    #     stored silver row (M03's design). If rescue is ever called before
    #     classify, fail LOUDLY instead of letting the gate CASE fall through
    #     to 'coherent' on NULL labels.
    n_unclassified = spark.sql(f"""
      SELECT COUNT(*) AS n FROM m06_batch t
      JOIN {bronze_table} b ON b.message_id = t.message_id
      WHERE b.feedback_message IS NOT NULL AND TRIM(b.feedback_message) != ''
        AND NOT EXISTS (SELECT 1 FROM {silver_table} s WHERE s.message_id = b.message_id)
    """).collect()[0]["n"]
    assert n_unclassified == 0, (
        f"{n_unclassified} classifiable batch message(s) have no silver row — "
        "classify first (run_all runs the stages in dependency order)")

    # 6) MERGE 1/2 — rating table (M03 Cell 7 write, converted to an
    #    idempotent MERGE on message_id; the table carries no GT columns)
    spark.sql(f"""
      MERGE INTO {rating_table} t
      USING (
        SELECT r.message_id, r.rating_raw, r.rating_norm_0_10, r.rating_rescue_tag,
               r.rating_band,
               r.rating_rescue_tag = 'rating_absent' AS rating_absent,
               g.quality_flag
        FROM m06_rating r
        LEFT JOIN m06_gates g ON g.message_id = r.message_id
      ) s
      ON t.message_id = s.message_id
      WHEN MATCHED THEN UPDATE SET
        t.rating_raw = s.rating_raw, t.rating_norm_0_10 = s.rating_norm_0_10,
        t.rating_rescue_tag = s.rating_rescue_tag, t.rating_band = s.rating_band,
        t.rating_absent = s.rating_absent, t.quality_flag = s.quality_flag
      WHEN NOT MATCHED THEN INSERT *
    """)

    # 7) MERGE 2/2 — validation table (M03 Cell 8 write, converted to an
    #    idempotent MERGE on message_id). The GT-coupled columns are NEVER
    #    updated: historic rows keep their pre-registered expectations;
    #    new rows are inserted with them honestly NULL.
    spark.sql(f"""
      MERGE INTO {validation_table} t
      USING (
        SELECT
          message_id,
          COALESCE(label_valid, FALSE) AS gate_label_valid,
          CASE
            WHEN gate_outcome = 'rating_absent_gate_skips'                             THEN 'skipped'
            WHEN gate_outcome = 'coherence_mismatch'                                   THEN 'mismatch'
            WHEN gate_outcome IN ('unclassifiable_empty', 'ai_error', 'invalid_label') THEN 'not_evaluated'
            ELSE 'pass'
          END AS gate_coherence,
          COALESCE(LEAST(sentiment_confidence, topic_confidence) < {floor}, FALSE) AS confidence_below_floor,
          gate_outcome,
          quality_flag
        FROM m06_gates
      ) s
      ON t.message_id = s.message_id
      WHEN MATCHED THEN UPDATE SET
        t.gate_label_valid = s.gate_label_valid,
        t.gate_coherence = s.gate_coherence,
        t.confidence_below_floor = s.confidence_below_floor,
        t.gate_outcome = s.gate_outcome,
        t.quality_flag = s.quality_flag
      WHEN NOT MATCHED THEN INSERT (
        message_id, edge_case, gate_label_valid, gate_coherence, confidence_below_floor,
        gate_outcome, quality_flag, expected_gate_outcome, expectation_met
      ) VALUES (
        s.message_id, NULL, s.gate_label_valid, s.gate_coherence, s.confidence_below_floor,
        s.gate_outcome, s.quality_flag, NULL, NULL
      )
    """)

    # 8) guards — structural reads of the PERSISTED tables (the 245/37/7/6/5
    #    and 266/31/3 censuses live in the notebooks)
    rt = spark.table(rating_table)
    vt = spark.table(validation_table)
    n_bronze = spark.table(bronze_table).count()
    assert rt.count() == n_bronze, "rating must hold exactly one row per bronze message"
    assert rt.select("message_id").distinct().count() == rt.count(), "duplicate message_id in rating"
    assert vt.count() == n_bronze, "validation must hold exactly one row per bronze message"
    assert vt.select("message_id").distinct().count() == vt.count(), "duplicate message_id in validation"
    n_gt_leak = spark.sql(f"""
      SELECT COUNT(*) AS n FROM {validation_table} v
      JOIN m06_batch t ON t.message_id = v.message_id
      WHERE v.edge_case IS NOT NULL OR v.expected_gate_outcome IS NOT NULL OR v.expectation_met IS NOT NULL
    """).collect()[0]["n"]
    assert n_gt_leak == 0, (
        f"{n_gt_leak} new row(s) carry GT-coupled values — no answer key exists for them")

    rescue_tags = {r["rating_rescue_tag"]: r["n"] for r in
                   rt.groupBy("rating_rescue_tag").agg(F.count("*").alias("n")).collect()}
    gate_outcomes = {r["gate_outcome"]: r["n"] for r in
                     vt.groupBy("gate_outcome").agg(F.count("*").alias("n")).collect()}
    quality_flags = {r["quality_flag"]: r["n"] for r in
                     vt.groupBy("quality_flag").agg(F.count("*").alias("n")).collect()}
    return {"n_batch": n_batch, "rescue_tags": rescue_tags,
            "gate_outcomes": gate_outcomes, "quality_flags": quality_flags}


# ---------------------------------------------------------------------------
# STAGE 3 — GOLD (from 05_gold_layer Cells 3+6). Deterministic full rebuild:
# the identical approved preview join, one row per CLASSIFIED message, the
# anchor-invoice date from the front door's SALE arm, quarantine excluded by
# the quality_flag filter. CREATE OR REPLACE from the CONTRACT-generated DDL
# so a column cannot exist without a comment. The union view vw_sales_analytics
# is NOT rebuilt here — its 74-column 3-arm definition lives in the nightly
# chain (3_fact_gold), the Phase-2 landmine lesson; Cell 5 of M06 wires that.
# ---------------------------------------------------------------------------
# NOTE: the rating_band comment is preserved VERBATIM from the M05 gold
# contract (0-3 / 4-7 / 8-10) even though the M03 rescue code bands 0-4 /
# 5-7 / 8-10 — the pre-registered comment drift, recorded, NOT changed.
# The code is authoritative (see rescue_and_validate).
GOLD_CONTRACT = [
    ("message_id",          "STRING", "Corpus message id FBK0001..FBK0300 — join key to bronze/silver"),
    ("customer_id",         "STRING", "Real customer id from the sales universe; (anonymous) for walk-ins"),
    ("invoice_id",          "STRING", "Real anchor invoice id — joins to vw_sales_analytics (record_type = SALE)"),
    ("transaction_date",    "DATE",   "Date of the anchor invoice — the shared sales/feedback time axis"),
    ("branch_city",         "STRING", "Branch city from gold.dim_branch"),
    ("product",             "STRING", "Real product name from gold.dim_product"),
    ("feedback_message",    "STRING", "Customer message text verbatim"),
    ("sentiment_label",     "STRING", "AI mood label NEGATIVE|NEUTRAL|POSITIVE (ai_classify v2.1, M02; 97.1% clean-population accuracy per M04)"),
    ("sentiment_confidence", "DOUBLE", "0-1 confidence for the mood label"),
    ("topic_label",         "STRING", "AI subject-axis label (77.1% clean-population accuracy per M04; known weakness on general_inquiry)"),
    ("topic_confidence",    "DOUBLE", "0-1 confidence for the topic label"),
    ("rating_norm_0_10",    "INT",    "Rescued 0-10 rating (cap>10→10, negative→0, round half-up); NULL when never rated"),
    ("rating_band",         "STRING", "Rating band: negative 0-3 | neutral 4-7 | positive 8-10 | unrated NULL"),
    ("rating_rescue_tag",   "STRING", "What the M03 rescue did: rounded | unchanged | capped_negative | capped_above_10 | rating_absent"),
]


def build_gold_feedback():
    """Deterministically rebuild gold.fact_customer_feedback from the silver pair.

    Returns a summary dict (row count, distinct ids). Structural guards only —
    the 266/31/3 census and the locked sales-freeze constants live in the
    notebooks; here the freeze is a BEFORE/AFTER equality check (the rebuild
    must not move the sales universe a kobo, whatever its current size).
    """
    cfg = CLASSIFY_CORE_CONFIG
    spark = _spark()
    bronze_table = cfg["bronze_table"]
    silver_table = cfg["silver_table"]
    rating_table = cfg["rating_table"]
    validation_table = cfg["validation_table"]
    gold_table = cfg["gold_table"]
    sales_view = cfg["sales_view"]

    # 0) sales-freeze BEFORE picture (read-only — the module never writes the
    #    view; this guard makes any accidental damage loud). Money columns are
    #    DOUBLE in the view: compare at 2dp, the M06 audit's round rule.
    freeze_sql = f"""
      SELECT COUNT(*) AS rows, COUNT(DISTINCT invoice_id) AS invoices,
             ROUND(SUM(quantity_sold), 2) AS qty,
             ROUND(SUM(total_revenue), 2) AS revenue,
             ROUND(SUM(line_profit), 2) AS profit
      FROM {sales_view} WHERE record_type = 'SALE'
    """
    before = spark.sql(freeze_sql).collect()[0]

    # 1) the contract DDL, GENERATED so a column cannot exist without a
    #    comment (comments survive every rebuild)
    def _q(s):
        return s.replace("'", "''")

    ddl_cols = ",\n  ".join(f"`{n}` {t} COMMENT '{_q(c)}'" for n, t, c in GOLD_CONTRACT)
    spark.sql(f"CREATE OR REPLACE TABLE {gold_table} (\n  {ddl_cols}\n)")

    # 2) the identical approved join (M05 Cell 6, verbatim): classified rows
    #    only; the transaction date comes from the anchor invoice's SALE arm
    spark.sql(f"""
      INSERT INTO {gold_table}
      SELECT
        b.message_id, b.customer_id, b.invoice_id, d.transaction_date,
        b.branch_city, b.product, b.feedback_message,
        s.sentiment_label, s.sentiment_confidence,
        s.topic_label, s.topic_confidence,
        r.rating_norm_0_10, r.rating_band, r.rating_rescue_tag
      FROM {bronze_table} b
      JOIN {silver_table} s   ON s.message_id = b.message_id
      JOIN {rating_table} r  ON r.message_id = b.message_id
      JOIN {validation_table} v ON v.message_id = b.message_id
      LEFT JOIN (
        SELECT invoice_id, MAX(transaction_date) AS transaction_date
        FROM {sales_view} WHERE record_type = 'SALE'
        GROUP BY invoice_id
      ) d ON d.invoice_id = b.invoice_id
      WHERE v.quality_flag = 'classified'
    """)

    # 3) structural post-write checks (M05 Cell 6, generalized off the locked
    #    corpus numbers so the module can run on a corpus that grows)
    g = spark.table(gold_table)
    n_written = g.count()
    n_distinct = g.select("message_id").distinct().count()
    assert n_written == n_distinct, f"{n_written} gold rows but {n_distinct} distinct message_ids"
    n_classified = spark.sql(
        f"SELECT COUNT(*) AS n FROM {validation_table} WHERE quality_flag = 'classified'"
    ).collect()[0]["n"]
    assert n_written == n_classified, (
        f"gold has {n_written} rows but validation holds {n_classified} classified — coverage broken")
    n_leaked = spark.sql(f"""
      SELECT COUNT(*) AS n FROM {gold_table} g
      JOIN {validation_table} v ON v.message_id = g.message_id
      WHERE v.quality_flag != 'classified'
    """).collect()[0]["n"]
    assert n_leaked == 0, f"{n_leaked} non-classified row(s) leaked into gold"
    n_undated = g.filter(F.col("transaction_date").isNull()).count()
    assert n_undated == 0, f"{n_undated} gold row(s) missing their anchor date — investigate"
    unbacked = (g.select("message_id")
                .join(spark.table(silver_table).select("message_id"),
                      on="message_id", how="left_anti").count())
    assert unbacked == 0, f"{unbacked} gold row(s) not backed by silver"
    missing = [f.name for f in g.schema.fields if not (f.metadata or {}).get("comment")]
    assert not missing, "uncommented columns: " + str(missing)

    # 4) sales-freeze AFTER picture — must equal BEFORE exactly
    after = spark.sql(freeze_sql).collect()[0]
    for k in ("rows", "invoices", "qty", "revenue", "profit"):
        assert before[k] == after[k], f"sales freeze broken on {k}: {before[k]} -> {after[k]}"

    return {"gold_rows": n_written,
            "distinct_message_ids": n_distinct,
            "undated": 0,
            "sales_freeze_pass": True}


# ---------------------------------------------------------------------------
# ORCHESTRATION + PROBE
# ---------------------------------------------------------------------------
def run_all():
    """The whole chain in dependency order: classify -> rescue+validate -> gold.

    On a no-new-message night this classifies 0 messages (0 AI tokens — the
    anti-join finds nothing), merges nothing (the rescue batch is empty), and
    deterministically rebuilds the gold feedback fact — cheap Spark only.
    Returns a summary dict; 'ai_calls_paid' is the cost line.
    """
    n_classified = classify_incremental()
    rescue = rescue_and_validate()
    gold = build_gold_feedback()
    return {"n_new_classified": n_classified,
            "ai_calls_paid": 2 * n_classified,
            "rescue_and_validate": rescue,
            "gold_feedback": gold}


def status():
    """Read-only probe (zero AI, zero writes): backlogs, gates, gold census.

    The M06 Cell 2 compatibility audit, packaged as a reusable health check:
    classify backlog = non-empty bronze fingerprints not yet in silver (the
    AI-cost gate — what tonight would spend); rescue + gate coverage; gold
    agreement with the classified population; the front-door arm census and
    the sales-freeze numbers.
    """
    cfg = CLASSIFY_CORE_CONFIG
    spark = _spark()
    s = {"module_version": __version__}

    if spark.catalog.tableExists(cfg["bronze_table"]):
        s["bronze_rows"] = spark.table(cfg["bronze_table"]).count()
        if spark.catalog.tableExists(cfg["silver_table"]):
            s["classify_backlog"] = spark.sql(f"""
              SELECT COUNT(*) AS n FROM {cfg["bronze_table"]} b
              LEFT JOIN (SELECT DISTINCT message_hash AS h FROM {cfg["silver_table"]}) sv
                ON b.message_sha256 = sv.h
              WHERE b.feedback_message IS NOT NULL AND TRIM(b.feedback_message) != '' AND sv.h IS NULL
            """).collect()[0]["n"]
        else:
            s["classify_backlog"] = s["bronze_rows"]
    else:
        s["bronze_rows"] = 0
        s["classify_backlog"] = 0

    if spark.catalog.tableExists(cfg["silver_table"]):
        sil = spark.sql(f"""
          SELECT COUNT(*) AS rows, COUNT(DISTINCT message_hash) AS hashes,
                 SUM(CASE WHEN ai_error IS NOT NULL THEN 1 ELSE 0 END) AS ai_errors
          FROM {cfg["silver_table"]}
        """).collect()[0]
        s["silver_rows"], s["silver_hashes"], s["silver_ai_errors"] = (
            sil["rows"], sil["hashes"], sil["ai_errors"])
    else:
        s["silver_rows"] = s["silver_hashes"] = s["silver_ai_errors"] = 0

    if spark.catalog.tableExists(cfg["rating_table"]):
        s["rescue_tags"] = {r["rating_rescue_tag"]: r["n"] for r in spark.sql(
            f"SELECT rating_rescue_tag, COUNT(*) AS n FROM {cfg['rating_table']} GROUP BY 1").collect()}
    else:
        s["rescue_tags"] = {}

    if spark.catalog.tableExists(cfg["validation_table"]):
        s["quality_flags"] = {r["quality_flag"]: r["n"] for r in spark.sql(
            f"SELECT quality_flag, COUNT(*) AS n FROM {cfg['validation_table']} GROUP BY 1").collect()}
        if s["silver_rows"]:
            s["unvalidated"] = spark.sql(f"""
              SELECT COUNT(*) AS n FROM {cfg["silver_table"]} s2
              LEFT JOIN (SELECT DISTINCT message_id AS mid FROM {cfg["validation_table"]}) v
                ON s2.message_id = v.mid
              WHERE v.mid IS NULL
            """).collect()[0]["n"]
        else:
            s["unvalidated"] = 0
    else:
        s["quality_flags"] = {}
        s["unvalidated"] = s["silver_rows"]

    if spark.catalog.tableExists(cfg["gold_table"]):
        gold = spark.sql(f"""
          SELECT COUNT(*) AS rows, COUNT(DISTINCT message_id) AS ids,
                 SUM(CASE WHEN transaction_date IS NULL THEN 1 ELSE 0 END) AS undated
          FROM {cfg["gold_table"]}
        """).collect()[0]
        s["gold_rows"], s["gold_distinct_ids"], s["gold_undated"] = (
            gold["rows"], gold["ids"], gold["undated"])
    else:
        s["gold_rows"] = s["gold_distinct_ids"] = s["gold_undated"] = 0

    if spark.catalog.tableExists(cfg["sales_view"]):
        s["arm_census"] = {r["record_type"]: r["n"] for r in spark.sql(
            f"SELECT record_type, COUNT(*) AS n FROM {cfg['sales_view']} GROUP BY 1").collect()}
        freeze = spark.sql(f"""
          SELECT COUNT(*) AS rows, COUNT(DISTINCT invoice_id) AS invoices,
                 ROUND(SUM(total_revenue), 2) AS revenue, ROUND(SUM(line_profit), 2) AS profit
          FROM {cfg["sales_view"]} WHERE record_type = 'SALE'
        """).collect()[0]
        s["sales_freeze"] = {"rows": freeze["rows"], "invoices": freeze["invoices"],
                             "revenue": float(freeze["revenue"]), "profit": float(freeze["profit"])}
    return s

# Spark Connect compatibility (serverless): no RDD, no JVM access, no
# driver-local Spark state — DataFrame API + spark.sql only; every column
# name comes from the contracts above, nothing is inferred.
