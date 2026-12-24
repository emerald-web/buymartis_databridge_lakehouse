"""buymartis_extract — the BuyMartis supplier-invoice document-AI chain, packaged.

Version 0.1.0 (2026-11-21).
    0.1.0: extracted verbatim from the validated notebook chain —
    02_parse (Cells 2+4), 03_extract (Cells 2+4), 04_validation_dq (Cells 2-6),
    06_gold_layer (Cells 2-3) — after Milestone 06 completed and the M07
    nightly-run compatibility audit (07_etl_integration Cell 2) passed.

The notebooks remain the provenance, teaching, and evaluation surface; this
module is the importable system of record for the nightly job
(BuyMartis_ETL_Pipeline, sibling task DocAI_Ingest) — the job must NOT %run
notebooks. Census asserts tied to the 50-document corpus (43 ACCEPT /
7 REJECT, 103/88/15 line rows, ground-truth agreement) deliberately stay in
the notebooks; the module keeps only structural guards, so it can run on a
corpus that grows. Ground truth is NEVER a module input.

Cost discipline (the prime directive):
    parse and extract are sha256-keyed incremental (parse-once /
    extract-once-store). The anti-join runs on cheap fingerprints BEFORE any
    AI call, so a night with no new invoice PDFs calls NO AI function and
    pays 0 tokens — parse_incremental() and extract_incremental() each
    return 0. The extraction DataFrame is evaluated exactly ONCE (never
    count()ed) because ai_extract is metered and non-deterministic.

No deletions, ever:
    bronze and silver only append (a corrective re-extract updates in place
    — the M03 Cell 6 pattern); validation MERGEs on (sha256, file_name) —
    the per-file key the exact-duplicate pair forced (sha alone collides an
    ACCEPT original with its REJECT copy); the gold fact is the M06
    deterministic full rebuild (CREATE OR REPLACE from its own
    CONTRACT-generated DDL, so a column cannot exist without a comment).

Usage (notebook or job task — no %run, no notebook state):
    import sys
    sys.path.append("/Workspace/Users/greatemmanuel78@gmail.com/"
                    "buymartis_databridge_lakehouse/extract_core")
    from buymartis_extract import status, run_all

    s = status()              # read-only probe: backlogs, verdicts, gold census
    r = run_all()             # parse -> extract -> validate -> gold, one call
    r["ai_documents_paid"]    # == n_new_parsed + n_new_extracted (0 on a
                              #  no-new-invoice night)

Public API: status, parse_incremental, extract_incremental, validate_all,
            build_gold_fact, run_all
Config:     EXTRACT_CORE_CONFIG (the one true config) + EXTRACT_SCHEMA /
            EXTRACT_INSTRUCTIONS (the M03 extraction contract, verbatim)
"""

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

__version__ = "0.1.0"

# ---------------------------------------------------------------------------
# THE ONE TRUE CONFIG — every table name, tolerance, and pinned AI version
# lives HERE and nowhere else. Extracted verbatim from the notebook rulebooks
# (M02 Cell 2, M03 Cell 2, M04 Cell 2, M06 Cell 2). Job wiring (M07 Cell 5)
# points at this module; it never re-declares any of these.
# ---------------------------------------------------------------------------
EXTRACT_CORE_CONFIG = {
    # --- source & governed tables ---
    "volume_path": "/Volumes/databridge_catalog/docs/supplier_invoices",   # M01 output volume
    "bronze_table": "databridge_catalog.bronze.brz_supplier_invoices",       # M02: raw bytes + parsed VARIANT
    "silver_table": "databridge_catalog.silver.slv_supplier_invoices",       # M03: typed + raw extract VARIANT
    "validation_table": "databridge_catalog.silver.slv_supplier_invoice_validation",  # M04: verdicts
    "gold_fact": "databridge_catalog.gold.fact_supplier_invoices",           # M06: line-grain procurement fact
    "dim_product": "databridge_catalog.gold.dim_product",                    # reference: SKUs + cost prices
    "dim_date": "databridge_catalog.gold.dim_date",                          # reference: date_key

    # --- pinned AI function versions ---
    "parse_version": "2.0",    # ai_parse_document (M02)
    "extract_version": "2.1",  # ai_extract (M03 — v2.1 for nested schemas)

    # --- Gate A (M04 Cell 2): catalog price cross-check ---
    # Invoice prices were BUILT from dim_product.cost_price. Two procurement
    # forms (M01 Cell 3): direct SKUs -> unit_price == cost; derived cartons
    # -> unit_price == pack_size * cost (billed as "Carton of N").
    "derived_carton_pack": {"PRD013": 72, "PRD014": 20, "PRD015": 24, "PRD016": 48,
                             "PRD020": 72, "PRD021": 24, "PRD023": 24, "PRD039": 12},
    "money_tolerance": 0.01,   # kobo-level; real overbilling (>= 15%) is 1000x this

    # --- Gate B: arithmetic (mirrors the generator's exact formula) ---
    "vat_rate": 0.075,         # generator: vat = round(0.075 * (subtotal + shipping), 2)
    "arith_tolerance": 0.01,   # money is 2-dp; compare with the generator's rounding

    # --- Gate C: policy (10_supplier_procurement_terms.md) ---
    "submission_window_days": 30,
}

# ---------------------------------------------------------------------------
# THE EXTRACTION CONTRACT — verbatim from M03 Cell 2 (user-reviewed
# 2026-11-16 before any extraction ran). The schema IS the prompt: every
# field's `description` is a business rule the model must follow; the
# `instructions` carry the document-level logic. Wrapped-SKU rule included
# (the M03 Cell 6 corrective fix).
# ---------------------------------------------------------------------------
EXTRACT_INSTRUCTIONS = (
    "These are supplier invoices sent to BuyMartis Ltd (a Nigerian retailer) for restocking. "
    "Amounts are printed with an 'NGN' prefix and thousands separators — extract PLAIN NUMBERS "
    "(strip 'NGN', commas and spaces). Extract exactly what is PRINTED on the document: never "
    "compute, correct or invent values — if the arithmetic looks wrong, carry the printed numbers "
    "as-is. Line items come from the SKU table in the order printed — keep every row, including "
    "rows with quantity 0. If a field is genuinely not printed, return null for it — never guess. "
    "A table cell may wrap its text onto a second line — the wrapped lines are ONE value: join "
    "them (a SKU cell showing 'PRD01' above and '4' below is the single value PRD014)."
)

EXTRACT_SCHEMA = {
    "invoice_id":    {"type": "string", "description": "Invoice number, e.g. INV-DUF-2026-0001 (supplier prefix + year + sequence)."},
    "supplier_name": {"type": "string", "description": "Supplier's legal company name from the letterhead (the SELLER, at the top of the invoice)."},
    "supplier_tin":  {"type": "string", "description": "Supplier Tax Identification Number printed after 'TIN:' — keep the exact format with dashes, e.g. 25567064-72."},
    "bill_to":       {"type": "string", "description": "The buyer block under 'BILL TO' — full name and address as one string."},
    "po_number":     {"type": "string", "description": "BuyMartis purchase order number printed after 'PO:', format PO-BM-xxxxxx. If the invoice prints no PO, return null — never invent one."},
    "invoice_date":  {"type": "string", "description": "Invoice date in ISO format YYYY-MM-DD."},
    "delivery_date": {"type": "string", "description": "Delivery date in ISO format YYYY-MM-DD."},
    "due_date":      {"type": "string", "description": "Payment due date in ISO format YYYY-MM-DD."},
    "payment_terms": {"type": "string", "description": "Payment terms — exactly one of 'Net 30' or 'Net 45' as printed."},
    "line_items": {
        "type": "array",
        "description": "Every row of the SKU line-items table, in the printed order (including zero-quantity rows and repeated SKUs).",
        "items": {
            "type": "object",
            "properties": {
                "sku":             {"type": "string",  "description": "Product SKU — always exactly 6 characters: 'PRD' followed by 3 digits, e.g. PRD014. If the cell wraps the SKU across lines, JOIN the lines to form the complete 6-character SKU."},
                "description":     {"type": "string",  "description": "Product description from the table row."},
                "unit_of_measure": {"type": "string",  "description": "Unit of measure exactly as printed (e.g. Carton, Pack, Piece, Unit, Pair, Set, Crate, Bundle, Box)."},
                "quantity":        {"type": "integer", "description": "Quantity — a whole number; keep 0 as 0."},
                "unit_price":      {"type": "number",  "description": "Unit price in naira as printed, plain number (no 'NGN', no commas)."},
                "line_total":      {"type": "number",  "description": "Row amount in naira as printed, plain number."},
            },
        },
    },
    "subtotal": {"type": "number", "description": "Subtotal in naira as printed, plain number."},
    "shipping":  {"type": "number", "description": "Shipping fee in naira as printed, plain number."},
    "vat":       {"type": "number", "description": "VAT amount in naira as printed, plain number."},
    "vat_rate":  {"type": "number", "description": "VAT rate as a decimal fraction — convert the printed percentage (e.g. 7.5%) to 0.075."},
    "total":     {"type": "number", "description": "Grand total in naira as printed, plain number — carry printed values even if inconsistent."},
}


def _spark():
    """The ambient Spark session (notebook task or job task); never builds a second one."""
    spark = SparkSession.getActiveSession()
    if spark is None:
        spark = SparkSession.builder.getOrCreate()
    return spark


# ---------------------------------------------------------------------------
# STAGE 1 — PARSE (from 02_parse Cells 2+4). Volume PDFs -> bronze, sha256-
# keyed incremental: a file is parsed ONLY if its (file_name, sha256) is not
# already in bronze. Rerun parses nothing; a changed file re-parses because
# its sha256 changes. Raw bytes kept beside the parsed VARIANT (source
# fidelity — any stage can rebuild from source without re-paying the parser).
# ---------------------------------------------------------------------------
def parse_incremental():
    """Parse NEW volume PDFs into bronze via ai_parse_document (v2.0).

    Returns the number of documents parsed (== AI documents paid).
    A no-new-invoice night returns 0 and calls NO AI function.
    """
    cfg = EXTRACT_CORE_CONFIG
    spark = _spark()
    volume_path = cfg["volume_path"]
    parse_version = cfg["parse_version"]

    # -- inventory read (M02 Cell 2, incl. its URL-decode gotcha: _metadata
    #    .file_name arrives URL-ENCODED — the space in '...plc (1).pdf' as %20) --
    corpus = spark.sql(f"""
      SELECT path,
             url_decode(_metadata.file_name) AS file_name,
             length              AS size_bytes,
             content             AS pdf_bytes
      FROM READ_FILES('{volume_path}/', format => 'binaryFile')
    """)

    # -- cheap fingerprint anti-join BEFORE any AI cost --
    if spark.catalog.tableExists(cfg["bronze_table"]):
        existing = spark.table(cfg["bronze_table"]).select("file_name", "sha256")
    else:
        existing = spark.createDataFrame([], StructType([
            StructField("file_name", StringType()), StructField("sha256", StringType())]))

    enriched = (corpus
                .withColumn("sha256", F.sha2("pdf_bytes", 256))
                .select("file_name", F.col("path").alias("volume_path"),
                        "size_bytes", "sha256", "pdf_bytes"))
    to_parse = enriched.join(existing, on=["file_name", "sha256"], how="left_anti")
    n_new = to_parse.count()          # cheap: no AI column touched yet

    if n_new:
        (to_parse
         .withColumn("parsed",
                     F.expr(f"ai_parse_document(pdf_bytes, MAP('version', '{parse_version}'))"))
         .withColumn("parse_ok", F.expr("is_variant_null(parsed:error_status)"))
         .withColumn("ingested_at", F.current_timestamp())
         .select("file_name", "volume_path", "size_bytes", "sha256",
                 "pdf_bytes", "parsed", "parse_ok", "ingested_at")
         .write.mode("append").saveAsTable(cfg["bronze_table"]))

        # -- guards on what bronze NOW holds (cheap reads of the persisted table) --
        bad = (spark.table(cfg["bronze_table"])
               .join(to_parse.select("file_name", "sha256"), on=["file_name", "sha256"])
               .filter(~F.col("parse_ok")).count())
        assert bad == 0, f"{bad} newly parsed document(s) reported a parse error"
        leftover = (enriched.select("file_name", "sha256")
                    .join(spark.table(cfg["bronze_table"]).select("file_name", "sha256"),
                          on=["file_name", "sha256"], how="left_anti").count())
        assert leftover == 0, f"{leftover} parsed document(s) failed to land in bronze"
    return n_new


# ---------------------------------------------------------------------------
# STAGE 2 — EXTRACT (from 03_extract Cells 2+4). Bronze -> silver, sha256-
# keyed incremental, extract-once-store: the raw ai_extract VARIANT is kept
# BESIDE the typed columns so confidence can be analyzed without re-paying.
# ---------------------------------------------------------------------------
def extract_incremental():
    """Extract NEW bronze rows into silver via ai_extract (v2.1, typed contract).

    Returns the number of documents extracted (== AI documents paid).
    A no-new-invoice night returns 0 and calls NO AI function.
    """
    cfg = EXTRACT_CORE_CONFIG
    spark = _spark()
    silver_table = cfg["silver_table"]
    extract_version = cfg["extract_version"]

    # 1) typed schema; business rules live in the column comments (verbatim M03 Cell 4)
    spark.sql(f"""
      CREATE TABLE IF NOT EXISTS {silver_table} (
        file_name       STRING,
        sha256          STRING,
        extracted       VARIANT,
        invoice_id      STRING,
        supplier_name   STRING,
        supplier_tin    STRING,
        bill_to         STRING,
        po_number       STRING COMMENT 'NULL when the invoice prints no PO — never invented (missing_po defect, judged in M04)',
        invoice_date    DATE,
        delivery_date   DATE,
        due_date        DATE,
        payment_terms   STRING COMMENT 'Net 30 or Net 45, exactly as printed',
        line_items      ARRAY<STRUCT<sku STRING, description STRING, unit_of_measure STRING,
                                    quantity INT, unit_price DECIMAL(18,2), line_total DECIMAL(18,2)>>,
        subtotal        DECIMAL(18,2),
        shipping        DECIMAL(18,2),
        vat             DECIMAL(18,2),
        vat_rate        DECIMAL(9,6),
        total           DECIMAL(18,2) COMMENT 'as printed — arithmetic is validated in M04, not here',
        extraction_ok   BOOLEAN,
        extracted_at    TIMESTAMP
      )
      COMMENT 'M03 silver: typed supplier-invoice data extracted (ai_extract v2.1) from bronze parsed VARIANT. Extract-once-store — downstream reads this table, never re-extracts. Packaged in extract_core v0.1.0.'
    """)

    n_before = spark.table(cfg["silver_table"]).count()

    # 2) cheap fingerprint anti-join — decides WHAT to extract before any AI cost
    pending = (spark.table(cfg["bronze_table"]).select("file_name", "sha256")
               .join(spark.table(cfg["silver_table"]).select("file_name", "sha256"),
                     on=["file_name", "sha256"], how="left_anti"))
    n_pending = pending.count()

    # 3) extract ONLY pending rows — evaluated exactly once (metered +
    #    non-deterministic: never count() this DataFrame), appended straight to silver
    if n_pending:
        schema_sql = json.dumps(EXTRACT_SCHEMA).replace("'", "''")
        instr_sql = EXTRACT_INSTRUCTIONS.replace("'", "''")
        raw = (pending
               .join(spark.table(cfg["bronze_table"]), on=["file_name", "sha256"], how="inner")
               .select("file_name", "sha256",
                       F.expr(f"ai_extract(parsed, '{schema_sql}', "
                              f"MAP('version', '{extract_version}', 'instructions', '{instr_sql}'))")
                       .alias("extracted")))

        typed = raw.select(
            "file_name", "sha256", "extracted",
            F.expr("CAST(extracted:response:invoice_id:value AS STRING)").alias("invoice_id"),
            F.expr("CAST(extracted:response:supplier_name:value AS STRING)").alias("supplier_name"),
            F.expr("CAST(extracted:response:supplier_tin:value AS STRING)").alias("supplier_tin"),
            F.expr("CAST(extracted:response:bill_to:value AS STRING)").alias("bill_to"),
            F.expr("CAST(extracted:response:po_number:value AS STRING)").alias("po_number"),
            F.expr("to_date(CAST(extracted:response:invoice_date:value AS STRING), 'yyyy-MM-dd')").alias("invoice_date"),
            F.expr("to_date(CAST(extracted:response:delivery_date:value AS STRING), 'yyyy-MM-dd')").alias("delivery_date"),
            F.expr("to_date(CAST(extracted:response:due_date:value AS STRING), 'yyyy-MM-dd')").alias("due_date"),
            F.expr("CAST(extracted:response:payment_terms:value AS STRING)").alias("payment_terms"),
            F.expr("transform(try_cast(extracted:response:line_items AS ARRAY<VARIANT>), li -> struct("
                   "CAST(li:sku:value AS STRING) AS sku, "
                   "CAST(li:description:value AS STRING) AS description, "
                   "CAST(li:unit_of_measure:value AS STRING) AS unit_of_measure, "
                   "CAST(li:quantity:value AS INT) AS quantity, "
                   "CAST(li:unit_price:value AS DECIMAL(18,2)) AS unit_price, "
                   "CAST(li:line_total:value AS DECIMAL(18,2)) AS line_total))").alias("line_items"),
            F.expr("CAST(extracted:response:subtotal:value AS DECIMAL(18,2))").alias("subtotal"),
            F.expr("CAST(extracted:response:shipping:value AS DECIMAL(18,2))").alias("shipping"),
            F.expr("CAST(extracted:response:vat:value AS DECIMAL(18,2))").alias("vat"),
            F.expr("CAST(extracted:response:vat_rate:value AS DECIMAL(9,6))").alias("vat_rate"),
            F.expr("CAST(extracted:response:total:value AS DECIMAL(18,2))").alias("total"),
            F.expr("is_variant_null(extracted:error_message)").alias("extraction_ok"),
            F.current_timestamp().alias("extracted_at"))

        typed.write.format("delta").mode("append").saveAsTable(cfg["silver_table"])

        # 4) guards — cheap reads of the PERSISTED silver table
        slv = spark.table(cfg["silver_table"])
        n_after = slv.count()
        assert n_after == n_before + n_pending, (
            f"expected {n_before + n_pending} silver rows, found {n_after}")
        assert slv.filter(~F.col("extraction_ok")).count() == 0, "an extraction reported an error"
        orphans = (slv.select("file_name", "sha256")
                   .join(spark.table(cfg["bronze_table"]).select("file_name", "sha256"),
                         on=["file_name", "sha256"], how="left_anti").count())
        assert orphans == 0, f"{orphans} silver row(s) not backed by bronze"
        n_rerun = (spark.table(cfg["bronze_table"]).select("file_name", "sha256")
                   .join(slv.select("file_name", "sha256"),
                         on=["file_name", "sha256"], how="left_anti").count())
        assert n_rerun == 0, "incremental rule broken — a rerun would re-extract"
    return n_pending


# ---------------------------------------------------------------------------
# STAGE 3 — VALIDATE (from 04_validation_dq Cells 2-6). Four gates, all
# traced to their sources (M01 pricing, procurement policy doc, dim_product),
# then one verdict per FILE: ACCEPT only if ALL FOUR gates pass. Idempotent
# MERGE on (sha256, file_name) — the per-file key the exact-duplicate pair
# forced. Pure Spark: zero AI cost, zero ground-truth reads.
# ---------------------------------------------------------------------------
def validate_all():
    """Run gates A-D over silver and MERGE verdicts into the validation table.

    Returns a summary dict: per-verdict counts and per-gate catches.
    ACCEPT means 'cleared for payment processing', NOT 'true' — no rule we
    know of fires.
    """
    cfg = EXTRACT_CORE_CONFIG
    spark = _spark()
    validation_table = cfg["validation_table"]
    silver = spark.table(cfg["silver_table"])
    catalog = spark.table(cfg["dim_product"])
    tol = cfg["money_tolerance"]

    # ---- Gate A (M04 Cell 3): catalog price cross-check, line level ----
    lines = (silver
        .select("sha256", "invoice_id", "supplier_name", "line_items")
        .select("sha256", "invoice_id", "supplier_name", F.posexplode("line_items").alias("line_no", "li"))
        .select("sha256", "invoice_id", "supplier_name", "line_no",
                F.col("li.sku").alias("sku_raw"), F.col("li.description").alias("description"),
                F.col("li.quantity").alias("quantity"),
                F.col("li.unit_price").cast("decimal(18,2)").alias("unit_price"),
                F.col("li.line_total").cast("decimal(18,2)").alias("line_total")))

    cat = (catalog
           .select("product_id", "product_name",
                   F.col("cost_price").cast("decimal(18,2)").alias("cost_price"),
                   F.col("supplier_name").alias("catalog_supplier")))
    pack_df = (spark.createDataFrame([(s, int(p)) for s, p in cfg["derived_carton_pack"].items()],
                                      "carton_sku string, config_pack int"))

    def pack_from_description(colname):
        # ANSI-safe "Carton of N" parser (M04 lesson: regexp_extract returns ''
        # when absent and cast('' AS INT) crashes under ANSI mode — only cast
        # when the match is non-empty).
        m = F.regexp_extract(colname, r"Carton of (\d+)", 1)
        return F.coalesce(F.when(F.length(m) > 0, m.cast("int")), F.lit(0))

    a = (lines
         .join(cat, lines.sku_raw == cat.product_id, "left")
         .join(pack_df, lines.sku_raw == pack_df.carton_sku, "left")
         .withColumn("expected_direct",
             F.when(F.col("product_id").isNull(), F.lit(None).cast("decimal(18,2)"))
              .when(F.col("config_pack").isNotNull(), F.col("config_pack") * F.col("cost_price"))
              .otherwise(F.col("cost_price"))))

    # catalog completion for unresolved SKUs (enrichment, never invention:
    # name-prefix + EXACT price corroboration — BOTH signals or no completion)
    unresolved = (a.filter(F.col("product_id").isNull())
                  .select("sha256", "invoice_id", "line_no", "description", "unit_price"))
    cand = (unresolved
            .join(cat, F.col("description").startswith(F.col("product_name")), "inner"))
    cand = (cand
        .withColumn("desc_pack", pack_from_description("description"))
        .withColumn("cand_expected",
            F.when(F.col("desc_pack") > 0, F.col("desc_pack") * F.col("cost_price"))
             .otherwise(F.col("cost_price")))
        .filter(F.abs(F.col("cand_expected") - F.col("unit_price")) <= tol))
    completion = (cand.groupBy("sha256", "line_no")
        .agg(F.count("*").alias("n_candidates"),
             F.first("product_id").alias("completion_sku"),
             F.first("product_name").alias("completion_name"),
             F.first("cand_expected").cast("decimal(18,2)").alias("expected_completion")))

    gate_a_lines = (a.join(completion, ["sha256", "line_no"], "left")
        .select("sha256", "invoice_id", "line_no", "sku_raw", "description", "quantity",
                "unit_price", "line_total", "catalog_supplier",
                F.coalesce("product_id", "completion_sku").alias("sku_resolved"),
                F.when(F.col("product_id").isNotNull(), F.lit("catalog_direct"))
                 .when(F.col("completion_sku").isNotNull(), F.lit("catalog_completion"))
                 .otherwise(F.lit("unresolved")).alias("sku_source"),
                F.coalesce("expected_direct", "expected_completion").alias("expected_unit_price"),
                "n_candidates")
        .withColumn("price_diff", F.round(F.col("unit_price") - F.col("expected_unit_price"), 2))
        .withColumn("price_ok", F.abs(F.col("price_diff")) <= tol)
        .withColumn("price_ratio", F.round(F.col("unit_price") / F.col("expected_unit_price"), 4)))

    gate_a_invoice = (gate_a_lines.groupBy("sha256", "invoice_id")
        .agg(F.count("*").alias("n_lines"),
             F.sum(F.when(F.col("price_ok") == False, 1).otherwise(0)).alias("n_price_mismatch_lines"),
             F.sum(F.when(F.col("sku_source") == "catalog_completion", 1).otherwise(0)).alias("n_sku_completed"),
             F.sum(F.when(F.col("sku_source") == "unresolved", 1).otherwise(0)).alias("n_sku_unresolved"))
        .withColumn("gate_a_price_ok",
            (F.col("n_price_mismatch_lines") == 0) & (F.col("n_sku_unresolved") == 0)))

    # ---- Gates B & C (M04 Cell 4): arithmetic + policy, invoice level.
    #      Row-wise F.aggregate over the array — NOT explode + groupBy(sha256):
    #      the exact-duplicate pair shares one sha256 and a sha-grouped sum
    #      would fake a subtotal gap on a clean invoice. Evidence stays PER FILE. ----
    gate_bc_invoice = (silver
        .select("sha256", "file_name", "invoice_id", "supplier_name", "po_number",
                "invoice_date", "delivery_date", "line_items",
                "subtotal", "shipping", "vat", "vat_rate", "total")
        .withColumn("sum_line_total",
            F.round(F.aggregate(F.col("line_items"), F.lit(0).cast("decimal(18,2)"),
                                lambda acc, li: (acc + li.getField("line_total")).cast("decimal(18,2)")), 2))
        .withColumn("shipping_n", F.coalesce("shipping", F.lit(0).cast("decimal(18,2)")))
        .withColumn("subtotal_diff", F.round(F.col("subtotal") - F.col("sum_line_total"), 2))
        .withColumn("vat_expected", F.round(F.lit(cfg["vat_rate"]) * (F.col("subtotal") + F.col("shipping_n")), 2))
        .withColumn("vat_diff", F.round(F.col("vat") - F.col("vat_expected"), 2))
        .withColumn("total_expected", F.round(F.col("subtotal") + F.col("shipping_n") + F.col("vat"), 2))
        .withColumn("total_diff", F.round(F.col("total") - F.col("total_expected"), 2))
        .withColumn("po_ok", F.col("po_number").isNotNull())
        .withColumn("days_after_delivery", F.datediff("invoice_date", "delivery_date"))
        .withColumn("window_ok", F.col("days_after_delivery") <= cfg["submission_window_days"])
        .withColumn("gate_b_arith_ok",
            (F.abs(F.col("subtotal_diff")) <= cfg["arith_tolerance"])
            & (F.abs(F.col("vat_diff")) <= cfg["arith_tolerance"])
            & (F.abs(F.col("total_diff")) <= cfg["arith_tolerance"]))
        .withColumn("gate_c_policy_ok", F.col("po_ok") & F.col("window_ok")))

    # ---- Gate D (M04 Cell 5): duplicates. exact = same sha256 twice (byte-
    #      identical resubmission — keep the file WITHOUT the '(n)' marker);
    #      semantic = same money under a new number (content signature; keep
    #      the LOWEST invoice_id). Repeated SKUs WITHIN one invoice are NOT
    #      duplicates — Gate D never looks inside files. ----
    def line_sig(li):
        return F.concat_ws("|", li.getField("sku"), li.getField("quantity").cast("string"),
                           li.getField("unit_price").cast("string"), li.getField("line_total").cast("string"))

    dup_base = (silver
        .withColumn("items_sig", F.concat_ws(";", F.array_sort(F.transform("line_items", lambda li: line_sig(li)))))
        .withColumn("content_sig", F.sha2(F.concat_ws("|", "supplier_name", "invoice_date", "total", "items_sig"), 256))
        .withColumn("resubmission_marker", F.regexp_extract("file_name", r" \((\d+)\)\.pdf$", 1) != ""))

    w_sha = (Window.partitionBy("sha256")
             .orderBy(F.col("resubmission_marker").cast("int"), "file_name"))   # unmarked first
    exact_flag = (dup_base
        .withColumn("sha_n", F.count("*").over(Window.partitionBy("sha256")))
        .filter(F.col("sha_n") > 1)
        .withColumn("keep_file", F.first("file_name").over(w_sha))
        .select("sha256", "file_name", "invoice_id",
                (F.col("file_name") != F.col("keep_file")).alias("exact_duplicate"), "keep_file"))

    sig_groups = (dup_base.groupBy("content_sig")
        .agg(F.count("*").alias("n_files"), F.countDistinct("invoice_id").alias("n_ids"),
             F.min("invoice_id").alias("keep_id")))
    sem_flag = (dup_base.join(sig_groups.filter(F.col("n_ids") > 1), "content_sig", "inner")
        .select("sha256", "file_name", "invoice_id", "keep_id",
                (F.col("invoice_id") != F.col("keep_id")).alias("semantic_duplicate")))

    gate_d_invoice = (silver
        .select("sha256", "file_name", "invoice_id", "supplier_name", "invoice_date", "total")
        .join(exact_flag, ["sha256", "file_name", "invoice_id"], "left")
        .join(sem_flag, ["sha256", "file_name", "invoice_id"], "left")
        .withColumn("dup_kind",
            F.when(F.coalesce(F.col("exact_duplicate"), F.lit(False)), F.lit("exact"))
             .when(F.coalesce(F.col("semantic_duplicate"), F.lit(False)), F.lit("semantic")))
        .withColumn("duplicate_of",
            F.when(F.col("dup_kind") == "exact", F.col("keep_file"))
             .when(F.col("dup_kind") == "semantic", F.col("keep_id")))
        .withColumn("gate_d_unique_ok", F.col("dup_kind").isNull()))

    # ---- verdicts (M04 Cell 6): all gates on ONE row per file (per-grain
    #      joins — the duplicate pair's repeated lesson), reasons carry
    #      evidence, MERGE idempotently on the per-file key ----
    price_ev = (gate_a_lines.filter(~F.col("price_ok"))
        .groupBy("sha256", "invoice_id")
        .agg(F.round(F.max("price_ratio"), 4).alias("worst_price_ratio")))

    verdicts_final = (silver
        .select("sha256", "file_name", "invoice_id", "supplier_name", "invoice_date", "total")
        .join(gate_a_invoice.select("sha256", "invoice_id", "gate_a_price_ok", "n_price_mismatch_lines"),
              ["sha256", "invoice_id"])
        .join(price_ev, ["sha256", "invoice_id"], "left")
        .join(gate_bc_invoice.select("sha256", "file_name", "gate_b_arith_ok", "gate_c_policy_ok",
                                     "subtotal_diff", "vat_diff", "total_diff", "total_expected",
                                     "po_ok", "window_ok", "days_after_delivery"),
              ["sha256", "file_name"])
        .join(gate_d_invoice.select("sha256", "file_name", "gate_d_unique_ok", "dup_kind", "duplicate_of"),
              ["sha256", "file_name"])
        .withColumn("rejection_reasons", F.filter(F.array(
            F.when(~F.col("gate_a_price_ok"),
                   F.concat(F.lit("price: "), F.col("n_price_mismatch_lines").cast("string"),
                            F.lit(" line(s) above catalog (worst ratio "),
                            F.round(F.coalesce(F.col("worst_price_ratio"), F.lit(1.0)), 4).cast("string"),
                            F.lit(")"))),
            F.when(~F.col("gate_b_arith_ok"),
                   F.concat(F.lit("arithmetic: total printed "), F.col("total").cast("string"),
                            F.lit(" vs recomputed "), F.col("total_expected").cast("string"),
                            F.lit(" (diff "), F.col("total_diff").cast("string"), F.lit(")"))),
            F.when(~F.col("po_ok"), F.lit("policy: no purchase order")),
            F.when(~F.col("window_ok"),
                   F.concat(F.lit("policy: submitted "), F.col("days_after_delivery").cast("string"),
                            F.lit(" days after delivery (limit 30)"))),
            F.when(F.col("dup_kind") == "exact",
                   F.concat(F.lit("duplicate: byte-identical resubmission of "), F.col("duplicate_of"))),
            F.when(F.col("dup_kind") == "semantic",
                   F.concat(F.lit("duplicate: re-issued copy of "), F.col("duplicate_of"))))
            , lambda r: r.isNotNull()))
        .withColumn("verdict", F.when(F.size("rejection_reasons") == 0, F.lit("ACCEPT")).otherwise(F.lit("REJECT")))
        .withColumn("validated_at", F.current_timestamp())
        .select("sha256", "file_name", "invoice_id", "supplier_name", "invoice_date", "total",
                "verdict", "rejection_reasons",
                "gate_a_price_ok", "gate_b_arith_ok", "gate_c_policy_ok", "gate_d_unique_ok",
                "n_price_mismatch_lines", "worst_price_ratio", "total_diff", "days_after_delivery",
                "dup_kind", "duplicate_of", "validated_at"))

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {validation_table} (
      sha256 STRING, file_name STRING, invoice_id STRING, supplier_name STRING,
      invoice_date DATE, total DECIMAL(18,2),
      verdict STRING, rejection_reasons ARRAY<STRING>,
      gate_a_price_ok BOOLEAN, gate_b_arith_ok BOOLEAN, gate_c_policy_ok BOOLEAN, gate_d_unique_ok BOOLEAN,
      n_price_mismatch_lines BIGINT, worst_price_ratio DECIMAL(23,4),
      total_diff DECIMAL(23,2), days_after_delivery INT, dup_kind STRING, duplicate_of STRING,
      validated_at TIMESTAMP
    ) USING DELTA
    """)
    verdicts_final.createOrReplaceTempView("verdicts_src")
    spark.sql(f"""
    MERGE INTO {validation_table} t
    USING verdicts_src s
    ON t.sha256 = s.sha256 AND t.file_name = s.file_name
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """)

    vt = spark.table(cfg["validation_table"])
    assert vt.count() == silver.count(), "validation must hold exactly one verdict per silver file"
    verdicts = {r["verdict"]: r["n"] for r in vt.groupBy("verdict").agg(F.count("*").alias("n")).collect()}
    gate_catches = {
        "A_price": vt.filter(~F.col("gate_a_price_ok")).count(),
        "B_arithmetic": vt.filter(~F.col("gate_b_arith_ok")).count(),
        "C_policy": vt.filter(~F.col("gate_c_policy_ok")).count(),
        "D_duplicates": vt.filter(~F.col("gate_d_unique_ok")).count(),
    }
    return {"n": vt.count(), "verdicts": verdicts, "gate_catches": gate_catches}


# ---------------------------------------------------------------------------
# STAGE 4 — GOLD (from 06_gold_layer Cells 2-3). The locked design, verbatim:
# one row per invoice LINE (grain: sha256 + file_name + line_no); ACCEPT-
# filtered money (REJECT rows carry NULL money for structural sum-immunity);
# SKU completion from the catalog (name-prefix + exact carton-multiple price
# corroboration — raw preserved, completion flagged, never invented);
# deterministic full rebuild with DDL GENERATED from the CONTRACT so a column
# cannot exist without a comment. The union view vw_sales_analytics is NOT
# rebuilt here — it is a view over this fact and M06 froze its definition.
# ---------------------------------------------------------------------------
FACT_COMMENT = ("Procurement fact: one row per supplier-invoice LINE item (50 invoices -> 103 lines), "
                "ACCEPT-filtered money (REJECT rows carry NULL money for structural sum-immunity), "
                "SKU-completed against dim_product (flagged, raw preserved). Source: silver pair "
                "slv_supplier_invoices + slv_supplier_invoice_validation joined on (sha256, file_name). "
                "Feeds gold.vw_sales_analytics (record_type='PROCUREMENT').")

CONTRACT = [
    ("sha256",           "STRING",        "content fingerprint of the source PDF — per-file key with file_name"),
    ("file_name",        "STRING",        "source PDF file name"),
    ("supplier_invoice_id", "STRING",     "supplier invoice number as printed (INV-XXX-2026-NNNN) — the procurement-side id, NEVER mixed with sales invoice_id"),
    ("supplier_name",    "STRING",        "supplier legal name from the invoice letterhead"),
    ("supplier_tin",     "STRING",        "supplier tax identification number as printed"),
    ("po_number",        "STRING",        "BuyMartis purchase order number; NULL when the invoice prints none — never invented"),
    ("invoice_date",     "DATE",          "invoice date as printed"),
    ("delivery_date",    "DATE",          "delivery date as printed"),
    ("due_date",         "DATE",          "payment due date as printed"),
    ("payment_terms",    "STRING",        "Net 30 / Net 45 as printed"),
    ("line_no",          "INT",           "0-based line position in the invoice's SKU table"),
    ("sku",              "STRING",        "product SKU AFTER catalog completion (PRDxxx); equals dim_product.product_id"),
    ("sku_raw",          "STRING",        "SKU exactly as extracted, BEFORE completion — provenance for sku_completed"),
    ("sku_completed",    "BOOLEAN",       "TRUE when the printed SKU was truncated and completed from the catalog (name-prefix + exact carton-multiple price corroboration)"),
    ("description",      "STRING",        "product description as printed"),
    ("unit_of_measure",  "STRING",        "unit of measure as printed (Carton, Pack, ...)"),
    ("quantity",         "INT",           "quantity as printed (kept on REJECT rows for context)"),
    ("unit_cost",        "DECIMAL(18,2)", "unit price in naira as printed; NULL on REJECT rows"),
    ("line_cost",        "DECIMAL(18,2)", "line amount in naira as printed; NULL on REJECT rows (spend = SUM over ACCEPT only, by construction)"),
    ("invoice_subtotal", "DECIMAL(18,2)", "HEADER-level: subtotal of the invoice — same value on every line of that invoice; NEVER SUM this column; NULL on REJECT rows"),
    ("invoice_shipping", "DECIMAL(18,2)", "HEADER-level: shipping fee — same value on every line; NEVER SUM; NULL on REJECT rows"),
    ("invoice_vat",      "DECIMAL(18,2)", "HEADER-level: VAT amount — same value on every line; NEVER SUM; NULL on REJECT rows"),
    ("invoice_vat_rate", "DECIMAL(9,6)",  "HEADER-level: VAT rate as decimal fraction (0.075) — same value on every line"),
    ("invoice_total",   "DECIMAL(18,2)", "HEADER-level: grand total as printed — NEVER SUM (one invoice's total, not a spend metric); NULL on REJECT rows"),
    ("verdict",          "STRING",        "ACCEPT or REJECT — the M04 four-gate judgment (price, arithmetic, policy, duplicates)"),
    ("rejection_reasons", "STRING",      "human-readable rejection reasons with evidence (M04); NULL when ACCEPT"),
    ("product_key",      "STRING",        "dim_product surrogate key (post-completion join)"),
    ("date_key",         "STRING",        "dim_date key of invoice_date"),
    ("gold_load_timestamp", "TIMESTAMP", "gold load time (rebuild)"),
    ("gold_source_layer", "STRING",       "provenance: silver layer pair"),
]


def build_gold_fact():
    """Deterministically rebuild gold.fact_supplier_invoices from the silver pair.

    Returns a summary dict (row counts, accept/reject split, ACCEPT spend).
    Fails LOUDLY on any unmatched SKU completion ambiguity — never invent.
    """
    cfg = EXTRACT_CORE_CONFIG
    spark = _spark()
    gold_fact = cfg["gold_fact"]
    inv = spark.table(cfg["silver_table"])
    val = spark.table(cfg["validation_table"])
    dp = spark.table(cfg["dim_product"])
    dd = spark.table(cfg["dim_date"])

    # ---- the source-of-truth join + line explosion (verbatim M06 Cell 2) ----
    joined = inv.join(val, on=["sha256", "file_name"], how="inner")
    lines = (joined
            .select("sha256", "file_name", "verdict", "rejection_reasons",
                    inv["invoice_id"], inv["supplier_name"], inv["supplier_tin"], inv["po_number"],
                    inv["invoice_date"], inv["delivery_date"], inv["due_date"], inv["payment_terms"],
                    inv["subtotal"], inv["shipping"], inv["vat"], inv["vat_rate"], inv["total"],
                    F.explode(inv["line_items"]).alias("li"))
            .select("sha256", "file_name", "verdict", "rejection_reasons",
                    "invoice_id", "supplier_name", "supplier_tin", "po_number",
                    "invoice_date", "delivery_date", "due_date", "payment_terms",
                    "subtotal", "shipping", "vat", "vat_rate", "total",
                    F.col("li.sku").alias("sku"), F.col("li.description").alias("description"),
                    F.col("li.unit_of_measure").alias("unit_of_measure"),
                    F.col("li.quantity").alias("quantity"),
                    F.col("li.unit_price").alias("unit_cost"),
                    F.col("li.line_total").alias("line_cost"))
            .withColumn("line_no", F.row_number().over(
                Window.partitionBy("sha256", "file_name").orderBy("sku")) - 1))

    # ---- conformance: which lines fail the raw SKU join (the known BEI miss) ----
    cat = dp.select(F.col("product_id").alias("sku"), F.col("product_key").alias("product_key"),
                    F.col("supplier_name").alias("dp_supplier"))
    raw_j = (lines.select("sha256", "file_name", "verdict", "sku", "description", "unit_cost", "supplier_name")
             .join(cat, on="sku", how="left"))
    unmatched = raw_j.filter("product_key IS NULL")

    # ---- the SKU completion rule (M06 Cell 2, verbatim): name-prefix + exact
    #      carton-multiple price corroboration; must resolve to EXACTLY ONE
    #      candidate per line — divisibility alone is NOT unique, and if no
    #      candidate survives we fail LOUDLY. Never invent. ----
    cat_full = dp.select(F.col("product_id").alias("cand_sku"), F.col("product_name").alias("cand_name"),
                         F.col("cost_price").cast("decimal(18,2)").alias("cand_cost"), "product_key")
    _m = F.regexp_extract("description", r"Carton of (\d+)", 1)
    unm = (unmatched.select("sha256", "file_name", "verdict", "sku", "description", "unit_cost")
           .withColumn("carton_qty", F.when(F.length(_m) > 0, _m.cast("int"))))
    cand = (unm.join(cat_full,
                     on=(F.col("cand_sku").startswith(F.col("sku")))
                       & (F.col("cand_sku") != F.col("sku"))
                       & F.col("description").startswith(F.col("cand_name")),
                     how="inner")
            .filter(F.col("carton_qty").isNotNull()
                    & (F.col("cand_cost") * F.col("carton_qty") == F.col("unit_cost"))))
    cand_counts = (cand.groupBy("sha256", "file_name", "sku")
                   .agg(F.collect_set("cand_sku").alias("cands"), F.count("*").alias("n")))
    assert cand_counts.count() == unmatched.count(), (
        "every unmatched line must have completion candidates — never invent")
    assert cand_counts.filter("n != 1").count() == 0, (
        "corroboration must resolve to EXACTLY ONE candidate per line")
    completions = {r["sku"]: r["cands"][0] for r in cand_counts.collect()}

    # ---- build the fact (verbatim M06 Cell 3) ----
    comp = spark.createDataFrame(sorted(completions.items()), "sku_raw_tmp STRING, sku_new STRING")
    l2 = (lines
          .join(comp, lines["sku"] == comp["sku_raw_tmp"], "left")
          .withColumn("sku_raw", F.col("sku"))
          .withColumn("sku", F.coalesce(F.col("sku_new"), F.col("sku")))
          .withColumn("sku_completed", F.col("sku_new").isNotNull())
          .drop("sku_raw_tmp", "sku_new"))

    dps = dp.select(F.col("product_id").alias("sku"), F.col("product_key"))
    dds = dd.select(F.col("full_date").alias("invoice_date"), F.col("date_key"))
    enriched = l2.join(dps, on="sku", how="left").join(dds, on="invoice_date", how="left")

    acc = F.col("verdict") == "ACCEPT"
    fact = (enriched
        .select("sha256", "file_name",
                F.col("invoice_id").alias("supplier_invoice_id"),
                "supplier_name", "supplier_tin", "po_number",
                F.col("invoice_date").cast("date"),
                F.col("delivery_date").cast("date"),
                F.col("due_date").cast("date"),
                "payment_terms",
                F.col("line_no").cast("int"),
                "sku", "sku_raw", "sku_completed", "description", "unit_of_measure",
                F.col("quantity").cast("int"),
                F.when(acc, F.col("unit_cost")).cast("decimal(18,2)").alias("unit_cost"),
                F.when(acc, F.col("line_cost")).cast("decimal(18,2)").alias("line_cost"),
                F.when(acc, F.col("subtotal")).cast("decimal(18,2)").alias("invoice_subtotal"),
                F.when(acc, F.col("shipping")).cast("decimal(18,2)").alias("invoice_shipping"),
                F.when(acc, F.col("vat")).cast("decimal(18,2)").alias("invoice_vat"),
                F.col("vat_rate").cast("decimal(9,6)").alias("invoice_vat_rate"),
                F.when(acc, F.col("total")).cast("decimal(18,2)").alias("invoice_total"),
                "verdict",
                F.when(~acc, F.concat_ws("; ", "rejection_reasons")).alias("rejection_reasons"),
                F.col("product_key").cast("string"),
                F.col("date_key").cast("string"),
                F.current_timestamp().alias("gold_load_timestamp"),
                F.lit("silver.slv_supplier_invoices + silver.slv_supplier_invoice_validation joined on (sha256, file_name)").alias("gold_source_layer"))
        .select(*[c[0] for c in CONTRACT]))

    def q(s):
        return s.replace("'", "''")

    ddl_cols = ",\n  ".join(f"`{n}` {t} COMMENT '{q(c)}'" for n, t, c in CONTRACT)
    spark.sql(f"CREATE OR REPLACE TABLE {gold_fact} (\n  {ddl_cols}\n)\nCOMMENT '{q(FACT_COMMENT)}'")
    fact.write.mode("append").insertInto(cfg["gold_fact"])

    # ---- post-write asserts (fresh catalog read; structural only — the
    #      50-doc census numbers live in the notebooks) ----
    f = spark.table(cfg["gold_fact"])
    n_all = f.count()
    assert f.select("sha256", "file_name", "line_no").distinct().count() == n_all, "grain: one row per invoice line"

    money_cols = ["unit_cost", "line_cost", "invoice_subtotal", "invoice_shipping", "invoice_vat", "invoice_total"]
    for m in money_cols:
        assert f.filter("verdict = 'REJECT' AND " + m + " IS NOT NULL").count() == 0, m + " must be NULL on REJECT rows"
        assert f.filter("verdict = 'ACCEPT' AND " + m + " IS NULL").count() == 0, m + " must be populated on ACCEPT rows"

    assert f.filter("product_key IS NULL").count() == 0, "post-completion product join must be complete"
    assert f.filter("date_key IS NULL").count() == 0, "date join must be complete"

    done = {(r["sku_raw"], r["sku"]) for r in f.filter("sku_completed").select("sku_raw", "sku").distinct().collect()}
    assert done == set(completions.items()), "completion mapping " + str(done) + " != rulebook " + str(completions)

    assert f.filter("verdict = 'REJECT' AND (rejection_reasons IS NULL OR rejection_reasons = '')").count() == 0, "every reject carries reasons"
    assert f.filter("verdict = 'ACCEPT' AND rejection_reasons IS NOT NULL").count() == 0, "accepts carry no rejection reasons"

    src_vr_nulls = lines.filter("vat_rate IS NULL").count()
    assert f.filter("invoice_vat_rate IS NULL").count() == src_vr_nulls, "vat_rate cast silently nulled values"

    fact_spend = f.filter("verdict = 'ACCEPT'").agg(F.sum("line_cost")).head()[0]
    src_spend = lines.filter("verdict = 'ACCEPT'").agg(F.sum(F.col("line_cost").cast("decimal(18,2)"))).head()[0]
    assert fact_spend == src_spend, "spend mismatch: fact " + str(fact_spend) + " vs silver " + str(src_spend)

    missing = [fld.name for fld in f.schema.fields if not (fld.metadata or {}).get("comment")]
    assert not missing, "uncommented columns: " + str(missing)

    return {"fact_rows": n_all,
            "accept_rows": f.filter("verdict = 'ACCEPT'").count(),
            "reject_rows": f.filter("verdict = 'REJECT'").count(),
            "spend_accept": float(fact_spend) if fact_spend is not None else None}


# ---------------------------------------------------------------------------
# ORCHESTRATION + PROBE
# ---------------------------------------------------------------------------
def run_all():
    """The whole chain in dependency order: parse -> extract -> validate -> gold.

    On a no-new-invoice night this parses 0, extracts 0 (0 AI tokens),
    re-merges verdicts (idempotent), and rebuilds the gold fact — cheap Spark
    only. Returns a summary dict; 'ai_documents_paid' is the cost line.
    """
    n_parsed = parse_incremental()
    n_extracted = extract_incremental()
    validation = validate_all()
    gold = build_gold_fact()
    return {"n_new_parsed": n_parsed,
            "n_new_extracted": n_extracted,
            "ai_documents_paid": n_parsed + n_extracted,
            "validation": validation,
            "gold_fact": gold}


def status():
    """Read-only probe (zero AI, zero writes): backlogs, verdicts, gold census.

    The M07 Cell 2 compatibility audit, packaged as a reusable health check:
    parse backlog = volume PDFs never parsed; extract backlog = bronze
    fingerprints not yet in silver (the AI-cost gate).
    """
    cfg = EXTRACT_CORE_CONFIG
    spark = _spark()
    volume_path = cfg["volume_path"]
    s = {"module_version": __version__}

    names = {r["file_name"] for r in spark.sql(
        f"SELECT url_decode(_metadata.file_name) AS file_name "
        f"FROM READ_FILES('{volume_path}/', format => 'binaryFile')").collect()}
    s["volume_pdfs"] = len(names)

    if spark.catalog.tableExists(cfg["bronze_table"]):
        bronze = spark.table(cfg["bronze_table"])
        s["bronze_rows"] = bronze.count()
        s["parse_backlog"] = len(names - {r["file_name"] for r in bronze.select("file_name").collect()})
    else:
        s["bronze_rows"] = 0
        s["parse_backlog"] = s["volume_pdfs"]

    if spark.catalog.tableExists(cfg["silver_table"]):
        silver = spark.table(cfg["silver_table"])
        s["silver_rows"] = silver.count()
        if s["bronze_rows"]:
            s["extract_backlog"] = (bronze.select("file_name", "sha256")
                .join(silver.select("file_name", "sha256"),
                      on=["file_name", "sha256"], how="left_anti").count())
        else:
            s["extract_backlog"] = 0
    else:
        s["silver_rows"] = 0
        s["extract_backlog"] = 0

    if spark.catalog.tableExists(cfg["validation_table"]):
        vt = spark.table(cfg["validation_table"])
        s["verdicts"] = {r["verdict"]: r["n"] for r in vt.groupBy("verdict").agg(F.count("*").alias("n")).collect()}
        if s["silver_rows"]:
            s["unvalidated"] = (silver.select("sha256", "file_name")
                                 .join(vt.select("sha256", "file_name"),
                                       on=["sha256", "file_name"], how="left_anti").count())
        else:
            s["unvalidated"] = 0
    else:
        s["verdicts"] = {}
        s["unvalidated"] = s["silver_rows"]

    s["gold_fact_rows"] = (spark.table(cfg["gold_fact"]).count()
                           if spark.catalog.tableExists(cfg["gold_fact"]) else 0)
    return s
