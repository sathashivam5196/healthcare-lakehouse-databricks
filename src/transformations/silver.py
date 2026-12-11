"""Silver layer for Databricks (PySpark): standardise, DQ, SCD Type 2.

Bronze stores each raw NDJSON line as the STRING column ``_raw_payload``
(see ``bronze.py``), so the ``flatten_*`` functions parse that string here
with ``from_json`` against an explicit DDL schema. An explicit schema (not
schema inference) is what lets a 0-row batch still produce the full Silver
output schema -- downstream ``saveAsTable`` / Gold reads then never hit a
NULL/stale type or a missing-column ``AnalysisException``. As a fallback,
already-parsed frames (e.g. straight from ``spark.read.json``) are accepted
and read by field name, and a column-less empty frame yields a correctly
typed 0-row Silver frame.

DQ routing mirrors ``src.quality.dq_checks`` (local engine): rows failing an
error rule go to ``silver.silver_quarantine`` with rule names, metrics go to
``ops.ops_dq_results``. Hospitals use SCD Type 2 via ``MERGE INTO`` on a
tracked-column hash -- changed hospitals close the prior version
(``valid_to`` = day before the new version) and insert a new current row.

Payload key shapes (both must parse -- see the ``*_SCHEMA_DDL`` below):
the Databricks client uploads ``model_dump(by_alias=True, mode="json")``
output, and Pydantic serializes by *field name* (``validation_alias`` is
not a serialization alias), so live Bronze lines carry snake_case keys
(``safety_report_id``, ``receive_date``, ``seriousness_death``,
``initiation_date``, ``facility_id`` ...) while raw openFDA/CMS lines
carry API keys (``safetyreportid``, ``receivedate``, ``Facility ID`` ...).
Every field below therefore ``COALESCE``s all of its key variants, and
``drug_name`` additionally falls back to ``patient.drug[0].medicinalproduct``
(the ``drug_name``/``reaction_names``/``patient_sex`` properties on
``AdverseEventRaw`` are not serialized at all).

ANSI mode (Databricks Serverless sets ``spark.sql.ansi.enabled=true``):
strict date parsing raises ``CANNOT_PARSE_TIMESTAMP`` on a format mismatch
(e.g. an ISO ``2026-12-02`` value parsed as compact ``yyyyMMdd``), and a
strict string-to-number cast raises on non-numeric input. All date parsing
here therefore goes through the ``try_to_date`` helper below (ISO *or*
compact format, NULL on anything malformed so the row is quarantined
instead of crashing the job) and all raw string-to-number conversions go
through ``try_cast``.
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

TRACKED_HOSPITAL_COLS = (
    "facility_name", "address", "city", "state", "zip_code", "county",
    "hospital_type", "hospital_owner", "emergency_service", "overall_rating",
)

# ``from_json`` schemas (DDL form). openFDA/CMS payloads are schemaless JSON;
# every scalar is read as STRING here and cast/standardised in the selects
# below, mirroring the pydantic models in ``src.ingestion.schemas``.
#
# Each struct carries BOTH key spellings of every field: the raw API keys
# (``safetyreportid``, ``receivedate``, ``recall_initiation_date``,
# ``Facility ID`` ...) and the snake_case keys ``model_dump`` actually
# serializes (``safety_report_id``, ``receive_date``,
# ``initiation_date``, ``facility_id`` ...). Case-only variants
# (``address``/``Address`` etc.) share one DDL field -- Spark field
# resolution is case-insensitive -- while the selects still coalesce both
# spellings so the JSON key is matched either way. ``drug_name`` is a
# read-only @property on ``AdverseEventRaw`` and is never serialized; the
# real payload nests it at ``patient.drug[0].medicinalproduct`` (kept as
# the fallback below alongside top-level ``drug_name`` / ``drugs[0]``).
ADVERSE_EVENT_SCHEMA_DDL = (
    "struct<safetyreportid string, safety_report_id string, "
    "receivedate string, receive_date string, "
    "transmissiondate string, transmission_date_raw string, "
    "transmission_date string, event_date string, serious string, "
    "seriousnessdeath string, seriousness_death string, "
    "reporter_country string, reportercountry string, patient_sex string, "
    "drug_name string, drugs array<string>, "
    "reactions array<string>, reaction_names array<string>, "
    "primary_reaction string, "
    "primarysource struct<reportercountry string, reporter_country string>, "
    "patient struct<patientsex string, patient_sex string, "
    "reaction array<struct<reactionmeddrapt string, reaction_name string, "
    "name string>>, "
    "drug array<struct<medicinalproduct string, drug_name string, "
    "name string>>>>"
)
DRUG_RECALL_SCHEMA_DDL = (
    "struct<recall_number string, recallnumber string, report_date string, "
    "event_date string, recall_initiation_date string, initiation_date string, "
    "termination_date string, classification string, status string, "
    "recalling_firm string, product_description string, "
    "reason_for_recall string, state string, city string, "
    "distribution_pattern string, product_type string, "
    "voluntary_mandated string>"
)
HOSPITAL_SCHEMA_DDL = (
    "struct<`Facility ID` string, facility_id string, FacilityId string, "
    "`Facility Name` string, facility_name string, FacilityName string, "
    "Address string, City string, State string, "
    "`ZIP Code` string, zip_code string, ZipCode string, "
    "`County/Parish` string, county string, "
    "`Hospital Type` string, hospital_type string, "
    "`Hospital Ownership` string, hospital_owner string, "
    "`Emergency Services` string, emergency_service string, "
    "`Hospital overall rating` string, overall_rating string>"
)

# (column, Spark type) of each ``flatten_*`` output -- used to build a typed
# 0-row frame from a column-less empty input, and mirrored by ``silver_ddl``.
_ADVERSE_OUTPUT = (
    ("safety_report_id", "string"), ("event_date", "date"),
    ("drug_name", "string"), ("reactions", "array<string>"),
    ("primary_reaction", "string"), ("is_serious", "boolean"),
    ("seriousness_death", "boolean"), ("patient_sex", "string"),
    ("reporter_country", "string"),
)
_RECALL_OUTPUT = (
    ("recall_number", "string"), ("event_date", "date"),
    ("initiation_date", "date"), ("classification", "string"),
    ("status", "string"), ("recalling_firm", "string"),
    ("product_description", "string"), ("reason_for_recall", "string"),
    ("state", "string"), ("city", "string"),
    ("distribution_pattern", "string"), ("product_type", "string"),
    ("voluntary_mandated", "string"),
)
_HOSPITAL_OUTPUT = (
    ("facility_id", "string"), ("facility_name", "string"),
    ("address", "string"), ("city", "string"), ("state", "string"),
    ("zip_code", "string"), ("county", "string"),
    ("hospital_type", "string"), ("hospital_owner", "string"),
    ("emergency_service", "string"), ("overall_rating", "int"),
)

# Bronze audit columns optionally carried through ``flatten_*`` (when
# ``preserve_audit=True``) so the cumulative rebuild can deduplicate by
# natural key on the latest ``_ingested_at`` and scope quarantine/metrics
# to the current batch. The default flatten output (no audit) is unchanged.
AUDIT_COLUMNS = ("_batch_id", "_ingested_at")

# Recall classifications accepted by the local DuckDB DQ engine
# (``src.quality.dq_checks.validate_recall``): the three FDA classes plus
# the legitimate interim "Not Yet Classified" enforcement value. Blank /
# NULL also passes locally (no classification asserted), so Spark parity
# keeps the same set rather than rejecting interim feed rows.
VALID_RECALL_CLASSIFICATIONS = (
    "Class I", "Class II", "Class III", "Not Yet Classified",
)


# --------------------------------------------------------------------------- #
# Spark DQ parity with ``src.quality.dq_checks`` (local DuckDB engine)
# --------------------------------------------------------------------------- #
# Rule names below are exactly the local validator names, so a row
# quarantined on Databricks carries the same ``failed_rules`` string a
# local run would record. ``ae_bad_serious_flag`` is the one local rule
# not reproduced: ``flatten_adverse`` already coerces malformed serious
# flags to FALSE (ANSI-safe) and the local standardiser drops the raw
# ``serious`` string before validation, so it can never fire there either.
# ``hospital_bad_rating`` is likewise defence-in-depth: ``flatten_hospitals``
# already maps out-of-domain ratings (e.g. "Not Available", "9") to NULL,
# which both engines treat as valid, so the check only fires if a future
# flatten change lets a raw out-of-range int through.


def _is_blank(col_name: str):
    """Column is NULL or a whitespace-only/empty string (local ``_blank``)."""
    from pyspark.sql import functions as F

    col = F.col(col_name)
    return col.isNull() | (F.length(F.trim(col)) == 0)


def _concat_failed_rules(*rule_conditions):
    """``concat_ws(',', when(cond, 'rule'), ...)`` -- NULLs are skipped."""
    from pyspark.sql import functions as F

    return F.concat_ws(
        ",", *[F.when(cond, F.lit(rule)) for cond, rule in rule_conditions])


def adverse_failed_rules(today: date | None = None):
    """Failed-rule expression for flattened adverse events (local parity)."""
    from pyspark.sql import functions as F

    today = today or date.today()
    return _concat_failed_rules(
        (_is_blank("safety_report_id"), "ae_missing_safety_report_id"),
        (F.col("event_date").isNull(), "ae_missing_or_bad_event_date"),
        (F.col("event_date") > F.lit(today), "ae_future_event_date"),
        (_is_blank("drug_name"), "ae_missing_drug_name"),
        (F.col("reactions").isNull() | (F.size(F.col("reactions")) == 0),
         "ae_missing_reaction"),
    )


def recall_failed_rules(today: date | None = None):
    """Failed-rule expression for flattened recalls (local parity)."""
    from pyspark.sql import functions as F

    today = today or date.today()
    trimmed_classification = F.trim(F.col("classification"))
    bad_classification = (
        F.col("classification").isNotNull()
        & (F.length(trimmed_classification) > 0)
        & (trimmed_classification.isin(*VALID_RECALL_CLASSIFICATIONS) == False)  # noqa: E712
    )
    return _concat_failed_rules(
        (_is_blank("recall_number"), "recall_missing_recall_number"),
        (F.col("event_date").isNull(), "recall_missing_or_bad_event_date"),
        (F.col("event_date") > F.lit(today), "recall_future_event_date"),
        (_is_blank("product_description"), "recall_missing_product_description"),
        (bad_classification, "recall_bad_classification"),
    )


def hospital_failed_rules():
    """Failed-rule expression for flattened hospitals (local parity)."""
    from pyspark.sql import functions as F

    return _concat_failed_rules(
        (_is_blank("facility_id"), "hospital_missing_facility_id"),
        (_is_blank("facility_name"), "hospital_missing_facility_name"),
        (F.col("state").isNull() | (F.length(F.trim(F.col("state"))) != 2),
         "hospital_bad_state"),
        (F.col("overall_rating").isNotNull()
         & (F.col("overall_rating").isin(1, 2, 3, 4, 5) == False),  # noqa: E712
         "hospital_bad_rating"),
    )


def split_valid_invalid(df: DataFrame, failed_rules_expr):
    """Split ``df`` into (valid, invalid) on the failed-rules expression.

    Adds a ``_failed_rules`` STRING column (comma-joined explicit rule
    names, or ''/NULL when clean), drops it from the valid frame, and
    keeps it on the invalid frame for ``silver_quarantine.failed_rules``.
    """
    from pyspark.sql import functions as F

    annotated = df.withColumn("_failed_rules", failed_rules_expr)
    rules = F.col("_failed_rules")
    valid = annotated.filter(rules.isNull() | (rules == "")).drop("_failed_rules")
    invalid = annotated.filter(rules.isNotNull() & (rules != ""))
    return valid, invalid


def deduplicate_latest(
    df: DataFrame, key_col: str, order_col: str = "_ingested_at",
) -> DataFrame:
    """One row per ``key_col``: latest ``order_col`` wins (cumulative dedup).

    Ties on ``order_col`` break on ``_batch_id`` descending when that
    column is present (real ingestion timestamps differ per run; the
    batch id is ``databricks-<date>`` so lexicographic order is
    chronological). Frames without the order column fall back to a plain
    ``dropDuplicates`` on the key.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if key_col not in getattr(df, "columns", []):
        return df
    if order_col not in df.columns and "_batch_id" not in df.columns:
        return df.dropDuplicates([key_col])
    order_cols = []
    if order_col in df.columns:
        order_cols.append(F.col(order_col).desc())
    if "_batch_id" in df.columns:
        order_cols.append(F.col("_batch_id").desc())
    window = Window.partitionBy(F.col(key_col)).orderBy(*order_cols)
    return (
        df.withColumn("_dq_rn", F.row_number().over(window))
        .filter(F.col("_dq_rn") == 1)
        .drop("_dq_rn")
    )


def _column_sql(col_expr) -> str:
    """SQL text for ``col_expr``, for use inside ``F.expr(...)`` helpers.

    The ``flatten_*`` functions materialise parsed fields under simple
    STRING column names and pass those names (preferred). A PySpark Column
    is also accepted: Spark 4 / Databricks expose ``Column.sql()``; simple
    ``col`` / string-cast nodes (the shape test fakes produce, e.g.
    ``txt(F.col(...))``) are unwrapped to their inner reference.
    """
    if isinstance(col_expr, str):
        return col_expr.strip()
    sql_method = getattr(col_expr, "sql", None)
    if callable(sql_method):
        for kwargs in ({}, {"dialect": "spark"}):
            try:
                rendered = sql_method(**kwargs)
            except Exception:  # older Spark Columns may not support sql()
                continue
            if isinstance(rendered, str) and rendered.strip():
                return rendered.strip()
    op = getattr(col_expr, "_op", None)
    args = getattr(col_expr, "_args", ()) or ()
    if op == "col" and args:
        return str(args[0])
    if op in ("cast", "trim", "upper", "lower") and args:
        return _column_sql(args[0])
    if op == "getitem" and len(args) >= 2:
        return f"{_column_sql(args[0])}.{args[1]}"
    raise TypeError(
        f"cannot render SQL for column expression {col_expr!r}; "
        "pass a column name string instead"
    )


def _ansi_safe_date(col_expr, fmt=None):
    """ANSI-safe date parse accepting ISO and compact formats.

    ``col_expr`` is SQL text for a STRING column (a simple materialised
    column name in ``flatten_*`` below). The ISO format is tried first,
    then compact ``yyyyMMdd``; anything else (including NULL/empty) yields
    NULL via ``try_to_date``, so malformed dates are routed to
    ``silver_quarantine`` instead of failing the whole job under ANSI mode.
    ``fmt`` is accepted for call-site compatibility with the old strict
    parser signature and ignored -- both formats are always tried.
    """
    from pyspark.sql import functions as F

    del fmt
    col_expr = _column_sql(col_expr)
    return F.coalesce(
        F.expr(f"try_to_date({col_expr}, 'yyyy-MM-dd')"),
        F.expr(f"try_to_date({col_expr}, 'yyyyMMdd')"),
    )


# Public aliases for the same helper.
ansi_safe_date = _ansi_safe_date
try_to_date = _ansi_safe_date


def _try_cast(col_expr, dtype):
    """ANSI-safe cast via SQL ``try_cast``: invalid input becomes NULL."""
    from pyspark.sql import functions as F

    col_expr = _column_sql(col_expr)
    dtype_sql = str(dtype).strip().upper()
    dtype_sql = {
        "LONG": "BIGINT", "INTEGER": "INT", "BOOL": "BOOLEAN",
    }.get(dtype_sql, dtype_sql)
    return F.expr(f"try_cast({col_expr} AS {dtype_sql})")


try_cast = _try_cast


def _try_cast_int(col_expr):
    """``try_cast(... AS INT)`` -- NULL (not an ANSI error) on bad input."""
    return _try_cast(col_expr, "INT")


def _try_cast_double(col_expr):
    """``try_cast(... AS DOUBLE)`` -- NULL (not an ANSI error) on bad input."""
    return _try_cast(col_expr, "DOUBLE")


def _empty_output(df: DataFrame, specs) -> DataFrame:
    """0-row frame with the Silver output schema from an empty input.

    Casting a NULL literal is ANSI-safe (NULL converts to any type without
    error), unlike casting raw STRING data -- which is why the flatten
    functions use ``try_cast``/``try_to_date`` for real payload values and
    only STRING casts (also ANSI-safe for scalars) via ``txt``.
    """
    from pyspark.sql import functions as F

    return df.select(*[F.lit(None).cast(dtype).alias(name) for name, dtype in specs])


def _parsed_struct(df: DataFrame, schema_ddl: str):
    """``from_json(_raw_payload)`` column, or None for parsed input frames."""
    from pyspark.sql import functions as F

    if "_raw_payload" in df.columns:
        return F.from_json(F.col("_raw_payload"), schema_ddl)
    return None


def _quoted(name: str) -> str:
    """Backtick-quote ``name`` when it is not a bare identifier (CMS keys)."""
    if name and all(ch.isalnum() or ch == "_" for ch in name):
        return name
    return f"`{name}`"


def _coalesce_fields(cols):
    """``F.coalesce`` over 1+ candidate columns (a single one stays bare)."""
    from pyspark.sql import functions as F

    if len(cols) == 1:
        return cols[0]
    return F.coalesce(*cols)


def _field_any(df: DataFrame, parsed, *names: str):
    """First non-null of ``names`` -- the snake_case/raw key variants.

    ``parsed`` path (``from_json``): every name is a field of the DDL
    schema above, so coalescing them is always resolvable. Legacy path
    (already-parsed frames): only names actually present in ``df.columns``
    are referenced (an absent candidate becomes a NULL string literal), so
    either the raw-API frame or the Pydantic-serialized frame resolves.
    """
    from pyspark.sql import functions as F

    if parsed is not None:
        return _coalesce_fields([parsed[name] for name in names])
    present = [name for name in names if name in df.columns]
    if not present:
        return F.lit(None).cast("string")
    return _coalesce_fields([F.col(_quoted(name)) for name in present])


def _struct_field_names(df: DataFrame, struct_name: str) -> set[str] | None:
    """Sub-field names of struct column ``struct_name``, or None if unknown.

    None means "schema carries no sub-field metadata" (e.g. the fake Spark
    in tests): callers then reference every candidate, and missing keys
    simply coalesce to NULL. A real Spark schema lets legacy frames
    reference only the sub-fields they actually have.
    """
    fields = getattr(getattr(df, "schema", None), "fields", None)
    if not fields:
        return None
    for field in fields:
        if getattr(field, "name", None) != struct_name:
            continue
        sub = getattr(getattr(field, "dataType", None), "fields", None)
        if not sub:
            return None
        return {getattr(f, "name", "") for f in sub}
    return None


def _nested_field_any(df: DataFrame, parsed, struct_name: str, *field_names: str):
    """First non-null of ``struct_name.field`` over the key variants."""
    from pyspark.sql import functions as F

    if parsed is not None:
        struct = parsed[struct_name]
        return _coalesce_fields([struct[name] for name in field_names])
    if struct_name not in df.columns:
        return F.lit(None).cast("string")
    known = _struct_field_names(df, struct_name)
    candidates = [name for name in field_names
                  if known is None or name in known
                  or name.lower() in {k.lower() for k in known}]
    if not candidates:
        return F.lit(None).cast("string")
    return _coalesce_fields(
        [F.col(f"{_quoted(struct_name)}.{_quoted(name)}") for name in candidates])


def flatten_adverse(df: DataFrame, preserve_audit: bool = False) -> DataFrame:
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None):
        return _empty_output(df, _ADVERSE_OUTPUT)
    audit_cols = [c for c in AUDIT_COLUMNS if preserve_audit and c in df.columns]
    parsed = _parsed_struct(df, ADVERSE_EVENT_SCHEMA_DDL)

    def txt(expr):
        return expr.cast("string")

    def reaction_name(item):
        return F.coalesce(txt(item["reactionmeddrapt"]),
                          txt(item["reaction_name"]), txt(item["name"]))

    # Key variants per field (Pydantic snake_case first -- that is what
    # ``model_dump`` serializes -- then the raw openFDA keys). ``drug_name``
    # is a @property on ``AdverseEventRaw`` and never serialized, so its
    # candidates are the top-level spellings if a producer adds them, else
    # the nested ``patient.drug[0].medicinalproduct`` the dump preserves.
    # ``element_at`` (not ``arr[0]``) is null-safe on empty/missing arrays
    # under ANSI mode; ``from_json`` of a malformed line yields a null
    # struct whose fields are all null, so bad rows flow to DQ quarantine.
    if parsed is not None:
        patient = parsed["patient"]
        drug_elem = F.element_at(patient["drug"], 1)
        reaction_arr = patient["reaction"]
        drug_name = F.coalesce(
            txt(parsed["drug_name"]),
            txt(drug_elem["medicinalproduct"]),
            txt(drug_elem["drug_name"]),
            txt(drug_elem["name"]),
            txt(F.element_at(parsed["drugs"], 1)),
        )
        reactions = F.coalesce(
            F.transform(reaction_arr,
                        lambda r: F.upper(reaction_name(r))),
            parsed["reactions"], parsed["reaction_names"],
        )
        primary_reaction = F.coalesce(
            txt(parsed["primary_reaction"]),
            F.upper(reaction_name(F.element_at(reaction_arr, 1))),
        )
    else:
        # Legacy parsed frames: reference only columns the frame carries
        # (raw-API shape or Pydantic-serialized shape); absent candidates
        # coalesce to NULL instead of raising an AnalysisException.
        drug_candidates = []
        if "drug_name" in df.columns:
            drug_candidates.append(txt(F.col("drug_name")))
        if "drugs" in df.columns:
            drug_candidates.append(txt(F.element_at(F.col("drugs"), 1)))
        reactions_candidates = []
        if "reactions" in df.columns:
            reactions_candidates.append(F.col("reactions"))
        if "reaction_names" in df.columns:
            reactions_candidates.append(F.col("reaction_names"))
        primary_candidates = []
        if "primary_reaction" in df.columns:
            primary_candidates.append(txt(F.col("primary_reaction")))
        if "patient" in df.columns:
            drug_candidates.append(
                txt(F.element_at(F.col("patient.drug"), 1)["medicinalproduct"]))
            reactions_candidates.append(F.transform(
                F.col("patient.reaction"),
                lambda r: F.upper(txt(r["reactionmeddrapt"]))))
            primary_candidates.append(F.upper(txt(
                F.element_at(F.col("patient.reaction"), 1)["reactionmeddrapt"])))
        drug_name = _coalesce_fields(drug_candidates) if drug_candidates \
            else F.lit(None).cast("string")
        reactions = _coalesce_fields(reactions_candidates) \
            if reactions_candidates else F.lit(None)
        primary_reaction = _coalesce_fields(primary_candidates) \
            if primary_candidates else F.lit(None).cast("string")
    patient_sex = F.coalesce(
        _field_any(df, parsed, "patient_sex"),
        _nested_field_any(df, parsed, "patient", "patientsex", "patient_sex"),
    )
    # ``reporter_country`` serializes as NULL (nothing populates the field
    # from ``primarysource.reportercountry``); COALESCE falls through to
    # the nested raw key, which is where the value actually lives.
    reporter_country = F.coalesce(
        _field_any(df, parsed, "reporter_country", "reportercountry"),
        _nested_field_any(df, parsed, "primarysource",
                          "reportercountry", "reporter_country"),
    )
    # Stage 1 materialises the raw STRING date/flag fields under simple
    # names: the ANSI-safe helpers below build ``F.expr`` SQL text, which
    # needs a plain column reference rather than a ``from_json`` field access.
    staged = df.select(
        txt(_field_any(df, parsed, "safety_report_id", "safetyreportid"))
        .alias("safety_report_id"),
        txt(_field_any(df, parsed, "receive_date", "receivedate",
                       "transmission_date_raw", "transmissiondate",
                       "transmission_date", "event_date"))
        .alias("_event_date_str"),
        txt(_field_any(df, parsed, "serious")).alias("_serious_str"),
        txt(_field_any(df, parsed, "seriousness_death", "seriousnessdeath"))
        .alias("_seriousness_death_str"),
        F.upper(txt(drug_name)).alias("drug_name"),
        reactions.alias("reactions"),
        F.upper(txt(primary_reaction)).alias("_primary_reaction_str"),
        txt(patient_sex).alias("patient_sex"),
        txt(reporter_country).alias("reporter_country"),
        *[F.col(c) for c in audit_cols],
    )
    # Stage 2: ANSI-safe conversions. ``try_to_date`` accepts ISO and
    # compact dates and yields NULL for malformed ones (quarantine);
    # ``try_cast`` does the same for the numeric serious flags, coalesced
    # to FALSE so a malformed flag stays a non-serious/quarantined row
    # rather than a NULL boolean under ANSI semantics.
    return staged.select(
        F.col("safety_report_id"),
        _ansi_safe_date("_event_date_str").alias("event_date"),
        F.col("drug_name"),
        F.col("reactions"),
        F.coalesce(F.col("_primary_reaction_str"),
                   F.element_at(F.col("reactions"), 1))
        .alias("primary_reaction"),
        F.coalesce(_try_cast_int("_serious_str").isin(1, 2), F.lit(False))
        .alias("is_serious"),
        F.coalesce(_try_cast_int("_seriousness_death_str") == 1, F.lit(False))
        .alias("seriousness_death"),
        F.col("patient_sex"),
        F.col("reporter_country"),
        *[F.col(c) for c in audit_cols],
    )


def flatten_recalls(df: DataFrame, preserve_audit: bool = False) -> DataFrame:
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None):
        return _empty_output(df, _RECALL_OUTPUT)
    audit_cols = [c for c in AUDIT_COLUMNS if preserve_audit and c in df.columns]
    parsed = _parsed_struct(df, DRUG_RECALL_SCHEMA_DDL)

    def txt(expr):
        return expr.cast("string")

    def any_field(*names):
        return _field_any(df, parsed, *names)

    # Two stages for the same reason as ``flatten_adverse``: materialise
    # the raw STRING dates under simple names, then parse them with the
    # ANSI-safe ``try_to_date`` helper (ISO or compact; NULL if malformed).
    # This is the reported Serverless crash: an ISO ``report_date`` such
    # as ``2026-12-02`` no longer raises CANNOT_PARSE_TIMESTAMP. Dates are
    # coalesced across spellings: ``report_date`` is identical in both
    # shapes, but the initiation date serializes as ``initiation_date``
    # (field name) while the raw API sends ``recall_initiation_date``.
    staged = df.select(
        txt(any_field("recall_number", "recallnumber")).alias("recall_number"),
        txt(any_field("report_date", "event_date")).alias("_event_date_str"),
        txt(any_field("initiation_date", "recall_initiation_date"))
        .alias("_initiation_date_str"),
        txt(any_field("classification")).alias("classification"),
        txt(any_field("status")).alias("status"),
        txt(any_field("recalling_firm")).alias("recalling_firm"),
        txt(any_field("product_description")).alias("product_description"),
        txt(any_field("reason_for_recall")).alias("reason_for_recall"),
        F.upper(txt(any_field("state"))).alias("state"),
        txt(any_field("city")).alias("city"),
        txt(any_field("distribution_pattern")).alias("distribution_pattern"),
        txt(any_field("product_type")).alias("product_type"),
        txt(any_field("voluntary_mandated")).alias("voluntary_mandated"),
        *[F.col(c) for c in audit_cols],
    )
    return staged.select(
        F.col("recall_number"),
        _ansi_safe_date("_event_date_str").alias("event_date"),
        _ansi_safe_date("_initiation_date_str").alias("initiation_date"),
        F.col("classification"),
        F.col("status"),
        F.col("recalling_firm"),
        F.col("product_description"),
        F.col("reason_for_recall"),
        F.col("state"),
        F.col("city"),
        F.col("distribution_pattern"),
        F.col("product_type"),
        F.col("voluntary_mandated"),
        *[F.col(c) for c in audit_cols],
    )


def flatten_hospitals(df: DataFrame, preserve_audit: bool = False) -> DataFrame:
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None):
        return _empty_output(df, _HOSPITAL_OUTPUT)
    audit_cols = [c for c in AUDIT_COLUMNS if preserve_audit and c in df.columns]
    parsed = _parsed_struct(df, HOSPITAL_SCHEMA_DDL)

    def txt(expr):
        return expr.cast("string")

    def any_field(*names):
        return _field_any(df, parsed, *names)

    # Hospitals carry no date field; the ANSI risk here is the numeric
    # star rating. Stage 1 materialises it as a simple STRING column, then
    # ``try_cast`` converts it (NULL for "Not Available"/malformed values
    # instead of an ANSI cast error). The 1-5 ``when`` guard preserves the
    # CMS rating domain exactly as before. Every field coalesces the
    # Pydantic snake_case key (``facility_id`` -- what ``model_dump``
    # emits) with the CMS datastore/CSV display key (``Facility ID``).
    staged = df.select(
        txt(any_field("facility_id", "Facility ID", "FacilityId"))
        .alias("facility_id"),
        txt(any_field("facility_name", "Facility Name", "FacilityName"))
        .alias("facility_name"),
        txt(any_field("address", "Address")).alias("address"),
        txt(any_field("city", "City")).alias("city"),
        F.upper(txt(any_field("state", "State"))).alias("state"),
        txt(any_field("zip_code", "ZIP Code", "ZipCode")).alias("zip_code"),
        txt(any_field("county", "County/Parish", "County")).alias("county"),
        txt(any_field("hospital_type", "Hospital Type")).alias("hospital_type"),
        txt(any_field("hospital_owner", "Hospital Ownership"))
        .alias("hospital_owner"),
        txt(any_field("emergency_service", "Emergency Services"))
        .alias("emergency_service"),
        txt(any_field("overall_rating", "Hospital overall rating"))
        .alias("_rating_str"),
        *[F.col(c) for c in audit_cols],
    )
    return staged.select(
        F.col("facility_id"),
        F.col("facility_name"),
        F.col("address"),
        F.col("city"),
        F.col("state"),
        F.col("zip_code"),
        F.col("county"),
        F.col("hospital_type"),
        F.col("hospital_owner"),
        F.col("emergency_service"),
        F.when(F.col("_rating_str").isin("1", "2", "3", "4", "5"),
               _try_cast_int("_rating_str"))
        .alias("overall_rating"),
        *[F.col(c) for c in audit_cols],
    )


def scd2_merge_sql(
    catalog: str, batch_date: str, source_table: str | None = None
) -> list[str]:
    """MERGE INTO statements for SCD2 (run in order: close changed, insert new).

    The default source is the staging table, which -- unlike
    ``silver_hospitals`` -- still carries the ``row_hash`` column both
    statements compare/insert. Pass ``source_table`` to merge from a
    different staging relation with the same columns.
    """
    target = f"{catalog}.silver.silver_hospitals_scd2"
    source = source_table or f"{catalog}.silver.silver_hospitals_staging"
    hash_note = (
        "-- row_hash maintained by the job: sha256 of tracked columns "
        f"{TRACKED_HOSPITAL_COLS} (see databricks_main._hospital_row_hash)"
    )
    return [
        hash_note,
        f"""
        MERGE INTO {target} t
        USING {source} s
          ON t.facility_id = s.facility_id AND t.is_current = TRUE
        WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
          t.valid_to = DATE('{batch_date}') - INTERVAL 1 DAY,
          t.is_current = FALSE
        """,
        f"""
        MERGE INTO {target} t
        USING {source} s
          ON t.facility_id = s.facility_id AND t.is_current = TRUE
        WHEN NOT MATCHED THEN INSERT (
          facility_id, facility_name, address, city, state, zip_code, county,
          hospital_type, hospital_owner, emergency_service, overall_rating,
          row_hash, valid_from, valid_to, is_current)
        VALUES (
          s.facility_id, s.facility_name, s.address, s.city, s.state, s.zip_code,
          s.county, s.hospital_type, s.hospital_owner, s.emergency_service,
          s.overall_rating, s.row_hash, DATE('{batch_date}'), NULL, TRUE)
        """,
    ]


def silver_ddl(catalog: str) -> list[str]:
    s = f"{catalog}.silver"
    return [
        f"CREATE SCHEMA IF NOT EXISTS {s}",
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.ops",
        # Silver tables are created up front with their exact output schema
        # so a 0-row batch (e.g. hospitals after a CMS 403) still leaves
        # queryable empty tables for Gold/KPIs instead of missing tables.
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_adverse_events (
            safety_report_id STRING, event_date DATE, drug_name STRING,
            reactions ARRAY<STRING>, primary_reaction STRING,
            is_serious BOOLEAN, seriousness_death BOOLEAN,
            patient_sex STRING, reporter_country STRING)
            USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_drug_recalls (
            recall_number STRING, event_date DATE, initiation_date DATE,
            classification STRING, status STRING, recalling_firm STRING,
            product_description STRING, reason_for_recall STRING,
            state STRING, city STRING, distribution_pattern STRING,
            product_type STRING, voluntary_mandated STRING)
            USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_hospitals (
            facility_id STRING, facility_name STRING, address STRING,
            city STRING, state STRING, zip_code STRING, county STRING,
            hospital_type STRING, hospital_owner STRING,
            emergency_service STRING, overall_rating INT)
            USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_hospitals_staging (
            facility_id STRING, facility_name STRING, address STRING,
            city STRING, state STRING, zip_code STRING, county STRING,
            hospital_type STRING, hospital_owner STRING,
            emergency_service STRING, overall_rating INT, row_hash STRING)
            USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_quarantine (
            source STRING, natural_key STRING, failed_rules STRING,
            payload_json STRING, batch_id STRING, quarantined_at TIMESTAMP)
            USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.ops_dq_results (
            batch_id STRING, source STRING, rule STRING, severity STRING,
            rows_in BIGINT, rows_passed BIGINT, rows_failed BIGINT,
            evaluated_at TIMESTAMP) USING DELTA""",
        # Same schema as local DuckDB mode (``local_duckdb._DDL``) so a
        # Databricks run records one pipeline_runs row per batch too.
        f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.ops_pipeline_runs (
            batch_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP,
            mode STRING, status STRING, sources_ok STRING,
            sources_failed STRING, bronze_rows BIGINT, silver_rows BIGINT,
            quarantined_rows BIGINT, detail_json STRING) USING DELTA""",
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_hospitals_scd2 (
            facility_id STRING, facility_name STRING, address STRING,
            city STRING, state STRING, zip_code STRING, county STRING,
            hospital_type STRING, hospital_owner STRING,
            emergency_service STRING, overall_rating INT, row_hash STRING,
            valid_from DATE, valid_to DATE, is_current BOOLEAN)
            USING DELTA CLUSTER BY (facility_id, valid_from)""",
    ]
