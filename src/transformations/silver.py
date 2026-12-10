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
ADVERSE_EVENT_SCHEMA_DDL = (
    "struct<safetyreportid string, receivedate string, serious string, "
    "seriousnessdeath string, primarysource struct<reportercountry string>, "
    "patient struct<patientsex string, "
    "reaction array<struct<reactionmeddrapt string>>, "
    "drug array<struct<medicinalproduct string>>>>"
)
DRUG_RECALL_SCHEMA_DDL = (
    "struct<recall_number string, report_date string, "
    "recall_initiation_date string, classification string, status string, "
    "recalling_firm string, product_description string, "
    "reason_for_recall string, state string, city string, "
    "distribution_pattern string, product_type string, "
    "voluntary_mandated string>"
)
HOSPITAL_SCHEMA_DDL = (
    "struct<`Facility ID` string, `Facility Name` string, Address string, "
    "City string, State string, `ZIP Code` string, `County/Parish` string, "
    "`Hospital Type` string, `Hospital Ownership` string, "
    "`Emergency Services` string, `Hospital overall rating` string>"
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


def flatten_adverse(df: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None):
        return _empty_output(df, _ADVERSE_OUTPUT)
    parsed = _parsed_struct(df, ADVERSE_EVENT_SCHEMA_DDL)

    def field(name):
        return parsed[name] if parsed is not None else F.col(name)

    def txt(expr):
        return expr.cast("string")

    patient = parsed["patient"] if parsed is not None else F.col("patient")
    drug = patient["drug"] if parsed is not None else F.col("patient.drug")
    reaction = patient["reaction"] if parsed is not None else F.col("patient.reaction")
    patient_sex = patient["patientsex"] if parsed is not None \
        else F.col("patient.patientsex")
    reporter_country = field("primarysource")["reportercountry"] \
        if parsed is not None else F.col("primarysource.reportercountry")
    # ``element_at`` (not ``arr[0]``) is null-safe on empty/missing arrays
    # under ANSI mode; ``from_json`` of a malformed line yields a null
    # struct whose fields are all null, so bad rows flow to DQ quarantine.
    # Stage 1 materialises the raw STRING date/flag fields under simple
    # names: the ANSI-safe helpers below build ``F.expr`` SQL text, which
    # needs a plain column reference rather than a ``from_json`` field access.
    staged = df.select(
        txt(field("safetyreportid")).alias("safety_report_id"),
        txt(field("receivedate")).alias("_event_date_str"),
        txt(field("serious")).alias("_serious_str"),
        txt(field("seriousnessdeath")).alias("_seriousness_death_str"),
        F.upper(txt(F.element_at(drug, 1)["medicinalproduct"])).alias("drug_name"),
        F.transform(reaction,
                    lambda r: F.upper(txt(r["reactionmeddrapt"]))).alias("reactions"),
        F.upper(txt(F.element_at(reaction, 1)["reactionmeddrapt"]))
        .alias("primary_reaction"),
        txt(patient_sex).alias("patient_sex"),
        txt(reporter_country).alias("reporter_country"),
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
        F.col("primary_reaction"),
        F.coalesce(_try_cast_int("_serious_str").isin(1, 2), F.lit(False))
        .alias("is_serious"),
        F.coalesce(_try_cast_int("_seriousness_death_str") == 1, F.lit(False))
        .alias("seriousness_death"),
        F.col("patient_sex"),
        F.col("reporter_country"),
    )


def flatten_recalls(df: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None):
        return _empty_output(df, _RECALL_OUTPUT)
    parsed = _parsed_struct(df, DRUG_RECALL_SCHEMA_DDL)

    def field(name):
        return parsed[name] if parsed is not None else F.col(name)

    def txt(expr):
        return expr.cast("string")

    # Two stages for the same reason as ``flatten_adverse``: materialise
    # the raw STRING dates under simple names, then parse them with the
    # ANSI-safe ``try_to_date`` helper (ISO or compact; NULL if malformed).
    # This is the reported Serverless crash: an ISO ``report_date`` such
    # as ``2026-12-02`` no longer raises CANNOT_PARSE_TIMESTAMP.
    staged = df.select(
        txt(field("recall_number")).alias("recall_number"),
        txt(field("report_date")).alias("_event_date_str"),
        txt(field("recall_initiation_date")).alias("_initiation_date_str"),
        txt(field("classification")).alias("classification"),
        txt(field("status")).alias("status"),
        txt(field("recalling_firm")).alias("recalling_firm"),
        txt(field("product_description")).alias("product_description"),
        txt(field("reason_for_recall")).alias("reason_for_recall"),
        F.upper(txt(field("state"))).alias("state"),
        txt(field("city")).alias("city"),
        txt(field("distribution_pattern")).alias("distribution_pattern"),
        txt(field("product_type")).alias("product_type"),
        txt(field("voluntary_mandated")).alias("voluntary_mandated"),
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
    )


def flatten_hospitals(df: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F

    if not getattr(df, "columns", None):
        return _empty_output(df, _HOSPITAL_OUTPUT)
    parsed = _parsed_struct(df, HOSPITAL_SCHEMA_DDL)

    def field(name):
        if parsed is not None:
            return parsed[name]
        return F.col(f"`{name}`")

    def txt(expr):
        return expr.cast("string")

    # Hospitals carry no date field; the ANSI risk here is the numeric
    # star rating. Stage 1 materialises it as a simple STRING column, then
    # ``try_cast`` converts it (NULL for "Not Available"/malformed values
    # instead of an ANSI cast error). The 1-5 ``when`` guard preserves the
    # CMS rating domain exactly as before.
    staged = df.select(
        txt(field("Facility ID")).alias("facility_id"),
        txt(field("Facility Name")).alias("facility_name"),
        txt(field("Address")).alias("address"),
        txt(field("City")).alias("city"),
        F.upper(txt(field("State"))).alias("state"),
        txt(field("ZIP Code")).alias("zip_code"),
        txt(field("County/Parish")).alias("county"),
        txt(field("Hospital Type")).alias("hospital_type"),
        txt(field("Hospital Ownership")).alias("hospital_owner"),
        txt(field("Emergency Services")).alias("emergency_service"),
        txt(field("Hospital overall rating")).alias("_rating_str"),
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
        f"""CREATE TABLE IF NOT EXISTS {s}.silver_hospitals_scd2 (
            facility_id STRING, facility_name STRING, address STRING,
            city STRING, state STRING, zip_code STRING, county STRING,
            hospital_type STRING, hospital_owner STRING,
            emergency_service STRING, overall_rating INT, row_hash STRING,
            valid_from DATE, valid_to DATE, is_current BOOLEAN)
            USING DELTA CLUSTER BY (facility_id, valid_from)""",
    ]
