"""SILVER - typed, cleansed, standardised, de-duplicated and historised.

Flow
----
bronze_customer_insurance
   -> silver_standardized      every row, typed + cleansed + DQ flags (valid or not)
        -> silver_quarantine   rows that failed a hard rule, with the reason (MV)
        -> v_customer_changes  valid rows only  -> AUTO CDC SCD2 -> silver_customer_scd2
        -> v_policy_changes    valid rows only  -> AUTO CDC SCD2 -> silver_policy_scd2

Grain note: Policy_Id is NOT unique on its own in the source (the same Policy_Id is
held by several customers), so a policy account is identified by (customer_id, policy_id).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# ---------------------------------------------------------------- helpers
DATE_FORMATS = ["M/d/yyyy", "d-MMM-yy", "d-MMM-yyyy", "yyyy-MM-dd"]
MARITAL_VALUES = ["Single", "Married", "Divorced", "Widowed", "Remarried", "Separated"]
TITLE_REGEX = r"^(?i)(mister|mrs|miss|mr|ms|doctor|dr|professor|prof)\.?\s+"


def parse_date(col_name):
    """Try each known source format; reject impossible years."""
    parsed = F.coalesce(
        *[F.expr(f"try_to_date(nullif(trim(`{col_name}`), ''), '{fmt}')") for fmt in DATE_FORMATS]
    )
    return F.when(F.year(parsed) >= 1900, parsed)


def parse_birth_date(col_name):
    """Two-digit years parse as 20xx; a birth date in the future is really 19xx."""
    d = parse_date(col_name)
    return F.when(d > F.current_date(), F.add_months(d, -1200)).otherwise(d)


def standardise_marital(col):
    v = F.lower(F.trim(col))
    expr = F.lit("Unknown")
    for m in reversed(MARITAL_VALUES):  # fuzzy match (typos like 'Marrid'), distance <= 1
        expr = F.when(F.levenshtein(v, F.lit(m.lower())) <= 1, F.lit(m)).otherwise(expr)
    for m in reversed(MARITAL_VALUES):  # exact match wins
        expr = F.when(v == F.lit(m.lower()), F.lit(m)).otherwise(expr)
    return expr


def proper_case(col):
    """Title-case a name but keep McNamara, O'Connor and Smith-Jones intact."""
    def fix_part(p):
        return (
            F.when(p.rlike("^mc[a-z]"), F.concat(F.lit("Mc"), F.initcap(F.substring(p, 3, 100))))
            .when(
                (F.substring(p, 2, 1) == F.lit("'")) & (F.substring(p, 1, 1) == F.lit("o")) & (F.length(p) > 2),
                F.concat(F.lit("O'"), F.initcap(F.substring(p, 3, 100))),
            )
            .otherwise(F.initcap(p))
        )

    words = F.transform(
        F.split(F.lower(col), " "),
        lambda w: F.array_join(F.transform(F.split(w, "-"), fix_part), "-"),
    )
    return F.array_join(words, " ")


def money(col_name):
    return F.expr(f"try_cast(regexp_replace(trim(`{col_name}`), '[^0-9.-]', '') AS DECIMAL(18,2))")


# ------------------------------------------------------- silver_standardized
@dp.table(
    name="silver_standardized",
    comment="Every bronze row, typed and standardised, with data-quality flags. Valid and invalid rows both kept for audit.",
    table_properties={"quality": "silver"},
)
@dp.expect_all(
    {
        "customer_id_present": "customer_id IS NOT NULL",
        "policy_id_present": "policy_id IS NOT NULL",
        "policy_dates_valid": "policy_start_dt IS NOT NULL AND policy_end_dt IS NOT NULL AND policy_end_dt >= policy_start_dt",
        "premium_amt_positive": "premium_amt > 0",
        "total_policy_amt_positive": "total_policy_amt > 0",
        "dob_valid": "dob IS NOT NULL",
    }
)
def silver_standardized():
    b = spark.readStream.table("bronze_customer_insurance")
    raw_cols = [c for c in b.columns if not c.startswith("_")]

    # ---- name: split the title from the person's name, fix casing
    name_raw = F.regexp_replace(F.trim(F.col("customer_name")), r"\s+", " ")
    title_raw = F.lower(F.regexp_extract(name_raw, TITLE_REGEX, 1))
    title = (
        F.when(title_raw.isin("doctor", "dr"), "Dr")
        .when(title_raw.isin("professor", "prof"), "Prof")
        .when(title_raw.isin("mister", "mr"), "Mr")
        .when(title_raw == "mrs", "Mrs")
        .when(title_raw.isin("miss", "ms"), "Miss")
    )
    name_clean = proper_case(F.trim(F.regexp_replace(name_raw, TITLE_REGEX, "")))

    # ---- country: US spelled six ways -> one value
    country_key = F.upper(F.regexp_replace(F.trim(F.col("country")), r"[^A-Za-z]", ""))
    country = F.when(
        country_key.isin("US", "USA", "UNITEDSTATES", "UNITEDSTATESOFAMERICA"), "United States"
    ).otherwise(F.initcap(F.trim(F.col("country"))))

    # ---- region: blank -> take it from the source file name (e.g. *_South_day0.csv)
    file_region = F.nullif(F.regexp_extract(F.col("_source_file"), r"_(South|West|East|North|Midwest|Northeast|Southwest)_", 1), F.lit(""))
    region_given = F.nullif(F.initcap(F.trim(F.col("region"))), F.lit(""))
    region = F.coalesce(region_given, file_region, F.lit("Unknown"))

    postal_digits = F.regexp_replace(F.trim(F.col("postal_code")), r"\D", "")

    s = b.select(
        # audit
        "_source_file", "_file_modified_ts", "_ingest_ts", "_batch_day",
        F.coalesce(F.expr("try_cast(substring(_batch_day, 4) AS INT)"), F.lit(-1)).alias("batch_day_num"),
        file_region.alias("source_region"),
        F.to_json(F.struct(*[F.col(c) for c in raw_cols])).alias("raw_record"),
        # keys
        F.expr("try_cast(trim(customer_id) AS BIGINT)").alias("customer_id"),
        F.upper(F.nullif(F.trim(F.col("policy_id")), F.lit(""))).alias("policy_id"),
        F.lpad(F.trim(F.col("policy_type_id")), 5, "0").alias("policy_type_id"),
        # customer
        name_clean.alias("customer_name"),
        title.alias("title"),
        F.initcap(F.trim(F.col("customer_segment"))).alias("customer_segment"),
        standardise_marital(F.col("maritial_status")).alias("marital_status"),
        F.when(F.lower(F.trim(F.col("gender"))).isin("male", "female"), F.initcap(F.trim(F.col("gender")))).otherwise("Unknown").alias("gender"),
        parse_birth_date("dob").alias("dob"),
        parse_date("effective_start_dt").alias("effective_start_dt"),
        parse_date("effective_end_dt").alias("effective_end_dt"),
        # location
        country.alias("country"),
        region.alias("region"),
        F.initcap(F.trim(F.col("state_or_province"))).alias("state"),
        F.initcap(F.trim(F.col("city"))).alias("city"),
        F.when(F.length(postal_digits) == 5, postal_digits)
        .when((F.length(postal_digits) > 0) & (F.length(postal_digits) < 5), F.lpad(postal_digits, 5, "0"))
        .alias("postal_code"),
        # policy
        money("premium_amt").alias("premium_amt"),
        parse_date("policy_start_dt").alias("policy_start_dt"),
        parse_date("policy_end_dt").alias("policy_end_dt"),
        parse_date("next_premium_dt").alias("next_premium_dt"),
        parse_date("actual_premium_paid_dt").alias("actual_premium_paid_dt"),
        money("total_policy_amt").alias("total_policy_amt"),
        money("premium_amt_paid_tilldate").alias("premium_paid_till_date"),
        # raw values needed only to detect what we changed
        F.col("country").alias("_raw_country"),
        F.col("maritial_status").alias("_raw_marital"),
        F.col("region").alias("_raw_region"),
    )

    # ---- hard rules: a row failing any of these goes to quarantine
    hard_rules = {
        "missing_customer_id": F.col("customer_id").isNull(),
        "missing_policy_id": F.col("policy_id").isNull(),
        "invalid_policy_start_dt": F.col("policy_start_dt").isNull(),
        "invalid_policy_end_dt": F.col("policy_end_dt").isNull(),
        "policy_end_before_start": F.col("policy_end_dt") < F.col("policy_start_dt"),
        "non_positive_premium_amt": F.coalesce(F.col("premium_amt") <= 0, F.lit(True)),
        "non_positive_total_policy_amt": F.coalesce(F.col("total_policy_amt") <= 0, F.lit(True)),
        "negative_premium_paid_till_date": F.coalesce(F.col("premium_paid_till_date") < 0, F.lit(True)),
    }
    # ---- soft rules: kept, but flagged / fixed and counted in the reconciliation
    soft_rules = {
        "dob_invalid_or_missing": F.col("dob").isNull(),
        "region_imputed_from_filename": region_given.isNull() & F.col("source_region").isNotNull(),
        "country_standardised": F.trim(F.col("_raw_country")) != F.col("country"),
        "marital_status_corrected": F.initcap(F.trim(F.col("_raw_marital"))) != F.col("marital_status"),
        "policy_end_unrealistic": F.year(F.col("policy_end_dt")) > 2100,
        "premium_paid_exceeds_total": F.col("premium_paid_till_date") > F.col("total_policy_amt"),
        "payment_date_missing": F.col("actual_premium_paid_dt").isNull(),
        "policy_type_mismatch_policy_id": F.split(F.col("policy_id"), "_").getItem(0) != F.col("policy_type_id"),
        "postal_code_invalid": F.col("postal_code").isNull(),
    }

    def flag_array(rules):
        return F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules.items()]))

    s = (
        s.withColumn("dq_failed_rules", flag_array(hard_rules))
        .withColumn("dq_warnings", flag_array(soft_rules))
        .withColumn("is_valid", F.size("dq_failed_rules") == 0)
    )

    # ---- change-detection fingerprints (used by CDC sequencing and reconciliation)
    master_cols = ["customer_name", "dob", "gender", "marital_status", "customer_segment", "country", "region",
                   "state", "city", "postal_code", "policy_type_id", "policy_start_dt", "policy_end_dt",
                   "premium_amt", "total_policy_amt", "effective_start_dt", "effective_end_dt"]
    payment_cols = ["next_premium_dt", "actual_premium_paid_dt", "premium_paid_till_date"]
    customer_cols = ["customer_name", "title", "customer_segment", "marital_status", "gender", "dob",
                     "effective_start_dt", "effective_end_dt", "country", "region", "state", "city", "postal_code"]
    policy_cols = ["policy_type_id", "premium_amt", "policy_start_dt", "policy_end_dt", "next_premium_dt",
                   "actual_premium_paid_dt", "total_policy_amt", "premium_paid_till_date"]
    s = (
        s.withColumn("master_hash", F.xxhash64(*master_cols))
        .withColumn("payment_hash", F.xxhash64(*payment_cols))
        .withColumn("customer_hash", F.xxhash64(*customer_cols))
        .withColumn("policy_hash", F.xxhash64(*policy_cols))
        .withColumn("record_hash", F.xxhash64("customer_id", "policy_id", *master_cols, *payment_cols))
    )
    return s.drop("_raw_country", "_raw_marital", "_raw_region")


# ---------------------------------------------------------- quarantine (MV)
@dp.materialized_view(
    name="silver_quarantine",
    comment="Rows rejected by a hard data-quality rule, with the reasons and the original raw record.",
    table_properties={"quality": "silver"},
)
def silver_quarantine():
    return (
        spark.read.table("silver_standardized")
        .filter("NOT is_valid")
        .select(
            "_batch_day", "_source_file", "_ingest_ts", "customer_id", "policy_id",
            F.concat_ws(", ", "dq_failed_rules").alias("quarantine_reason"),
            "dq_failed_rules", "raw_record",
        )
    )


# --------------------------------------------- CDC sources (valid rows only)
@dp.temporary_view()
def v_customer_changes():
    return (
        spark.readStream.table("silver_standardized")
        .filter("is_valid")
        .select(
            "customer_id", "customer_name", "title", "customer_segment", "marital_status", "gender", "dob",
            "effective_start_dt", "effective_end_dt", "country", "region", "state", "city", "postal_code",
            F.struct("batch_day_num", "customer_hash").alias("_seq"),
        )
    )


@dp.temporary_view()
def v_policy_changes():
    return (
        spark.readStream.table("silver_standardized")
        .filter("is_valid")
        .select(
            "customer_id", "policy_id", "policy_type_id", "premium_amt", "policy_start_dt", "policy_end_dt",
            "next_premium_dt", "actual_premium_paid_dt", "total_policy_amt", "premium_paid_till_date",
            F.struct("batch_day_num", "policy_hash").alias("_seq"),
        )
    )


# ------------------------------------------------------------ SCD Type 2 sinks
dp.create_streaming_table(
    name="silver_customer_scd2",
    comment="Customer history (SCD Type 2). __START_AT/__END_AT carry the batch day a version became/stopped being current.",
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target="silver_customer_scd2",
    source="v_customer_changes",
    keys=["customer_id"],
    sequence_by="_seq",
    stored_as_scd_type=2,
    except_column_list=["_seq"],
    # Only genuinely business-relevant changes open a new history row; the rest overwrite in place.
    track_history_column_list=["customer_segment", "marital_status", "country", "region", "state", "city",
                               "postal_code", "effective_end_dt"],
)

dp.create_streaming_table(
    name="silver_policy_scd2",
    comment="Policy account history (SCD Type 2) keyed on (customer_id, policy_id): premium and payment changes over time.",
    table_properties={"quality": "silver"},
)
dp.create_auto_cdc_flow(
    target="silver_policy_scd2",
    source="v_policy_changes",
    keys=["customer_id", "policy_id"],
    sequence_by="_seq",
    stored_as_scd_type=2,
    except_column_list=["_seq"],
)
