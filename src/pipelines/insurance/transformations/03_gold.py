"""GOLD - star schema for the reporting team.

dim_customer      SCD2 customer history + tenure KPI
dim_location      one row per distinct country/region/state/city/postal code
dim_policy_type   readable policy type (ASSUMED seed - replace with the real lookup when supplied)
dim_policy        static attributes of each policy account (customer_id, policy_id)
dim_date          calendar
fact_policy_premium   one row per policy-account VERSION; the KPIs live here
gold_customer_summary one row per customer: payment behaviour roll-up

Business date: every "as of" KPI uses the pipeline parameter `as_of_date`
("current" = today, or pin a date such as 2025-12-31 for repeatable results).
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


def as_of():
    value = spark.conf.get("as_of_date", "current")
    return F.current_date() if value in ("", "current") else F.to_date(F.lit(value))


def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")


# ------------------------------------------------------------------ dim_customer
@dp.materialized_view(name="dim_customer", comment="Customer dimension (SCD Type 2). Filter is_current for today's view.",
                      table_properties={"quality": "gold"})
def dim_customer():
    c = spark.read.table("silver_customer_scd2")
    return c.select(
        # Surrogate key = business key + version start + the tracked attributes, so that two conflicting
        # versions loaded in the same batch (same customer_id, different city/marital status) never collide.
        F.xxhash64(
            "customer_id", F.col("__START_AT.batch_day_num"), "customer_segment", "marital_status",
            "country", "region", "state", "city", "postal_code", "effective_end_dt",
        ).alias("customer_key"),
        "customer_id", "customer_name", "title", "customer_segment", "marital_status", "gender", "dob",
        "effective_start_dt", "effective_end_dt",
        "country", "region", "state", "city", "postal_code",
        F.xxhash64("country", "region", "state", "city", "postal_code").alias("location_key"),
        F.col("__START_AT.batch_day_num").alias("valid_from_batch_day"),
        F.col("__END_AT.batch_day_num").alias("valid_to_batch_day"),
        F.col("__END_AT").isNull().alias("is_current"),
        F.when(F.col("effective_end_dt").isNull() | (F.col("effective_end_dt") > as_of()), "Active").otherwise("Offboarded").alias("customer_status"),
        # KPI: customer tenure (years associated with the company, up to offboarding or the as-of date)
        F.round(F.months_between(F.least(F.coalesce("effective_end_dt", as_of()), as_of()), "effective_start_dt") / 12, 1).alias("customer_tenure_years"),
    )


# ----------------------------------------------------------------- dim_location
@dp.materialized_view(name="dim_location", comment="Distinct customer locations.", table_properties={"quality": "gold"})
def dim_location():
    return (
        spark.read.table("silver_customer_scd2")
        .select("country", "region", "state", "city", "postal_code")
        .distinct()
        .withColumn("location_key", F.xxhash64("country", "region", "state", "city", "postal_code"))
    )


# -------------------------------------------------------------- dim_policy_type
@dp.materialized_view(
    name="dim_policy_type",
    comment="Policy type lookup. ASSUMED seed values: the source files only carry Policy_Type_Id. Replace with the real lookup.",
    table_properties={"quality": "gold"},
)
def dim_policy_type():
    rows = [
        ("13579", "Whole Life", "Lifetime cover with a savings component", 1),
        ("02468", "Health", "Medical and hospitalisation cover", 1),
        ("98765", "Auto", "Motor vehicle cover", 1),
        ("19181", "Home", "Home and contents cover", 1),
        ("19182", "Travel", "Trip and travel cover", 1),
        ("19183", "Pet", "Veterinary and pet cover", 1),
        ("19184", "Disability", "Income protection", 1),
        ("19185", "Critical Illness", "Lump-sum critical illness cover", 1),
        ("19186", "Property", "Commercial property cover", 1),
        ("19187", "Accident", "Personal accident cover", 1),
    ]
    return spark.createDataFrame(rows, "policy_type_id STRING, policy_type STRING, policy_type_desc STRING, is_assumed_seed INT") \
        .withColumn("is_assumed_seed", F.col("is_assumed_seed") == 1)


# -------------------------------------------------------------------- dim_policy
@dp.materialized_view(name="dim_policy", comment="Policy accounts (current version): static terms of each policy.",
                      table_properties={"quality": "gold"})
def dim_policy():
    p = spark.read.table("silver_policy_scd2").filter("__END_AT IS NULL")
    return p.select(
        F.xxhash64("customer_id", "policy_id").alias("policy_key"),
        "customer_id", "policy_id", "policy_type_id",
        "policy_start_dt", "policy_end_dt", "premium_amt", "total_policy_amt",
        F.round(F.months_between("policy_end_dt", "policy_start_dt") / 12, 1).alias("policy_term_years"),
    )


# --------------------------------------------------------------------- dim_date
@dp.materialized_view(name="dim_date", comment="Calendar dimension 1985-2060.", table_properties={"quality": "gold"})
def dim_date():
    d = spark.sql("SELECT explode(sequence(DATE'1985-01-01', DATE'2060-12-31', INTERVAL 1 DAY)) AS date_day")
    return d.select(
        date_key("date_day").alias("date_key"), "date_day",
        F.year("date_day").alias("year"), F.quarter("date_day").alias("quarter"),
        F.month("date_day").alias("month"), F.date_format("date_day", "MMMM").alias("month_name"),
        F.dayofweek("date_day").alias("day_of_week"), F.date_format("date_day", "EEEE").alias("day_name"),
        F.dayofweek("date_day").isin(1, 7).alias("is_weekend"),
    )


# ------------------------------------------------------------ fact_policy_premium
@dp.materialized_view(
    name="fact_policy_premium",
    comment="Fact: one row per policy-account version with all customer, payment and policy KPIs. Use is_current for the latest state.",
    table_properties={"quality": "gold"},
)
def fact_policy_premium():
    today = as_of()
    pol = spark.read.table("silver_policy_scd2").select(
        "*",
        F.col("__START_AT.batch_day_num").alias("version_start_day"),
        F.col("__END_AT.batch_day_num").alias("version_end_day"),
    )
    cust = spark.read.table("dim_customer").select(
        F.col("customer_id").alias("c_customer_id"), "customer_key", "location_key", "dob",
        F.col("valid_from_batch_day").alias("c_from"), F.col("valid_to_batch_day").alias("c_to"),
    )
    # Point-in-time join: the customer version that was current when this policy version arrived.
    j = pol.join(
        cust,
        (pol.customer_id == cust.c_customer_id)
        & (cust.c_from <= pol.version_start_day)
        & (cust.c_to.isNull() | (cust.c_to > pol.version_start_day)),
        "left",
    )

    # ---- payment behaviour
    due_passed = F.col("next_premium_dt") < today
    missed = F.col("actual_premium_paid_dt").isNull() & due_passed
    days_late = F.datediff("actual_premium_paid_dt", "next_premium_dt")
    late_category = (
        F.when(missed, "Missed")
        .when(F.col("actual_premium_paid_dt").isNull(), "Not Yet Due")
        .when(days_late <= 0, "On Time")
        .when(days_late <= 30, "Slightly Late")
        .when(days_late <= 90, "Moderately Late")
        .otherwise("Severely Late")
    )

    # ---- policy status: Expired > Lapsed (unpaid > 90 days past due) > Active
    expired = F.col("policy_end_dt") < today
    lapsed = missed & (F.datediff(today, F.col("next_premium_dt")) > 90)
    status = F.when(expired, "Expired").when(lapsed, "Lapsed").otherwise("Active")

    return j.select(
        F.xxhash64("customer_id", "policy_id").alias("policy_key"),
        "customer_key", "location_key",
        F.col("policy_type_id").alias("policy_type_key"),
        "customer_id", "policy_id",
        date_key("policy_start_dt").alias("policy_start_date_key"),
        date_key("policy_end_dt").alias("policy_end_date_key"),
        date_key("next_premium_dt").alias("next_premium_date_key"),
        date_key("actual_premium_paid_dt").alias("premium_paid_date_key"),
        "policy_start_dt", "policy_end_dt", "next_premium_dt", "actual_premium_paid_dt",
        "premium_amt", "total_policy_amt", "premium_paid_till_date",
        # --- Better customer insights
        F.floor(F.months_between("policy_start_dt", "dob") / 12).alias("age_at_policy_issuance"),
        # --- Payment behaviour
        late_category.alias("late_payment_category"),
        F.when(F.col("actual_premium_paid_dt").isNotNull(), days_late).alias("last_premium_paid_gap_days"),
        missed.cast("int").alias("missed_payment_flag"),
        F.round(F.col("premium_paid_till_date") / F.col("premium_amt"), 0).cast("int").alias("installments_paid"),
        # --- Policy tracking & performance
        status.alias("policy_status"),
        (status == "Active").alias("policy_active_flag"),
        F.round(F.months_between(F.least("policy_end_dt", today), "policy_start_dt") / 12, 1).alias("policy_duration_years"),
        F.round(F.months_between("policy_end_dt", "policy_start_dt") / 12, 1).alias("policy_term_years"),
        F.round(F.col("premium_paid_till_date") / F.col("total_policy_amt") * 100, 2).alias("total_premium_paid_pct"),
        "version_start_day", "version_end_day",
        F.col("version_end_day").isNull().alias("is_current"),
        today.alias("as_of_date"),
    )


# --------------------------------------------------------- gold_customer_summary
@dp.materialized_view(
    name="gold_customer_summary",
    comment="One row per customer: payment behaviour and policy roll-up (current versions only).",
    table_properties={"quality": "gold"},
)
def gold_customer_summary():
    f = spark.read.table("fact_policy_premium").filter("is_current")
    cust = spark.read.table("dim_customer").filter("is_current")

    last_paid = F.max(F.struct("actual_premium_paid_dt", "last_premium_paid_gap_days"))
    agg = f.groupBy("customer_id").agg(
        F.count("*").alias("policy_count"),
        F.sum(F.col("policy_active_flag").cast("int")).alias("active_policy_count"),
        F.sum("missed_payment_flag").alias("missed_payments_count"),
        F.sum(F.when(F.col("late_payment_category") == "Slightly Late", 1).otherwise(0)).alias("slightly_late_count"),
        F.sum(F.when(F.col("late_payment_category") == "Moderately Late", 1).otherwise(0)).alias("moderately_late_count"),
        F.sum(F.when(F.col("late_payment_category") == "Severely Late", 1).otherwise(0)).alias("severely_late_count"),
        last_paid.getField("last_premium_paid_gap_days").alias("last_premium_paid_gap_days"),
        F.sum("premium_paid_till_date").alias("total_premium_paid"),
        F.sum("total_policy_amt").alias("total_policy_amt"),
    )
    return (
        cust.select("customer_key", "customer_id", "customer_name", "customer_segment", "gender", "marital_status",
                    "region", "state", "city", "customer_status", "customer_tenure_years")
        .join(agg, "customer_id", "left")
        .withColumn("total_premium_paid_pct", F.round(F.col("total_premium_paid") / F.col("total_policy_amt") * 100, 2))
    )
