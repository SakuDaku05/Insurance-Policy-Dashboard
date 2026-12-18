"""RECONCILIATION - proves nothing was lost, duplicated or silently changed.

silver_change_log   one row per valid source row, classified NEW / UPDATED / CORRECTED / UNCHANGED / DUPLICATE
gold_recon_daily    day-over-day: rows read, valid, quarantined, new, updated, corrected, ... per file
gold_recon_checks   source-to-target control totals; the pipeline FAILS if any check does not pass

Definitions (documented assumptions)
  NEW        first time this (customer_id, policy_id) is seen
  CORRECTED  seen before and its master data changed (name, DOB, address, amounts, dates ...)
  UPDATED    seen before, master data identical, payment fields changed (next/actual premium date, paid-to-date)
  UNCHANGED  seen before in an earlier batch and identical (a harmless re-send)
  DUPLICATE  identical row repeated inside the same batch
"""
from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="silver_change_log",
    comment="Audit trail: every valid source row classified as NEW / UPDATED / CORRECTED / UNCHANGED / DUPLICATE.",
    table_properties={"quality": "silver"},
)
def silver_change_log():
    s = spark.read.table("silver_standardized").filter("is_valid")

    w_dup = Window.partitionBy("customer_id", "policy_id", "batch_day_num", "record_hash").orderBy("_source_file")
    s = s.withColumn("dup_n", F.row_number().over(w_dup))

    firsts = s.filter("dup_n = 1")
    w_hist = Window.partitionBy("customer_id", "policy_id").orderBy("batch_day_num", "record_hash")
    classified = (
        firsts.withColumn("prev_master", F.lag("master_hash").over(w_hist))
        .withColumn("prev_payment", F.lag("payment_hash").over(w_hist))
        .withColumn("seen_before", F.lag("record_hash").over(w_hist).isNotNull())
        .withColumn(
            "change_type",
            F.when(~F.col("seen_before"), "NEW")
            .when(F.col("master_hash") != F.col("prev_master"), "CORRECTED")
            .when(F.col("payment_hash") != F.col("prev_payment"), "UPDATED")
            .otherwise("UNCHANGED"),
        )
    )
    classified = (
        classified.withColumn("master_changed", F.col("seen_before") & (F.col("master_hash") != F.col("prev_master")))
        .withColumn("payment_changed", F.col("seen_before") & (F.col("payment_hash") != F.col("prev_payment")))
    )
    dups = (
        s.filter("dup_n > 1").withColumn("change_type", F.lit("DUPLICATE"))
        .withColumn("master_changed", F.lit(False)).withColumn("payment_changed", F.lit(False))
    )
    cols = ["_batch_day", "_source_file", "batch_day_num", "customer_id", "policy_id", "change_type",
            "master_changed", "payment_changed"]
    return classified.select(*cols).unionByName(dups.select(*cols))


@dp.materialized_view(
    name="gold_dq_customer_conflicts",
    comment="Customer IDs that carry conflicting master data inside ONE batch (same ID, different location/marital status/...). "
            "Source-system key collisions that need a business decision.",
    table_properties={"quality": "gold"},
)
def gold_dq_customer_conflicts():
    s = spark.read.table("silver_standardized").filter("is_valid")
    return (
        s.groupBy("customer_id", "_batch_day")
        .agg(
            F.countDistinct("customer_hash").alias("distinct_versions"),
            F.collect_set(F.concat_ws(", ", "city", "state")).alias("locations_seen"),
            F.collect_set("marital_status").alias("marital_statuses_seen"),
            F.collect_set("customer_segment").alias("segments_seen"),
            F.collect_set("policy_id").alias("policies"),
        )
        .filter("distinct_versions > 1")
        .withColumnRenamed("_batch_day", "batch_day")
    )


@dp.materialized_view(
    name="gold_recon_daily",
    comment="Day-over-day incremental reconciliation: new, updated, corrected, rejected ... records per batch day and source file.",
    table_properties={"quality": "gold"},
)
def gold_recon_daily():
    std = spark.read.table("silver_standardized")
    per_file = std.groupBy("_batch_day", "_source_file").agg(
        F.count("*").alias("rows_read"),
        F.sum(F.col("is_valid").cast("int")).alias("rows_valid"),
        F.sum((~F.col("is_valid")).cast("int")).alias("rows_quarantined"),
        F.sum(F.when(F.size("dq_warnings") > 0, 1).otherwise(0)).alias("rows_cleansed"),
    )
    log = spark.read.table("silver_change_log").groupBy("_batch_day", "_source_file").agg(
        *[F.sum(F.when(F.col("change_type") == t, 1).otherwise(0)).alias(f"{t.lower()}_records")
          for t in ["NEW", "UPDATED", "CORRECTED", "UNCHANGED", "DUPLICATE"]],
        # overlapping view: a row whose master data AND payment both changed counts in both
        F.sum(F.col("master_changed").cast("int")).alias("master_data_changes"),
        F.sum(F.col("payment_changed").cast("int")).alias("payment_changes"),
    )
    return (
        per_file.join(log, ["_batch_day", "_source_file"], "left")
        .withColumnRenamed("_batch_day", "batch_day")
        .withColumnRenamed("_source_file", "source_file")
        .na.fill(0)
        .withColumn("accounted_for", F.col("rows_valid") + F.col("rows_quarantined") == F.col("rows_read"))
        .orderBy("batch_day", "source_file")
    )


@dp.materialized_view(
    name="gold_recon_checks",
    comment="Source-to-target control totals. Any FAIL stops the pipeline update.",
    table_properties={"quality": "gold"},
)
@dp.expect_or_fail("all_reconciliation_checks_pass", "status = 'PASS'")
def gold_recon_checks():
    bronze = spark.read.table("bronze_customer_insurance").agg(F.count("*").alias("bronze_rows"))
    std = spark.read.table("silver_standardized").agg(
        F.count("*").alias("std_rows"),
        F.sum(F.col("is_valid").cast("int")).alias("valid_rows"),
        F.countDistinct(F.when(F.col("is_valid"), F.struct("customer_id", "policy_id"))).alias("valid_policy_keys"),
        F.countDistinct(F.when(F.col("is_valid"), F.col("customer_id"))).alias("valid_customers"),
    )
    quarantine = spark.read.table("silver_quarantine").agg(F.count("*").alias("quarantine_rows"))
    pol = spark.read.table("silver_policy_scd2").filter("__END_AT IS NULL").agg(
        F.count("*").alias("policy_current_rows"),
        F.coalesce(F.sum("premium_paid_till_date"), F.lit(0)).alias("policy_paid_sum"),
    )
    cust = spark.read.table("silver_customer_scd2").filter("__END_AT IS NULL").agg(F.count("*").alias("customer_current_rows"))
    fact = spark.read.table("fact_policy_premium").filter("is_current").agg(
        F.count("*").alias("fact_current_rows"),
        F.coalesce(F.sum("premium_paid_till_date"), F.lit(0)).alias("fact_paid_sum"),
    )
    m = bronze.crossJoin(std).crossJoin(quarantine).crossJoin(pol).crossJoin(cust).crossJoin(fact)

    def check(name, expected, actual):
        return F.struct(
            F.lit(name).alias("check_name"),
            expected.cast("decimal(20,2)").alias("expected"),
            actual.cast("decimal(20,2)").alias("actual"),
        )

    checks = F.array(
        check("bronze rows = silver_standardized rows", F.col("bronze_rows"), F.col("std_rows")),
        check("valid + quarantined = silver_standardized rows", F.col("std_rows"), F.col("valid_rows") + F.col("quarantine_rows")),
        check("distinct valid policy keys = current policy versions", F.col("valid_policy_keys"), F.col("policy_current_rows")),
        check("distinct valid customers = current customer versions", F.col("valid_customers"), F.col("customer_current_rows")),
        check("current policy versions = current fact rows", F.col("policy_current_rows"), F.col("fact_current_rows")),
        check("premium paid-to-date: silver = fact", F.col("policy_paid_sum"), F.col("fact_paid_sum")),
    )
    return (
        m.select(F.explode(checks).alias("c"))
        .select("c.*")
        .withColumn("status", F.when(F.col("expected") == F.col("actual"), "PASS").otherwise("FAIL"))
        .withColumn("checked_at", F.current_timestamp())
    )
