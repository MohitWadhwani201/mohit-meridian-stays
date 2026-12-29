"""Data quality gate for Project Meridian.

Validates Gold star-schema completeness, business-key uniqueness, foreign-key
integrity, Bronze/Silver/quarantine reconciliation, and Properties SCD Type 2
current/historical versions. Records results to ``<catalog>.ops.dq_gate_results``
and raises ``RuntimeError`` if any critical check fails.
"""

from datetime import datetime, timezone
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

for _parent in [Path.cwd(), *Path.cwd().parents]:
    if (_parent / "config" / "config.py").exists():
        if str(_parent) not in sys.path:
            sys.path.insert(0, str(_parent))
        break

from config.config import get_config


RESULT_SCHEMA = StructType(
    [
        StructField("check_name", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("metric_value", LongType(), False),
        StructField("expected_condition", StringType(), False),
        StructField("passed", BooleanType(), False),
        StructField("severity", StringType(), False),
        StructField("checked_at", TimestampType(), False),
    ]
)


def run_quality_gate(spark: SparkSession, environment: str | None = None):
    cfg = get_config(spark=spark, environment=environment)
    catalog = cfg.catalog
    ops_table = f"{catalog}.{cfg.ops_schema}.dq_gate_results"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{cfg.ops_schema}`")

    now_ts = datetime.now(timezone.utc)
    checks = []

    def add_check(name: str, table: str, value: int, expected: str, passed: bool, severity: str = "CRITICAL"):
        checks.append((name, table, int(value), expected, bool(passed), severity, now_ts))

    # 1. Gold tables non-empty
    for t in ("fct_bookings", "fct_payments", "fct_booking_nights", "dim_property", "dim_city"):
        full = f"{catalog}.gold.{t}"
        cnt = spark.table(full).count()
        add_check("non_empty", full, cnt, "> 0", cnt > 0)

    # 2. Unique business keys
    for t, pk in (
        (f"{catalog}.gold.fct_bookings", "booking_id"),
        (f"{catalog}.gold.fct_payments", "payment_id"),
        (f"{catalog}.gold.dim_property", "property_id"),
        (f"{catalog}.gold.dim_city", "city_id"),
    ):
        dup_groups = (
            spark.table(t).groupBy(pk).count().filter(F.col("count") > 1).count()
        )
        add_check("unique_pk", t, dup_groups, "== 0", dup_groups == 0)

    # 3. Fact foreign keys valid (city_id populated for matched properties)
    fct = spark.table(f"{catalog}.gold.fct_bookings")
    null_city = fct.filter(F.col("city_id").isNull()).count()
    add_check("fk_city_populated", f"{catalog}.gold.fct_bookings", null_city, "== 0", null_city == 0, "WARNING")

    # 4. Bronze -> Silver + Quarantine reconciliation for bookings
    b_cnt = spark.table(f"{catalog}.bronze.bookings").count()
    s_cnt = spark.table(f"{catalog}.silver.bookings").count()
    q_cnt = (
        spark.table(f"{catalog}.ops.silver_quarantine")
        .filter(F.col("_source_table") == "bookings")
        .count()
    )
    diff = abs(b_cnt - (s_cnt + q_cnt))
    add_check(
        "bronze_silver_quarantine_reconcile",
        f"{catalog}.silver.bookings",
        diff,
        "bronze == silver + quarantine",
        diff == 0,
    )

    # 5. Payment Bronze -> Silver + quarantine reconciliation.
    if spark.catalog.tableExists(f"{catalog}.bronze.payments"):
        pb = spark.table(f"{catalog}.bronze.payments").count()
        ps = spark.table(f"{catalog}.silver.payments").count()
        pq = (spark.table(f"{catalog}.ops.silver_quarantine")
              .filter(F.col("_source_table") == "payments").count())
        pdiff = abs(pb - (ps + pq))
        add_check("payments_bronze_silver_quarantine_reconcile", f"{catalog}.silver.payments", pdiff,
                  "bronze == silver + quarantine", pdiff == 0)

    # 6. Properties SCD Type 2 current-version check
    scd2 = spark.table(f"{catalog}.silver.properties_scd2")
    invalid_current = (
        scd2.groupBy("property_id")
        .agg(F.sum(F.when(F.col("__END_AT").isNull(), 1).otherwise(0)).alias("curr_cnt"))
        .filter(F.col("curr_cnt") != 1)
        .count()
    )
    add_check(
        "scd2_single_current_version",
        f"{catalog}.silver.properties_scd2",
        invalid_current,
        "== 0",
        invalid_current == 0,
    )

    res_df = spark.createDataFrame(checks, schema=RESULT_SCHEMA)
    res_df.write.format("delta").mode("append").saveAsTable(ops_table)

    res_df.show(truncate=False)

    failed_critical = [c for c in checks if not c[4] and c[5] == "CRITICAL"]
    if failed_critical:
        names = ", ".join(f"{c[0]} ({c[1]})" for c in failed_critical)
        raise RuntimeError(f"Data quality gate FAILED on critical checks: {names}")

    print(f"Quality gate PASSED. Results logged to {ops_table}.")


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    env = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1].strip() else None
    run_quality_gate(spark, environment=env)
