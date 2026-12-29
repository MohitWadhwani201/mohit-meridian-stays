"""Unity Catalog governance setup for Project Meridian.

Creates:
  - ``gov.city_entitlements`` entitlement mapping table (no hardcoded users in RLS)
  - ``gov.fn_filter_city`` row-level filter function backed by ``gov.city_entitlements``
  - ``gov.fn_mask_email`` and ``gov.fn_mask_phone`` column-masking functions
  - Baseline governed tags documentation comments on Gold/Silver objects

Note: Column masking and row filters are applied idempotently once target
tables exist. Consumers should be granted SELECT on Gold only.
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

for _parent in [Path.cwd(), *Path.cwd().parents]:
    if (_parent / "config" / "config.py").exists():
        if str(_parent) not in sys.path:
            sys.path.insert(0, str(_parent))
        break

from config.config import get_config


def setup_governance(spark: SparkSession, environment: str | None = None):
    cfg = get_config(spark=spark, environment=environment)
    catalog = cfg.catalog
    gov = f"{catalog}.{cfg.gov_schema}"
    gold = f"{catalog}.{cfg.gold_schema}"
    silver = f"{catalog}.{cfg.silver_schema}"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{cfg.gov_schema}`")

    # 1. Entitlement mapping table (no hardcoded users in row filter)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {gov}.city_entitlements (
            principal STRING COMMENT 'User email or group name.',
            city_id LONG COMMENT 'City identifier the principal is allowed to access.',
            role_name STRING COMMENT 'Business role (e.g., admin, regional_analyst).',
            updated_at TIMESTAMP
        ) USING DELTA
        COMMENT 'Entitlement mapping table backing row-level security on city_id.'
        """
    )

    # 2. Row-level filter function on city_id
    spark.sql(
        f"""
        CREATE OR REPLACE FUNCTION {gov}.fn_filter_city(p_city_id LONG)
        RETURNS BOOLEAN
        RETURN (
            IS_ACCOUNT_GROUP_MEMBER('account users')
            AND EXISTS (
                SELECT 1
                FROM {gov}.city_entitlements e
                WHERE e.principal = CURRENT_USER()
                  AND (e.role_name = 'admin' OR e.city_id = p_city_id)
            )
        )
        """
    )

    # 3. Column-level masking functions for sensitive PII (email, phone)
    spark.sql(
        f"""
        CREATE OR REPLACE FUNCTION {gov}.fn_mask_email(val STRING)
        RETURNS STRING
        RETURN CASE
            WHEN val IS NULL THEN NULL
            WHEN IS_ACCOUNT_GROUP_MEMBER('meridian_pii_readers') THEN val
            ELSE CONCAT('***@', ELEMENT_AT(SPLIT(val, '@'), -1))
        END
        """
    )

    spark.sql(
        f"""
        CREATE OR REPLACE FUNCTION {gov}.fn_mask_phone(val STRING)
        RETURNS STRING
        RETURN CASE
            WHEN val IS NULL THEN NULL
            WHEN IS_ACCOUNT_GROUP_MEMBER('meridian_pii_readers') THEN val
            ELSE CONCAT('***-***-', RIGHT(val, 4))
        END
        """
    )

    # 4. Governed tags applied if target tables already exist
    tag_statements = [
        (f"{gold}.fct_bookings", "ALTER TABLE {t} SET TAGS ('data_layer' = 'gold', 'domain' = 'bookings', 'sensitivity' = 'internal')"),
        (f"{gold}.dim_property", "ALTER TABLE {t} SET TAGS ('data_layer' = 'gold', 'domain' = 'properties', 'sensitivity' = 'internal')"),
        (f"{gold}.dim_city", "ALTER TABLE {t} SET TAGS ('data_layer' = 'gold', 'domain' = 'geography', 'sensitivity' = 'public')"),
    ]
    for tbl, stmt in tag_statements:
        if spark.catalog.tableExists(tbl):
            spark.sql(stmt.format(t=tbl))

    # Apply column masks to silver.users if email/phone columns exist
    # Materialized views use ALTER MATERIALIZED VIEW rather than ALTER TABLE.
    users_tbl = f"{silver}.users"
    if spark.catalog.tableExists(users_tbl):
        cols = set(spark.table(users_tbl).columns)
        for col_name, mask_fn in (("email", "fn_mask_email"), ("phone", "fn_mask_phone")):
            if col_name in cols:
                try:
                    spark.sql(f"ALTER MATERIALIZED VIEW {users_tbl} ALTER COLUMN {col_name} SET MASK {gov}.{mask_fn}")
                except Exception:
                    spark.sql(f"ALTER TABLE {users_tbl} ALTER COLUMN {col_name} SET MASK {gov}.{mask_fn}")

    print(f"Governance setup complete for {catalog}.{cfg.gov_schema}.")


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    env = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1].strip() else None
    setup_governance(spark, environment=env)
