"""Package 12 Unity Catalog governance setup.
Role assignments are stored in gov.user_role_assignments.
Run after the Lakeflow pipeline creates Gold objects.
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

for _p in [Path.cwd(), *Path.cwd().parents]:
    if (_p / "config" / "config.py").exists():
        if str(_p) not in sys.path:
            sys.path.insert(0, str(_p))
        break

from config.config import get_config


def setup_governance(spark: SparkSession, environment: str | None = None):
    cfg = get_config(spark=spark, environment=environment)
    cat = cfg.catalog
    gov = f"{cat}.gov"
    gold = f"{cat}.gold"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gov}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {gov}.user_role_assignments (
            principal STRING NOT NULL COMMENT 'Databricks user identity, matching CURRENT_USER()',
            role_name STRING NOT NULL COMMENT 'Assigned governance role',
            is_active BOOLEAN NOT NULL COMMENT 'Whether this role assignment is active',
            updated_at TIMESTAMP COMMENT 'Last assignment update time'
        )
        USING DELTA
        COMMENT 'Central table mapping Databricks users to governance roles.'
    """)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {gov}.geo_entitlements (
            principal STRING NOT NULL COMMENT 'Account user or group principal',
            country STRING COMMENT 'Country entitlement; grants all cities in country when city_id is null',
            city_id BIGINT COMMENT 'Optional city-level restriction',
            access_level STRING NOT NULL COMMENT 'ADMIN, COUNTRY, or CITY',
            updated_at TIMESTAMP
        )
        USING DELTA
        COMMENT 'Hierarchical country-to-city row entitlements.'
    """)

    # Migrate legacy PII entitlements once, if the old table exists.
    legacy_table = f"{gov}.pii_entitlements"
    if spark.catalog.tableExists(legacy_table):
        legacy_roles = {
            "GUEST_PII": "t12_guest_pii_readers",
            "HOST_PII": "t12_host_pii_readers",
            "FINANCIAL": "t12_finance_readers",
        }
        for old_entitlement, new_role in legacy_roles.items():
            spark.sql(f"""
                INSERT INTO {gov}.user_role_assignments
                SELECT old.principal, '{new_role}', TRUE, current_timestamp()
                FROM {legacy_table} old
                WHERE old.entitlement_type = '{old_entitlement}'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM {gov}.user_role_assignments existing
                      WHERE LOWER(existing.principal) = LOWER(old.principal)
                        AND existing.role_name = '{new_role}'
                  )
            """)

    def has_role(role_name: str) -> str:
        return f"""
            EXISTS (
                SELECT 1
                FROM {gov}.user_role_assignments r
                WHERE LOWER(r.principal) = LOWER(CURRENT_USER())
                  AND r.role_name = '{role_name}'
                  AND r.is_active = TRUE
            )
        """

    admin_check = has_role("t12_admins")

    spark.sql(f"""
        CREATE OR REPLACE FUNCTION {gov}.fn_filter_geo(
            p_country STRING,
            p_city_id BIGINT
        )
        RETURNS BOOLEAN
        RETURN
            {admin_check}
            OR EXISTS (
                SELECT 1
                FROM {gov}.geo_entitlements e
                WHERE LOWER(e.principal) = LOWER(CURRENT_USER())
                  AND (
                      e.access_level = 'ADMIN'
                      OR (
                          e.access_level = 'COUNTRY'
                          AND e.country = p_country
                          AND e.city_id IS NULL
                      )
                      OR (
                          e.access_level = 'CITY'
                          AND e.country = p_country
                          AND e.city_id = p_city_id
                      )
                  )
            )
    """)

    mask_defs = {
        "fn_mask_guest_email": (
            "STRING", "STRING",
            f"""CASE
                WHEN {has_role('t12_admins')}
                  OR {has_role('t12_guest_pii_readers')} THEN val
                WHEN val IS NULL THEN NULL
                ELSE CONCAT('***@', ELEMENT_AT(SPLIT(val, '@'), -1))
            END"""
        ),
        "fn_mask_guest_name": (
            "STRING", "STRING",
            f"""CASE
                WHEN {has_role('t12_admins')}
                  OR {has_role('t12_guest_pii_readers')} THEN val
                WHEN val IS NULL THEN NULL
                ELSE CONCAT(LEFT(val, 1), '***')
            END"""
        ),
        "fn_mask_host_email": (
            "STRING", "STRING",
            f"""CASE
                WHEN {has_role('t12_admins')}
                  OR {has_role('t12_host_pii_readers')} THEN val
                WHEN val IS NULL THEN NULL
                ELSE CONCAT('***@', ELEMENT_AT(SPLIT(val, '@'), -1))
            END"""
        ),
        "fn_mask_host_name": (
            "STRING", "STRING",
            f"""CASE
                WHEN {has_role('t12_admins')}
                  OR {has_role('t12_host_pii_readers')} THEN val
                WHEN val IS NULL THEN NULL
                ELSE CONCAT(LEFT(val, 1), '***')
            END"""
        ),
        "fn_mask_payment_amount": (
            "DOUBLE", "DOUBLE",
            f"""CASE
                WHEN {has_role('t12_admins')}
                  OR {has_role('t12_finance_readers')} THEN val
                ELSE NULL
            END"""
        ),
    }

    for fn, (arg_type, return_type, expression) in mask_defs.items():
        spark.sql(f"""
            CREATE OR REPLACE FUNCTION {gov}.{fn}(val {arg_type})
            RETURNS {return_type}
            RETURN {expression}
        """)

    row_filter_targets = [
        "fct_bookings", "fct_payments", "fct_booking_nights",
        "dim_property", "dim_city",
    ]

    for name in row_filter_targets:
        full = f"{gold}.{name}"
        if spark.catalog.tableExists(full):
            spark.sql(f"""
                ALTER MATERIALIZED VIEW {full}
                SET ROW FILTER {gov}.fn_filter_geo
                ON (country, city_id)
            """)

    mask_targets = {
        "fct_bookings": {
            "guest_email": "fn_mask_guest_email",
            "guest_name": "fn_mask_guest_name",
            "host_email": "fn_mask_host_email",
            "host_name": "fn_mask_host_name",
        },
        "fct_payments": {
            "payment_amount": "fn_mask_payment_amount",
        },
    }

    for table, cols in mask_targets.items():
        full = f"{gold}.{table}"
        if not spark.catalog.tableExists(full):
            continue
        actual = set(spark.table(full).columns)
        for col, fn in cols.items():
            if col in actual:
                spark.sql(f"""
                    ALTER MATERIALIZED VIEW {full}
                    ALTER COLUMN {col} SET MASK {gov}.{fn}
                """)

    tag_sql = [
        (f"{gold}.fct_bookings",
         "'data_layer'='gold', 'sensitivity'='confidential', 'data_domain'='booking'"),
        (f"{gold}.fct_payments",
         "'data_layer'='gold', 'sensitivity'='financial', 'data_domain'='payments'"),
        (f"{gold}.dim_property",
         "'data_layer'='gold', 'sensitivity'='internal', 'data_domain'='property'"),
        (f"{gold}.dim_city",
         "'data_layer'='gold', 'sensitivity'='public', 'data_domain'='geography'"),
    ]

    for full, tags in tag_sql:
        if spark.catalog.tableExists(full):
            spark.sql(f"ALTER MATERIALIZED VIEW {full} SET TAGS ({tags})")

    column_tags = {
        "fct_bookings": {
            "guest_email": "'sensitivity'='confidential', 'pii_type'='contact'",
            "guest_name": "'sensitivity'='confidential', 'pii_type'='identity'",
            "host_email": "'sensitivity'='confidential', 'pii_type'='contact'",
            "host_name": "'sensitivity'='confidential', 'pii_type'='identity'",
        },
        "fct_payments": {
            "payment_amount": "'sensitivity'='financial', 'pii_type'='financial'",
        },
    }

    for table, cols in column_tags.items():
        full = f"{gold}.{table}"
        if not spark.catalog.tableExists(full):
            continue
        actual = set(spark.table(full).columns)
        for col, tags in cols.items():
            if col in actual:
                spark.sql(f"""
                    ALTER MATERIALIZED VIEW {full}
                    ALTER COLUMN {col} SET TAGS ({tags})
                """)

    for schema in (
        cfg.bronze_schema, cfg.silver_schema, cfg.gold_schema,
        cfg.gov_schema, cfg.ops_schema,
    ):
        spark.sql(f"""
            ALTER SCHEMA {cat}.{schema}
            SET TAGS ('data_layer'='{schema}')
        """)

    print(f"Governance setup completed for {cat}.")
    print(f"Role assignments: {gov}.user_role_assignments")


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    env = sys.argv[1] if len(sys.argv) > 1 else None
    setup_governance(spark, env)
