"""Package 12 Unity Catalog governance setup.
Run after the Lakeflow pipeline creates Gold objects. Group creation is an account/workspace UI prerequisite.
"""
import sys
from pathlib import Path
from pyspark.sql import SparkSession
for _p in [Path.cwd(), *Path.cwd().parents]:
    if (_p / "config" / "config.py").exists():
        if str(_p) not in sys.path: sys.path.insert(0, str(_p))
        break
from config.config import get_config

def setup_governance(spark: SparkSession, environment: str | None = None):
    cfg = get_config(spark=spark, environment=environment)
    cat, gov, gold = cfg.catalog, f"{cfg.catalog}.gov", f"{cfg.catalog}.gold"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gov}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {gov}.geo_entitlements (
        principal STRING NOT NULL COMMENT 'Account user or group principal',
        country STRING COMMENT 'Country entitlement; grants all cities in country when city_id is null',
        city_id BIGINT COMMENT 'Optional city-level restriction',
        access_level STRING NOT NULL COMMENT 'ADMIN, COUNTRY, or CITY',
        updated_at TIMESTAMP)
        USING DELTA COMMENT 'Hierarchical country-to-city row entitlements.'""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {gov}.pii_entitlements (
        principal STRING NOT NULL, entitlement_type STRING NOT NULL,
        updated_at TIMESTAMP) USING DELTA COMMENT 'Separate guest, host and finance unmask entitlements.'""")

    spark.sql(f"""CREATE OR REPLACE FUNCTION {gov}.fn_filter_geo(p_country STRING, p_city_id BIGINT)
    RETURNS BOOLEAN
    RETURN IS_ACCOUNT_GROUP_MEMBER('t12_admins') OR EXISTS (
      SELECT 1 FROM {gov}.geo_entitlements e
      WHERE e.principal = CURRENT_USER()
        AND (e.access_level = 'ADMIN'
          OR (e.country = p_country AND e.city_id IS NULL)
          OR (e.country = p_country AND e.city_id = p_city_id))
    )""")

    def entitlement(ent_type):
        return f"EXISTS (SELECT 1 FROM {gov}.pii_entitlements e WHERE e.principal=CURRENT_USER() AND e.entitlement_type='{ent_type}')"
    mask_defs = {
      'fn_mask_guest_email': ('STRING','STRING', f"CASE WHEN IS_ACCOUNT_GROUP_MEMBER('t12_guest_pii_readers') OR {entitlement('GUEST_PII')} THEN val ELSE CASE WHEN val IS NULL THEN NULL ELSE CONCAT('***@', ELEMENT_AT(SPLIT(val,'@'),-1)) END END"),
      'fn_mask_guest_name': ('STRING','STRING', f"CASE WHEN IS_ACCOUNT_GROUP_MEMBER('t12_guest_pii_readers') OR {entitlement('GUEST_PII')} THEN val ELSE CASE WHEN val IS NULL THEN NULL ELSE CONCAT(LEFT(val,1),'***') END END"),
      'fn_mask_host_email': ('STRING','STRING', f"CASE WHEN IS_ACCOUNT_GROUP_MEMBER('t12_host_pii_readers') OR {entitlement('HOST_PII')} THEN val ELSE CASE WHEN val IS NULL THEN NULL ELSE CONCAT('***@', ELEMENT_AT(SPLIT(val,'@'),-1)) END END"),
      'fn_mask_host_name': ('STRING','STRING', f"CASE WHEN IS_ACCOUNT_GROUP_MEMBER('t12_host_pii_readers') OR {entitlement('HOST_PII')} THEN val ELSE CASE WHEN val IS NULL THEN NULL ELSE CONCAT(LEFT(val,1),'***') END END"),
      'fn_mask_payment_amount': ('DOUBLE','DOUBLE', f"CASE WHEN IS_ACCOUNT_GROUP_MEMBER('t12_finance_readers') OR {entitlement('FINANCIAL')} THEN val ELSE NULL END"),
    }
    for fn,(arg,ret,expr) in mask_defs.items():
        spark.sql(f"CREATE OR REPLACE FUNCTION {gov}.{fn}(val {arg}) RETURNS {ret} RETURN {expr}")

    # Attach hierarchical row filter to each Gold object exposing country and city_id.
    row_filter_targets = ['fct_bookings','fct_payments','fct_booking_nights','dim_property','dim_city']
    for name in row_filter_targets:
        full=f"{gold}.{name}"
        if spark.catalog.tableExists(full):
            spark.sql(f"ALTER MATERIALIZED VIEW {full} SET ROW FILTER {gov}.fn_filter_geo ON (country, city_id)")

    # Apply column masks only to columns actually present in Gold.
    mask_targets = {
      'fct_bookings': {'guest_email':'fn_mask_guest_email','guest_name':'fn_mask_guest_name','host_email':'fn_mask_host_email','host_name':'fn_mask_host_name'},
      'fct_payments': {'payment_amount':'fn_mask_payment_amount'},
    }
    for table, cols in mask_targets.items():
        full=f"{gold}.{table}"
        if not spark.catalog.tableExists(full): continue
        actual=set(spark.table(full).columns)
        for col, fn in cols.items():
            if col in actual:
                spark.sql(f"ALTER MATERIALIZED VIEW {full} ALTER COLUMN {col} SET MASK {gov}.{fn}")

    # Classification tags; governed tag policies/allowed values are provisioned in UC governance UI.
    tag_sql = [
      (f"{gold}.fct_bookings", "'data_layer'='gold', 'sensitivity'='confidential', 'data_domain'='booking'"),
      (f"{gold}.fct_payments", "'data_layer'='gold', 'sensitivity'='financial', 'data_domain'='payments'"),
      (f"{gold}.dim_property", "'data_layer'='gold', 'sensitivity'='internal', 'data_domain'='property'"),
      (f"{gold}.dim_city", "'data_layer'='gold', 'sensitivity'='public', 'data_domain'='geography'"),
    ]
    for full, tags in tag_sql:
        if spark.catalog.tableExists(full):
            spark.sql(f"ALTER MATERIALIZED VIEW {full} SET TAGS ({tags})")
    # Apply sensitivity classification to the actual exposed columns.
    column_tags = {
      'fct_bookings': {
        'guest_email': "'sensitivity'='confidential', 'pii_type'='contact'",
        'guest_name': "'sensitivity'='confidential', 'pii_type'='identity'",
        'host_email': "'sensitivity'='confidential', 'pii_type'='contact'",
        'host_name': "'sensitivity'='confidential', 'pii_type'='identity'",
      },
      'fct_payments': {'payment_amount': "'sensitivity'='financial', 'pii_type'='financial'"},
    }
    for table, cols in column_tags.items():
        full=f"{gold}.{table}"
        if not spark.catalog.tableExists(full): continue
        actual=set(spark.table(full).columns)
        for col, tags in cols.items():
            if col in actual:
                spark.sql(f"ALTER MATERIALIZED VIEW {full} ALTER COLUMN {col} SET TAGS ({tags})")

    for schema in (cfg.bronze_schema, cfg.silver_schema, cfg.gold_schema, cfg.gov_schema, cfg.ops_schema):
        spark.sql(f"ALTER SCHEMA {cat}.{schema} SET TAGS ('data_layer'='{schema}')")

    print(f"Governance setup completed for {cat}. Ensure governed tag policies and group memberships are configured in the UI.")

if __name__ == '__main__':
    spark=SparkSession.builder.getOrCreate()
    env=sys.argv[1] if len(sys.argv)>1 else None
    setup_governance(spark, env)
