import sys
from pathlib import Path

# 1. Search upward from the current working directory (works in Databricks)
for _parent in [Path.cwd(), *Path.cwd().parents]:
    if (_parent / "config" / "config.py").exists():
        # Force your project root to the very front (index 0)
        if str(_parent) in sys.path:
            sys.path.remove(str(_parent))
        sys.path.insert(0, str(_parent))
        break

# 2. Clear both 'config' and 'config.config' from Python's cache
for _mod in ["config", "config.config"]:
    sys.modules.pop(_mod, None)

# 3. Import the freshly loaded module
from config.config import get_config
import config.config as cfg_mod

print("Loaded config from:", cfg_mod.__file__)



def setup_project(spark, environment=None):

    config = get_config(
        spark=spark,
        environment=environment
    )

    catalog = config.catalog

    schemas = [
        config.landing_schema,
        config.bronze_schema,
        config.silver_schema,
        config.gold_schema,
        config.gov_schema,
        config.ops_schema
    ]

    print(f"Setting up {config.environment.upper()}")

    # Create catalog
    spark.sql(f"""
        CREATE CATALOG IF NOT EXISTS `{catalog}`
    """)

    # Create schemas
    for schema in schemas:

        spark.sql(f"""
            CREATE SCHEMA IF NOT EXISTS
            `{catalog}`.`{schema}`
        """)

        print(f"Verified schema: {schema}")

    # Create managed volume
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS
        `{catalog}`.`{config.landing_schema}`.`{config.volume_name}`
    """)

    print("Setup completed successfully.")
    print(f"Catalog: {catalog}")

    return config

if __name__ == "__main__":
    config = setup_project(spark,"prod")

