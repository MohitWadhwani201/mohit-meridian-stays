from config import get_config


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
    config = setup_project(spark)

