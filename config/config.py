import os
from dataclasses import dataclass


# --------------------------------------------------
# PROJECT CONSTANTS
# --------------------------------------------------

PROJECT_NAME = "mohit_meridian_stays"
TRAINEE_NUMBER = "07"

SOURCE_CATALOG = "databricks_wanderbricks_dataset_dais_2025"
SOURCE_SCHEMA = "wanderbricks"

DEFAULT_ENVIRONMENT = "dev"

ENVIRONMENT_CATALOGS = {
    "dev": "meridian_t07_dev",
    "test": "meridian_t07_test",
    "prod": "meridian_t07_prod"
}


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

@dataclass(frozen=True)
class ProjectConfig:

    environment: str
    catalog: str

    source_catalog: str
    source_schema: str

    landing_schema: str = "landing"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    gov_schema: str = "gov"
    ops_schema: str = "ops"

    volume_name: str = "raw_files"


# --------------------------------------------------
# ENVIRONMENT RESOLUTION
# --------------------------------------------------

def resolve_environment(spark=None, environment=None):

    # Priority 1: Explicit function argument
    if environment:
        selected = environment

    else:
        selected = None

        # Priority 2: DAB or manually supplied Spark configuration
        if spark is not None:
            try:
                selected = spark.conf.get(
                    "project.environment",
                    None
                )
            except Exception:
                selected = None

        # Priority 3: Environment variable
        if not selected:
            selected = os.getenv("PROJECT_ENV")

        # Priority 4: Default DEV
        if not selected:
            selected = DEFAULT_ENVIRONMENT

    selected = selected.lower().strip()

    if selected not in ENVIRONMENT_CATALOGS:
        raise ValueError(
            f"Invalid environment '{selected}'. "
            f"Allowed: {list(ENVIRONMENT_CATALOGS)}"
        )

    return selected


# --------------------------------------------------
# GET PROJECT CONFIGURATION
# --------------------------------------------------

def get_config(spark=None, environment=None):

    env = resolve_environment(
        spark=spark,
        environment=environment
    )

    return ProjectConfig(
        environment=env,
        catalog=ENVIRONMENT_CATALOGS[env],
        source_catalog=SOURCE_CATALOG,
        source_schema=SOURCE_SCHEMA
    )


# --------------------------------------------------
# TABLE HELPERS
# --------------------------------------------------

def get_table(config, layer, table):

    allowed_layers = {
        "landing", "bronze", "silver",
        "gold", "gov", "ops"
    }

    if layer not in allowed_layers:
        raise ValueError(f"Invalid layer: {layer}")

    return f"{config.catalog}.{layer}.{table}"


def get_source_table(config, table):

    return (
        f"{config.source_catalog}."
        f"{config.source_schema}.{table}"
    )


def get_volume_path(config):

    return (
        f"/Volumes/{config.catalog}/"
        f"{config.landing_schema}/"
        f"{config.volume_name}/"
    )