import polars as pl
from pathlib import Path

from src.utils.config_loader import load_config

# Load config
config = load_config()

RAW_PATH = config["storage"]["raw_data_path"]


# LOAD DATA
def load_world_happiness_data():
    """
    Load World Happiness Report CSV
    """
    file_path = config["sources"]["world_happiness"]["path"]

    df = pl.read_csv(file_path)

    return df


# TRANSFORM + NORMALIZATION
def transform_world_happiness(df):
    """
    Clean + standardize dataset for joins with World Bank
    """

    df = df.select([
        pl.col("country").alias("country"),
        pl.col("Year").alias("year"),

        # Target variable
        pl.col("Life Ladder").alias("happiness_score"),

        # Key explanatory variables
        pl.col("Log GDP per capita").alias("gdp_per_capita"),
        pl.col("Social support").alias("social_support"),
        pl.col("Healthy life expectancy at birth").alias("life_expectancy"),
        pl.col("Freedom to make life choices").alias("freedom"),
        pl.col("Generosity").alias("generosity"),
        pl.col("Perceptions of corruption").alias("corruption"),
    ])


    # CLEANING


    df = df.filter(
        pl.col("country").is_not_null() &
        pl.col("year").is_not_null()
    )

    df = df.with_columns([
        pl.col("year").cast(pl.Int32)
    ])

    return df


# RAW STORAGE
def save_raw_data(df):
    """
    Save raw standardized dataset (for traceability)
    """

    Path(RAW_PATH).mkdir(parents=True, exist_ok=True)

    output_path = f"{RAW_PATH}/world_happiness.csv"

    df.write_csv(output_path)

    print(f"[OK] Raw dataset saved → {output_path}")


# QUALITY CHECKS (IMPORTANT)
def data_quality_check(df):
    """
    Basic validation before joining with other sources
    """

    print("\n--- DATA QUALITY CHECK ---")

    print("Null values per column:")
    print(df.null_count())

    print("\nShape:")
    print(df.shape)

    print("\nSample:")
    print(df.head())


# PIPELINE ENTRY POINT
def run_pipeline():

    print("Loading World Happiness Report...")

    df = load_world_happiness_data()

    print("Transforming dataset...")

    df = transform_world_happiness(df)

    data_quality_check(df)

    print("Saving raw data...")

    save_raw_data(df)

    print("World Happiness ingestion completed successfully.")


if __name__ == "__main__":
    run_pipeline()