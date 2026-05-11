import requests
import polars as pl
import duckdb
from pathlib import Path

from src.utils.config_loader import load_config


# Load configuration
config = load_config()

BASE_URL = config["sources"]["world_bank"]["base_url"]
RAW_PATH = config["storage"]["raw_data_path"]
DB_PATH = config["database"]["path"]


# Indicators
INDICATORS = {
    "unemployment": "SL.UEM.TOTL.ZS",
    "inflation": "FP.CPI.TOTL.ZG",
    "gdp": "NY.GDP.MKTP.CD",
    "gdp_per_capita": "NY.GDP.PCAP.CD",
    "population": "SP.POP.TOTL",
    "life_expectancy": "SP.DYN.LE00.IN",
    "internet_users": "IT.NET.USER.ZS",
    "tourism": "ST.INT.ARVL",
    "education": "SE.TER.ENRR",
    "renewable_energy": "EG.FEC.RNEW.ZS"
}


# Fetch data from API
def fetch_indicator_data(indicator_code):

    url = (
        f"{BASE_URL}country/all/indicator/"
        f"{indicator_code}?format=json&per_page=20000"
    )

    response = requests.get(url)

    if response.status_code != 200:
        raise Exception(
            f"API request failed: {response.status_code}"
        )

    data = response.json()

    return data[1]


# Transform API response
def transform_indicator_data(data, indicator_name):

    records = []

    for item in data:

        if item["value"] is None:
            continue

        records.append({
            "country": item["country"]["value"],
            "country_code": item["countryiso3code"],
            "year": int(item["date"]),
            indicator_name: item["value"]
        })

    return pl.DataFrame(records)


# Merge all indicators
def build_world_bank_dataset():

    merged_df = None

    for indicator_name, indicator_code in INDICATORS.items():

        print(f"Fetching {indicator_name}...")

        data = fetch_indicator_data(indicator_code)

        df = transform_indicator_data(data, indicator_name)

        # First dataframe
        if merged_df is None:
            merged_df = df

        else:
           merged_df = merged_df.join(
                df.select(["country", "country_code", "year", indicator_name]),
                on=["country", "country_code", "year"],
                how="outer",
                suffix=f"_{indicator_name}"
            )

    return merged_df


# Save raw CSV
def save_raw_data(df):

    Path(RAW_PATH).mkdir(parents=True, exist_ok=True)

    output_path = f"{RAW_PATH}/world_bank_dataset.csv"

    df.write_csv(output_path)

    print(f"Dataset saved to: {output_path}")


# Save to DuckDB
def save_to_duckdb(df):

    Path("data/database").mkdir(parents=True, exist_ok=True)

    conn = duckdb.connect(DB_PATH)

    conn.execute("DROP TABLE IF EXISTS world_bank_data")

    conn.execute("""
        CREATE TABLE world_bank_data AS
        SELECT * FROM df
    """)

    conn.close()

    print("Data saved to DuckDB")


# Main pipeline
def main():

    print("Building World Bank dataset...")

    df = build_world_bank_dataset()

    print(df.head())

    print("Saving raw data...")

    save_raw_data(df)

    print("Saving to DuckDB...")

    save_to_duckdb(df)

    print("Pipeline completed successfully.")


if __name__ == "__main__":
    main()