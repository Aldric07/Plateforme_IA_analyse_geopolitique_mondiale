import requests
import polars as pl
import duckdb
from pathlib import Path

from src.utils.config_loader import load_config


# =========================
# LOAD CONFIG
# =========================
config = load_config()

BASE_URL = config["sources"]["world_bank"]["base_url"]
RAW_PATH = config["storage"]["raw_data_path"]
DB_PATH  = config["database"]["path"]


# =========================
# INDICATORS
# =========================
INDICATORS = {
    "unemployment":     "SL.UEM.TOTL.ZS",
    "inflation":        "FP.CPI.TOTL.ZG",
    "gdp":              "NY.GDP.MKTP.CD",
    "gdp_per_capita":   "NY.GDP.PCAP.CD",
    "population":       "SP.POP.TOTL",
    "life_expectancy":  "SP.DYN.LE00.IN",
    "internet_users":   "IT.NET.USER.ZS",
    "tourism":          "ST.INT.ARVL",
    "education":        "SE.TER.ENRR",
    "renewable_energy": "EG.FEC.RNEW.ZS",
}

# Colonnes clés de jointure — ne doivent jamais être dupliquées
JOIN_KEYS = ["country", "country_code", "year"]


# =========================
# FETCH DATA
# =========================
def fetch_indicator_data(indicator_code: str) -> list:
    """Appelle l'API World Bank et retourne la liste brute."""
    url = (
        f"{BASE_URL}country/all/indicator/"
        f"{indicator_code}?format=json&per_page=20000"
    )
    response = requests.get(url, timeout=30)

    if response.status_code != 200:
        raise Exception(f"API request failed: {response.status_code} — {url}")

    return response.json()[1]


# =========================
# TRANSFORM DATA
# =========================
def transform_indicator_data(data: list, indicator_name: str) -> pl.DataFrame:
    """
    Transforme la réponse API en DataFrame Polars.

    ✅ Ne garde QUE les colonnes JOIN_KEYS + l'indicateur.
    C'est la clé pour éviter le DuplicateError : à la jointure,
    il n'y a aucune colonne parasite à renommer.
    """
    records = [
        {
            "country":      item["country"]["value"],
            "country_code": item["countryiso3code"],
            "year":         int(item["date"]),
            indicator_name: item["value"],
        }
        for item in data
        if item["value"] is not None
        and item["countryiso3code"]  # filtre les agrégats régionaux sans code ISO
    ]

    df = pl.DataFrame(records)

    # Dédoublonnage sur les clés
    df = df.unique(subset=JOIN_KEYS)

    # ✅ On ne garde que les colonnes strictement nécessaires
    return df.select(JOIN_KEYS + [indicator_name])


# =========================
# BUILD FINAL DATASET
# =========================
def build_world_bank_dataset() -> pl.DataFrame:
    """
    Construit le dataset final par jointures successives propres.

    Stratégie : chaque df indicator ne contient que [JOIN_KEYS + valeur].
    Le join sur JOIN_KEYS ne peut donc jamais produire de colonnes _right
    sur country/country_code/year — ces colonnes n'existent pas dans le df droit.
    """
    merged_df: pl.DataFrame | None = None

    for indicator_name, indicator_code in INDICATORS.items():
        print(f"  → Fetching {indicator_name}...")

        data = fetch_indicator_data(indicator_code)
        df   = transform_indicator_data(data, indicator_name)

        if merged_df is None:
            merged_df = df
        else:
            # full join sur les 3 clés uniquement.
            # df ne contient QUE [country, country_code, year, indicator_name]
            # → zéro colonne dupliquée possible côté droit.
            merged_df = merged_df.join(
                df,
                on=JOIN_KEYS,
                how="full",
                coalesce=True,   # ✅ fusionne les clés de jointure en une seule colonne
            )

    return merged_df


# =========================
# SAVE RAW CSV
# =========================
def save_raw_data(df: pl.DataFrame) -> None:
    Path(RAW_PATH).mkdir(parents=True, exist_ok=True)
    output_path = f"{RAW_PATH}/world_bank_dataset.csv"
    df.write_csv(output_path)
    print(f"  → Dataset saved: {output_path}")


# =========================
# SAVE TO DUCKDB
# =========================
def save_to_duckdb(df: pl.DataFrame) -> None:
    Path("data/database").mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(DB_PATH)
    conn.execute("DROP TABLE IF EXISTS world_bank_data")
    conn.execute("CREATE TABLE world_bank_data AS SELECT * FROM df")
    conn.close()
    print("  → Data saved to DuckDB")


# =========================
# DATA QUALITY CHECK
# =========================
def data_quality_check(df: pl.DataFrame) -> None:
    print("\n=== DATA QUALITY ===")
    print(f"Shape      : {df.shape}")
    print(f"Columns    : {df.columns}")
    print(f"\nNull counts:\n{df.null_count()}")
    print(f"\nSample:\n{df.head()}")


# =========================
# MAIN
# =========================
def main() -> None:
    print("Building World Bank dataset...")
    df = build_world_bank_dataset()

    data_quality_check(df)

    print("\nSaving raw data...")
    save_raw_data(df)

    print("\nSaving to DuckDB...")
    save_to_duckdb(df)

    print("\nPipeline completed successfully.")


if __name__ == "__main__":
    main()