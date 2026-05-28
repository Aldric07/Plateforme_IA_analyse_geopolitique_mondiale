import polars as pl
from pathlib import Path
import duckdb

from src.scrapers.data_cleaning import clean_world_happiness_dataset, report_cleaning_summary
from src.utils.config_loader import load_config

# =========================
# LOAD CONFIG
# =========================
config = load_config()

RAW_PATH = config["storage"]["raw_data_path"]
DB_PATH  = config["database"]["path"]

# =========================
# COLUMN NAME MAPPING
# =========================
# Le CSV du WHR change de noms de colonnes selon les années.
# Ce mapping couvre toutes les versions connues (2015-2024).
# Clé = nom normalisé dans notre schéma, valeurs = noms possibles dans le CSV.
COLUMN_ALIASES: dict[str, list[str]] = {
    "country":         ["Country name", "Country", "country"],
    "year":            ["year", "Year"],
    "happiness_score": ["Life Ladder", "Happiness Score", "Ladder score", "Score"],
    "social_support":  ["Social support", "Social Support", "Family"],
    "life_expectancy": ["Healthy life expectancy at birth", "Life Expectancy", "Health (Life Expectancy)"],
    "freedom":         ["Freedom to make life choices", "Freedom"],
    "generosity":      ["Generosity"],
    "corruption":      ["Perceptions of corruption", "Corruption", "Trust (Government Corruption)"],
}

# Colonnes obligatoires — le pipeline s'arrête si elles sont absentes
REQUIRED_COLUMNS = ["country", "year", "happiness_score"]

# =========================
# COUNTRY CODE MAPPING (ISO 3166-1 alpha-3)
# =========================
# Permet la jointure propre avec World Bank (qui utilise country_code).
# Liste non exhaustive — à enrichir selon les pays présents dans ton CSV.
COUNTRY_CODE_MAP: dict[str, str] = {
    "Afghanistan": "AFG", "Albania": "ALB", "Algeria": "DZA",
    "Argentina": "ARG", "Armenia": "ARM", "Australia": "AUS",
    "Austria": "AUT", "Azerbaijan": "AZE", "Bangladesh": "BGD",
    "Belarus": "BLR", "Belgium": "BEL", "Benin": "BEN",
    "Bolivia": "BOL", "Bosnia and Herzegovina": "BIH", "Botswana": "BWA",
    "Brazil": "BRA", "Bulgaria": "BGR", "Burkina Faso": "BFA",
    "Cambodia": "KHM", "Cameroon": "CMR", "Canada": "CAN",
    "Chad": "TCD", "Chile": "CHL", "China": "CHN",
    "Colombia": "COL", "Congo (Brazzaville)": "COG", "Congo (Kinshasa)": "COD",
    "Costa Rica": "CRI", "Croatia": "HRV", "Cyprus": "CYP",
    "Czech Republic": "CZE", "Czechia": "CZE", "Denmark": "DNK",
    "Dominican Republic": "DOM", "Ecuador": "ECU", "Egypt": "EGY",
    "El Salvador": "SLV", "Estonia": "EST", "Ethiopia": "ETH",
    "Finland": "FIN", "France": "FRA", "Gabon": "GAB",
    "Georgia": "GEO", "Germany": "DEU", "Ghana": "GHA",
    "Greece": "GRC", "Guatemala": "GTM", "Guinea": "GIN",
    "Haiti": "HTI", "Honduras": "HND", "Hong Kong S.A.R. of China": "HKG",
    "Hungary": "HUN", "Iceland": "ISL", "India": "IND",
    "Indonesia": "IDN", "Iran": "IRN", "Iraq": "IRQ",
    "Ireland": "IRL", "Israel": "ISR", "Italy": "ITA",
    "Ivory Coast": "CIV", "Jamaica": "JAM", "Japan": "JPN",
    "Jordan": "JOR", "Kazakhstan": "KAZ", "Kenya": "KEN",
    "Kosovo": "XKX", "Kuwait": "KWT", "Kyrgyzstan": "KGZ",
    "Laos": "LAO", "Latvia": "LVA", "Lebanon": "LBN",
    "Lesotho": "LSO", "Liberia": "LBR", "Libya": "LBY",
    "Lithuania": "LTU", "Luxembourg": "LUX", "Madagascar": "MDG",
    "Malawi": "MWI", "Malaysia": "MYS", "Mali": "MLI",
    "Malta": "MLT", "Mauritania": "MRT", "Mauritius": "MUS",
    "Mexico": "MEX", "Moldova": "MDA", "Mongolia": "MNG",
    "Montenegro": "MNE", "Morocco": "MAR", "Mozambique": "MOZ",
    "Myanmar": "MMR", "Namibia": "NAM", "Nepal": "NPL",
    "Netherlands": "NLD", "New Zealand": "NZL", "Nicaragua": "NIC",
    "Niger": "NER", "Nigeria": "NGA", "North Cyprus": "CYN",
    "North Macedonia": "MKD", "Norway": "NOR", "Pakistan": "PAK",
    "Palestinian Territories": "PSE", "Panama": "PAN", "Paraguay": "PRY",
    "Peru": "PER", "Philippines": "PHL", "Poland": "POL",
    "Portugal": "PRT", "Romania": "ROU", "Russia": "RUS",
    "Rwanda": "RWA", "Saudi Arabia": "SAU", "Senegal": "SEN",
    "Serbia": "SRB", "Sierra Leone": "SLE", "Slovakia": "SVK",
    "Slovenia": "SVN", "Somalia": "SOM", "South Africa": "ZAF",
    "South Korea": "KOR", "South Sudan": "SSD", "Spain": "ESP",
    "Sri Lanka": "LKA", "Sudan": "SDN", "Sweden": "SWE",
    "Switzerland": "CHE", "Syria": "SYR", "Taiwan Province of China": "TWN",
    "Tajikistan": "TJK", "Tanzania": "TZA", "Thailand": "THA",
    "Togo": "TGO", "Trinidad and Tobago": "TTO", "Tunisia": "TUN",
    "Turkey": "TUR", "Turkmenistan": "TKM", "Uganda": "UGA",
    "Ukraine": "UKR", "United Arab Emirates": "ARE", "United Kingdom": "GBR",
    "United States": "USA", "Uruguay": "URY", "Uzbekistan": "UZB",
    "Venezuela": "VEN", "Vietnam": "VNM", "Yemen": "YEM",
    "Zambia": "ZMB", "Zimbabwe": "ZWE",
}


# =========================
# LOAD DATA
# =========================
def load_world_happiness_data() -> pl.DataFrame:
    """Charge le CSV World Happiness Report."""
    file_path = config["sources"]["world_happiness"]["path"]
    df = pl.read_csv(file_path, infer_schema_length=10000)
    print(f"  → Loaded {df.shape[0]} rows, {df.shape[1]} columns")
    print(f"  → CSV columns: {df.columns}")
    return df


# =========================
# RESOLVE COLUMNS
# =========================
def resolve_columns(df: pl.DataFrame) -> dict[str, str]:
    """
    Résout les noms de colonnes réels du CSV vers notre schéma normalisé.
    Retourne un dict {nom_normalisé: nom_dans_csv}.
    Lève une erreur claire si une colonne obligatoire est introuvable.
    """
    csv_columns = set(df.columns)
    resolved: dict[str, str] = {}

    for target_name, aliases in COLUMN_ALIASES.items():
        found = next((a for a in aliases if a in csv_columns), None)

        if found:
            resolved[target_name] = found
        elif target_name in REQUIRED_COLUMNS:
            raise ValueError(
                f"Colonne obligatoire '{target_name}' introuvable dans le CSV.\n"
                f"Alias testés : {aliases}\n"
                f"Colonnes disponibles : {sorted(csv_columns)}"
            )
        else:
            print(f"  ⚠ Colonne optionnelle '{target_name}' absente — ignorée.")

    return resolved


# =========================
# TRANSFORM + NORMALIZATION
# =========================
def transform_world_happiness(df: pl.DataFrame) -> pl.DataFrame:
    """
    Nettoie et standardise le dataset pour les jointures avec World Bank.

    Changements vs version initiale :
    - Résolution dynamique des noms de colonnes (multi-années)
    - Ajout de country_code (ISO 3166) pour la jointure sur World Bank
    - Suppression de gdp_per_capita (déjà dans World Bank → évite doublon au join)
    - Déduplication sur (country, year)
    """
    resolved = resolve_columns(df)
    print(f"  → Column mapping: {resolved}")

    # Sélection et renommage dynamiques
    select_exprs = [
        pl.col(csv_col).alias(norm_name)
        for norm_name, csv_col in resolved.items()
    ]
    df = df.select(select_exprs)

    # Nettoyage de base
    df = df.filter(
        pl.col("country").is_not_null() &
        pl.col("year").is_not_null() &
        pl.col("happiness_score").is_not_null()
    )

    df = df.with_columns(
        pl.col("year").cast(pl.Int32)
    )

    # Dédoublonnage
    df = df.unique(subset=["country", "year"])

    # Ajout du country_code ISO 3166 pour la jointure avec World Bank
    country_code_series = df["country"].map_elements(
        lambda c: COUNTRY_CODE_MAP.get(c, None),
        return_dtype=pl.Utf8
    )
    df = df.with_columns(country_code_series.alias("country_code"))

    # Log des pays non mappés (utile pour enrichir COUNTRY_CODE_MAP)
    unmapped = df.filter(pl.col("country_code").is_null())["country"].unique().to_list()
    if unmapped:
        print(f"  ⚠ Pays sans code ISO ({len(unmapped)}) : {sorted(unmapped)}")

    # Réordonnancement : clés de jointure en premier
    key_cols   = ["country", "country_code", "year"]
    value_cols = [c for c in df.columns if c not in key_cols]
    df = df.select(key_cols + value_cols)

    return df


# =========================
# SAVE RAW DATA
# =========================
def save_raw_data(df: pl.DataFrame) -> None:
    Path(RAW_PATH).mkdir(parents=True, exist_ok=True)
    output_path = f"{RAW_PATH}/world_happiness.csv"
    df.write_csv(output_path)
    print(f"  → Raw dataset saved: {output_path}")


def save_to_duckdb(df: pl.DataFrame) -> None:
    """
    Sauvegarde le DataFrame `df` dans DuckDB en effectuant un upsert
    sur (country_code, year) via MERGE.
    """
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(DB_PATH)

    try:
        cols = df.columns
        col_defs = []
        for col in cols:
            dtype = df.schema[col]
            if dtype == pl.Int32 or dtype == pl.Int64:
                sql_type = "INTEGER"
            elif dtype == pl.Float64 or dtype == pl.Float32:
                sql_type = "DOUBLE"
            else:
                sql_type = "VARCHAR"
            col_defs.append(f"{col} {sql_type}")

        pk = "country, year"
        # Si la table existe mais a un schéma incompatible (ex: NOT NULL
        # sur country_code), on la recrée proprement. world_happiness contient
        # généralement peu de lignes brutes donc le DROP est acceptable.
        conn.execute("DROP TABLE IF EXISTS world_happiness")

        conn.execute(f"""
            CREATE TABLE world_happiness (
                {', '.join(col_defs)},
                PRIMARY KEY ({pk})
            )
        """)

        # Ajouter colonnes manquantes si nécessaire
        existing_cols = {
            row[0] for row in
            conn.execute("SELECT column_name FROM information_schema.columns "
                         "WHERE table_name = 'world_happiness'").fetchall()
        }
        for col in cols:
            if col not in existing_cols:
                conn.execute(f"ALTER TABLE world_happiness ADD COLUMN {col} DOUBLE")
                print(f"    + Colonne ajoutée : {col}")

        # MERGE depuis la vue temporaire
        conn.register("df_view", df.to_arrow())

        pk_cols = ["country", "year"]
        non_pk_cols = [c for c in cols if c not in pk_cols]
        update_set = ", ".join([f"{c} = source.{c}" for c in non_pk_cols]) if non_pk_cols else ""
        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"source.{c}" for c in cols])
        on_clause = " AND ".join([f"target.{c} = source.{c}" for c in pk_cols])

        merge_sql = f"""
            MERGE INTO world_happiness AS target
            USING df_view AS source
            ON {on_clause}
            WHEN MATCHED THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
                INSERT ({insert_cols}) VALUES ({insert_vals})
        """

        conn.execute(merge_sql)
        count = conn.execute("SELECT COUNT(*) FROM world_happiness").fetchone()[0]
        print(f"  → DuckDB : {count} lignes dans world_happiness")

    finally:
        conn.close()


# =========================
# DATA QUALITY CHECK
# =========================
def data_quality_check(df: pl.DataFrame) -> None:
    print("\n=== DATA QUALITY ===")
    print(f"Shape         : {df.shape}")
    print(f"Columns       : {df.columns}")
    print(f"Null counts   :\n{df.null_count()}")
    mapped = df.filter(pl.col("country_code").is_not_null()).shape[0]
    total  = df.shape[0]
    print(f"ISO mapped    : {mapped}/{total} rows ({mapped/total*100:.1f}%)")
    print(f"\nSample:\n{df.head()}")


# =========================
# PIPELINE ENTRY POINT
# =========================
def run_pipeline() -> None:
    print("Loading World Happiness Report...")
    df = load_world_happiness_data()

    print("Transforming dataset...")
    df = transform_world_happiness(df)
    df = clean_world_happiness_dataset(df)
    report_cleaning_summary(df, "World Happiness")

    data_quality_check(df)

    print("Saving raw data...")
    save_raw_data(df)

    print("Saving to DuckDB...")
    save_to_duckdb(df)

    print("World Happiness ingestion completed successfully.")


if __name__ == "__main__":
    run_pipeline()