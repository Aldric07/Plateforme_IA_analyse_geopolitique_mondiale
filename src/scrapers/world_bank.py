import json
import time
import hashlib
import requests
import polars as pl
import duckdb
from pathlib import Path
from datetime import datetime

from src.scrapers.data_cleaning import clean_world_bank_dataset, report_cleaning_summary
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
# Chaque indicateur est mappé à son code World Bank API.
# Alignés exactement sur les prompts prédéfinis de prompt_router.py.
# =========================
INDICATORS = {
    # Prompts World Bank directs
    "gdp_per_capita":   "NY.GDP.PCAP.CD",   # → highest_gdp_per_capita
    "population":       "SP.POP.TOTL",       # → least_populated
    "renewable_energy": "EG.FEC.RNEW.ZS",   # → renewable_energy_leaders
    "internet_users":   "IT.NET.USER.ZS",   # → most_connected_countries
    "tourism":          "ST.INT.ARVL",       # → most_touristic_countries

    # Prompts mixtes (WB + WHR) — score qualité de vie
    "life_expectancy":  "SP.DYN.LE00.IN",   # → best_quality_of_life (25%)
    "gdp":              "NY.GDP.MKTP.CD",    # contexte général

    # Indicateurs additionnels utiles pour futurs prompts
    "unemployment":     "SL.UEM.TOTL.ZS",
    "inflation":        "FP.CPI.TOTL.ZG",
    "education":        "SE.TER.ENRR",
    
    # Proxies géopolitiques supplémentaires
    "net_migration":    "SM.POP.NETM",      # flux migratoires nets
    "poverty_rate":     "SI.POV.DDAY",      # pauvreté extrême (%)
    "child_mortality":  "SP.DYN.IMRT.IN",   # mortalité infantile pour 1 000 naissances
    "battle_deaths":    "VC.BTL.DETH",      # décès liés aux conflits armés
    "gini_index":       "SI.POV.GINI",      # inégalité de revenu
    "urban_population": "SP.URB.TOTL.IN.ZS", # urbains (% population)
}

JOIN_KEYS = ["country", "country_code", "year"]

# =========================
# FILTRE : VRAIS PAYS SEULEMENT
# L'API World Bank retourne aussi des agrégats régionaux (World, Euro area…)
# On les filtre en excluant les codes ISO connus comme agrégats.
# =========================
AGGREGATE_CODES = {
    # Agrégats géographiques World Bank
    "WLD","AFE","AFW","ARB","EAP","EAR","EAS","ECA","ECS","EUU","EMU",
    "LAC","LCN","MEA","MNA","NAC","SAS","SSA","SSF",
    # Agrégats par niveau de revenu
    "HIC","MIC","LIC","LMC","UMC","LMY",
    # Agrégats administratifs / classification WB
    "CEB","CSS","FCS","HPC","IBD","IBT","IDA","IDB","IDX","OED","OSS",
    "PRE","PSS","PST","SST","TEA","TEC","TLA","TMN","TSA","TSS","LDC","LTE",
    # Territoires non souverains sans feature sur la carte 110m
    "CHI",
}

def is_real_country(country_code: str) -> bool:
    """Retourne True si le code ISO est un vrai pays (pas un agrégat régional)."""
    if not country_code or len(country_code) != 3:
        return False
    return country_code not in AGGREGATE_CODES


# =========================
# CACHE (24h)
# Évite de re-fetcher l'API à chaque run.
# Clé = hash(indicator_code) → fichier JSON dans RAW_PATH/world_bank/cache/
# =========================
CACHE_TTL = 86400  # 24 heures
CACHE_DIR  = Path(RAW_PATH) / "world_bank" / "cache"

def _cache_path(indicator_code: str) -> Path:
    key = hashlib.md5(indicator_code.encode()).hexdigest()
    return CACHE_DIR / f"{key}.json"

def _cache_is_valid(path: Path) -> bool:
    if not path.exists():
        return False
    return (time.time() - path.stat().st_mtime) < CACHE_TTL

def _save_cache(path: Path, data: list) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f)

def _load_cache(path: Path) -> list:
    with open(path) as f:
        return json.load(f)


# =========================
# FETCH DATA
# =========================
def fetch_indicator_data(indicator_code: str) -> list:
    """
    Appelle l'API World Bank avec cache 24h.

    Améliorations vs v1 :
    - Cache local : évite 10 appels HTTP à chaque run
    - Retry sur erreur réseau (3 tentatives)
    - Gestion explicite des codes d'erreur API
    """
    cache_file = _cache_path(indicator_code)

    if _cache_is_valid(cache_file):
        data = _load_cache(cache_file)
        print(f"    [CACHE] {indicator_code} ({len(data)} lignes)")
        return data

    url = f"{BASE_URL}country/all/indicator/{indicator_code}?format=json&per_page=20000"
    print(f"    [FETCH] {indicator_code}...")

    for attempt in range(3):
        try:
            response = requests.get(url, timeout=30)

            if response.status_code == 429:
                wait = 30 * (attempt + 1)
                print(f"    ⚠ Rate limit — pause {wait}s...")
                time.sleep(wait)
                continue

            if response.status_code != 200:
                raise Exception(f"HTTP {response.status_code} — {url}")

            data = response.json()

            # L'API retourne [metadata, data] — data peut être None si indicateur vide
            if len(data) < 2 or data[1] is None:
                print(f"    ⚠ Aucune donnée pour {indicator_code}")
                return []

            result = data[1]
            _save_cache(cache_file, result)
            print(f"    → {len(result)} lignes brutes")
            return result

        except requests.exceptions.Timeout:
            print(f"    ⚠ Timeout (tentative {attempt+1}/3)...")
            time.sleep(5)
        except Exception as e:
            print(f"    ✗ Erreur : {e}")
            if attempt == 2:
                return []
            time.sleep(3)

    return []


# =========================
# TRANSFORM DATA
# =========================
def transform_indicator_data(data: list, indicator_name: str) -> pl.DataFrame:
    """
    Transforme la réponse API en DataFrame Polars.

    Améliorations vs v1 :
    - Filtre les agrégats régionaux (World, Euro area, etc.)
    - Filtre les années aberrantes (< 1960 ou > année courante)
    - Cast explicite des types pour DuckDB
    """
    current_year = datetime.now().year

    records = []
    for item in data:
        cc = item.get("countryiso3code", "")

        # ── Filtre agrégats régionaux ──────────────────────────────
        if not is_real_country(cc):
            continue

        value = item.get("value")
        if value is None:
            continue

        try:
            year = int(item["date"])
        except (ValueError, KeyError):
            continue

        # Filtre années aberrantes
        if not (1960 <= year <= current_year):
            continue

        records.append({
            "country":      item["country"]["value"],
            "country_code": cc,
            "year":         year,
            indicator_name: float(value),
        })

    if not records:
        # Retourne un DataFrame vide avec le bon schéma
        return pl.DataFrame({
            "country":      pl.Series([], dtype=pl.Utf8),
            "country_code": pl.Series([], dtype=pl.Utf8),
            "year":         pl.Series([], dtype=pl.Int32),
            indicator_name: pl.Series([], dtype=pl.Float64),
        })

    df = pl.DataFrame(records)
    df = df.with_columns(pl.col("year").cast(pl.Int32))
    df = df.unique(subset=JOIN_KEYS)

    return df.select(JOIN_KEYS + [indicator_name])


# =========================
# BUILD FINAL DATASET
# =========================
def build_world_bank_dataset() -> pl.DataFrame:
    """Construit le dataset final par jointures successives."""
    merged_df: pl.DataFrame | None = None

    for indicator_name, indicator_code in INDICATORS.items():
        print(f"  → {indicator_name}...")

        data = fetch_indicator_data(indicator_code)
        if not data:
            print(f"    ⚠ Ignoré (aucune donnée)")
            continue

        df = transform_indicator_data(data, indicator_name)
        if df.is_empty():
            continue

        if merged_df is None:
            merged_df = df
        else:
            merged_df = merged_df.join(df, on=JOIN_KEYS, how="full", coalesce=True)

    if merged_df is None:
        raise RuntimeError("Aucun indicateur collecté — vérifie ta connexion.")

    return merged_df


# =========================
# SAVE TO DUCKDB — UPSERT
# Remplace le DROP TABLE par un UPSERT propre :
# - conserve les données existantes
# - met à jour les lignes qui ont changé
# - insère les nouvelles lignes
# =========================
def save_to_duckdb(df: pl.DataFrame) -> None:
    """
    Sauvegarde avec UPSERT sur (country_code, year).

    Pourquoi pas DROP TABLE :
    - Si l'orchestrateur tourne en parallèle ou plante à mi-chemin,
      DROP TABLE laisse la BDD vide. L'UPSERT est atomique par ligne.
    - Permet des refreshs partiels sans perdre les autres données.
    """
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(DB_PATH)

    try:
        # Création de la table si elle n'existe pas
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

        pk = "country_code, year"
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS world_bank_data (
                {', '.join(col_defs)},
                PRIMARY KEY ({pk})
            )
        """)

        # Ajout des colonnes manquantes (si on ajoute un indicateur plus tard)
        existing_cols = {
            row[0] for row in
            conn.execute("SELECT column_name FROM information_schema.columns "
                         "WHERE table_name = 'world_bank_data'").fetchall()
        }
        for col in cols:
            if col not in existing_cols:
                conn.execute(f"ALTER TABLE world_bank_data ADD COLUMN {col} DOUBLE")
                print(f"    + Colonne ajoutée : {col}")

        # UPSERT : MERGE depuis une vue temporaire (évite l'erreur
        # "specify ON CONFLICT columns manually" si la table n'a pas
        # de contrainte UNIQUE/PRIMARY KEY définie)
        conn.register("df_view", df.to_arrow())

        cols = df.columns
        pk_cols = ["country_code", "year"]
        non_pk_cols = [c for c in cols if c not in pk_cols]

        if non_pk_cols:
            update_set = ", ".join([f"{c} = source.{c}" for c in non_pk_cols])
        else:
            update_set = ""

        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"source.{c}" for c in cols])

        on_clause = " AND ".join([f"target.{c} = source.{c}" for c in pk_cols])

        merge_sql = f"""
            MERGE INTO world_bank_data AS target
            USING df_view AS source
            ON {on_clause}
            WHEN MATCHED THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
                INSERT ({insert_cols}) VALUES ({insert_vals})
        """

        conn.execute(merge_sql)

        count = conn.execute("SELECT COUNT(*) FROM world_bank_data").fetchone()[0]
        print(f"  → DuckDB : {count} lignes dans world_bank_data")

    finally:
        conn.close()


# =========================
# SAVE RAW CSV
# =========================
def save_raw_data(df: pl.DataFrame) -> None:
    out_dir = Path(RAW_PATH) / "world_bank"
    out_dir.mkdir(parents=True, exist_ok=True)
    today = datetime.now().strftime("%Y-%m-%d")
    path  = out_dir / f"world_bank_{today}.csv"
    df.write_csv(path)
    print(f"  → CSV sauvegardé : {path}")


# =========================
# DATA QUALITY CHECK
# =========================
def data_quality_check(df: pl.DataFrame) -> None:
    print("\n=== DATA QUALITY — World Bank ===")
    print(f"Shape      : {df.shape}")
    print(f"Colonnes   : {df.columns}")
    print(f"Années     : {df['year'].min()} → {df['year'].max()}")
    print(f"Pays       : {df['country_code'].n_unique()} uniques")
    print(f"\nNulls :\n{df.null_count()}")

    # Couverture par indicateur (% de pays avec données récentes)
    print("\nCouverture 2020+ par indicateur :")
    recent = df.filter(pl.col("year") >= 2020)
    for col in df.columns:
        if col in JOIN_KEYS:
            continue
        n = recent.filter(pl.col(col).is_not_null())["country_code"].n_unique()
        print(f"  {col:20} : {n:3} pays")

    print(f"\nSample :\n{df.head(3)}")


# =========================
# MAIN
# =========================
def main() -> None:
    print("Building World Bank dataset...")
    t0 = time.time()

    df = build_world_bank_dataset()
    df = clean_world_bank_dataset(df)
    report_cleaning_summary(df, "World Bank")
    data_quality_check(df)

    print("\nSaving raw data...")
    save_raw_data(df)

    print("Saving to DuckDB...")
    save_to_duckdb(df)

    print(f"\nPipeline terminé en {time.time()-t0:.1f}s ✅")


if __name__ == "__main__":
    main()