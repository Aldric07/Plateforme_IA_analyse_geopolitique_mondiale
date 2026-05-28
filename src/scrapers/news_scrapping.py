import time
import json
import hashlib
from pathlib import Path
from datetime import datetime, timedelta
import os

import requests
import polars as pl
import duckdb
from dotenv import load_dotenv

from src.scrapers.data_cleaning import clean_newsapi_dataset, report_cleaning_summary
from src.utils.config_loader import load_config

load_dotenv()

# =========================
# LOAD CONFIG
# =========================
config = load_config()

RAW_PATH   = config["storage"]["raw_data_path"]
DB_PATH    = config["database"]["path"]

# Clé API dans .env
NEWS_API_KEY = os.getenv("NEWS_API_KEY")
if not NEWS_API_KEY:
    raise EnvironmentError(
        "NEWS_API_KEY manquante dans .env\n"
        "→ Inscris-toi sur https://newsapi.org et ajoute NEWS_API_KEY=ta_cle dans .env"
    )

BASE_URL    = "https://newsapi.org/v2/everything"
RATE_LIMIT  = 1.2     # secondes entre requêtes (plan gratuit : 500 req/jour)
CACHE_TTL   = 86400   # 24h
CACHE_DIR   = Path(RAW_PATH) / "newsapi" / "cache"
PAGE_SIZE   = 100     # max autorisé par NewsAPI

# =========================
# QUERIES GÉOPOLITIQUES
# =========================
# Chaque entrée = (query, pays associé)
# Queries en anglais pour maximiser les résultats
GEO_QUERIES: list[tuple[str, str]] = [
    # Conflits & tensions militaires
    ("ukraine russia war military",       "ukraine"),
    ("russia sanctions economy crisis",   "russia"),
    ("israel gaza war conflict",          "israel"),
    ("iran nuclear tensions",             "iran"),
    ("china taiwan military tension",     "china"),
    ("myanmar coup military junta",       "myanmar"),
    ("sudan conflict humanitarian",       "sudan"),

    # Crises économiques & sociales
    ("france inflation social protest",   "france"),
    ("germany recession economic crisis", "germany"),
    ("turkey inflation currency lira",    "turkey"),
    ("brazil economy political crisis",   "brazil"),
    ("india gdp economy growth",          "india"),
    ("pakistan economic crisis IMF",      "pakistan"),
    ("venezuela humanitarian crisis",     "venezuela"),

    # Signaux faibles & instabilité
    ("food crisis famine africa sahel",   "africa"),
    ("north korea missile nuclear",       "north korea"),
    ("ethiopia tigray conflict",          "ethiopia"),
    ("haiti gang violence instability",   "haiti"),
    ("united states political polarization", "united states"),
    ("europe energy crisis inflation",    "europe"),
]

# Fenêtre temporelle : 30 derniers jours (plan gratuit = 1 mois max)
DATE_FROM = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
DATE_TO   = datetime.now().strftime("%Y-%m-%d")


# =========================
# CACHE HELPERS
# =========================
def _cache_path(query: str) -> Path:
    key = hashlib.md5(f"{query}:{DATE_FROM}".encode()).hexdigest()
    return CACHE_DIR / f"{key}.json"


def _cache_is_valid(path: Path) -> bool:
    if not path.exists():
        return False
    return (time.time() - path.stat().st_mtime) < CACHE_TTL


def _save_cache(path: Path, data: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)


def _load_cache(path: Path) -> list[dict]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


# =========================
# FETCH ARTICLES
# =========================
def fetch_articles(query: str, country: str) -> list[dict]:
    """
    Récupère les articles NewsAPI pour une query géopolitique.

    Gestion :
    - Cache local 24h (préserve le quota de 500 req/jour)
    - Rate limiting entre chaque requête
    - Gestion des erreurs HTTP propre
    """
    cache_file = _cache_path(query)

    # ── Cache hit ─────────────────────────────────────────────────────
    if _cache_is_valid(cache_file):
        cached = _load_cache(cache_file)
        print(f"  → [CACHE] '{query}' ({len(cached)} articles)")
        return cached

    print(f"  → [FETCH] '{query}' ({country})...")

    params = {
        "q":          query,
        "from":       DATE_FROM,
        "to":         DATE_TO,
        "language":   "en",
        "sortBy":     "relevancy",
        "pageSize":   PAGE_SIZE,
        "apiKey":     NEWS_API_KEY,
    }

    records = []

    try:
        response = requests.get(BASE_URL, params=params, timeout=15)

        # ── Gestion des erreurs HTTP ───────────────────────────────────
        if response.status_code == 429:
            print(f"  ⚠ Quota NewsAPI atteint — pause 60s...")
            time.sleep(60)
            return []

        if response.status_code == 401:
            raise EnvironmentError("NEWS_API_KEY invalide ou expirée.")

        if response.status_code != 200:
            print(f"  ✗ Erreur {response.status_code} sur '{query}'")
            return []

        data     = response.json()
        articles = data.get("articles", [])

        for article in articles:

            published = article.get("publishedAt", "")

            # Normalisation date : "2024-01-15T10:30:00Z" → "2024-01-15"
            try:
                date_clean = datetime.strptime(
                    published[:10], "%Y-%m-%d"
                ).strftime("%Y-%m-%d")
            except Exception:
                date_clean = None

            records.append({
                "article_id":  hashlib.md5(
                                   (article.get("url", "") + query).encode()
                               ).hexdigest(),
                "query":       query,
                "country":     country,
                "title":       article.get("title", ""),
                "description": article.get("description", ""),
                "content":     (article.get("content") or "")[:2000],
                "source":      article.get("source", {}).get("name", ""),
                "author":      article.get("author", ""),
                "url":         article.get("url", ""),
                "date":        date_clean,
            })

        print(f"     → {len(records)} articles collectés")

    except EnvironmentError:
        raise
    except Exception as e:
        print(f"  ✗ Échec sur '{query}' : {e}")
        return []

    # ── Sauvegarde cache ──────────────────────────────────────────────
    if records:
        _save_cache(cache_file, records)

    # ── Rate limiting ─────────────────────────────────────────────────
    time.sleep(RATE_LIMIT)

    return records


# =========================
# RUN ALL QUERIES
# =========================
def fetch_all_queries() -> list[dict]:
    """
    Lance le fetch sur toutes les queries géopolitiques.
    Pause de 5s toutes les 10 queries pour préserver le quota.
    """
    all_records = []

    for i, (query, country) in enumerate(GEO_QUERIES):
        records = fetch_articles(query, country)
        all_records.extend(records)

        # Pause toutes les 10 queries
        if (i + 1) % 10 == 0:
            print(f"  → Pause 5s après {i+1} queries...")
            time.sleep(5)

    print(f"\n  → Total brut : {len(all_records)} articles")
    return all_records


# =========================
# TRANSFORM
# =========================
def transform_newsapi_data(all_records: list[dict]) -> pl.DataFrame:
    """
    Transforme les articles bruts en DataFrame Polars normalisé.
    Aligné sur le schéma unifié du projet (clés : country, year).
    """
    if not all_records:
        raise ValueError(
            "Aucun article collecté.\n"
            "Vérifie : (1) NEWS_API_KEY dans .env, "
            "(2) connexion internet, "
            "(3) quota non dépassé (500 req/jour)."
        )

    df = pl.DataFrame(
    all_records,
    schema={
        "article_id": pl.Utf8,
        "query": pl.Utf8,
        "country": pl.Utf8,
        "title": pl.Utf8,
        "description": pl.Utf8,
        "content": pl.Utf8,
        "source": pl.Utf8,
        "author": pl.Utf8,
        "url": pl.Utf8,
        "date": pl.Utf8,
    }
)

    # Typage
    df = df.with_columns(
    pl.col("date").cast(pl.Utf8).str.to_date("%Y-%m-%d", strict=False)
    )

    # Colonne year pour jointure avec World Bank / WHR
    df = df.with_columns(
        pl.col("date").dt.year().cast(pl.Int32).alias("year")
    )

    # Filtre les articles sans date ou sans titre
    df = df.filter(
        pl.col("date").is_not_null() &
        pl.col("title").is_not_null() &
        (pl.col("title") != "[Removed]")
    )

    # Dédoublonnage sur article_id (même article peut remonter sur 2 queries)
    df = df.unique(subset=["article_id"])

    # Réordonnancement : clés de jointure en premier
    key_cols   = ["country", "year"]
    other_cols = [c for c in df.columns if c not in key_cols]
    df = df.select(key_cols + other_cols)

    return df


# =========================
# SAVE RAW CSV
# =========================
def save_raw_data(df: pl.DataFrame) -> None:
    out_dir = Path(RAW_PATH) / "newsapi"
    out_dir.mkdir(parents=True, exist_ok=True)

    today    = datetime.now().strftime("%Y-%m-%d")
    csv_path = out_dir / f"newsapi_{today}.csv"

    df.write_csv(csv_path)
    print(f"  → Raw data saved: {csv_path}")


# =========================
# SAVE TO DUCKDB
# =========================
def save_to_duckdb(df: pl.DataFrame) -> None:
    Path("data/database").mkdir(parents=True, exist_ok=True)

    conn = duckdb.connect(DB_PATH)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS newsapi_articles (
            article_id  VARCHAR PRIMARY KEY,
            query       VARCHAR,
            country     VARCHAR,
            year        INTEGER,
            title       VARCHAR,
            description VARCHAR,
            content     VARCHAR,
            source      VARCHAR,
            author      VARCHAR,
            url         VARCHAR,
            date        DATE
        )
    """) 

    conn.register("df_view", df.to_arrow())

    # MERGE pour upsert propre sur article_id (évite les Duplicate key)
    cols = [
        "article_id","query","country","year","title","description",
        "content","source","author","url","date"
    ]
    pk_cols = ["article_id"]
    non_pk = [c for c in cols if c not in pk_cols]
    update_set = ", ".join([f"{c} = source.{c}" for c in non_pk])
    insert_cols = ", ".join(cols)
    insert_vals = ", ".join([f"source.{c}" for c in cols])
    on_clause = " AND ".join([f"target.{c} = source.{c}" for c in pk_cols])

    merge_sql = f"""
        MERGE INTO newsapi_articles AS target
        USING df_view AS source
        ON {on_clause}
        WHEN MATCHED THEN
            UPDATE SET {update_set}
        WHEN NOT MATCHED THEN
            INSERT ({insert_cols}) VALUES ({insert_vals})
    """

    conn.execute(merge_sql)

    count = conn.execute("SELECT COUNT(*) FROM newsapi_articles").fetchone()[0]
    conn.close()

    print(f"  → DuckDB updated — {count} total articles in newsapi_articles")


# =========================
# DATA QUALITY CHECK
# =========================
def data_quality_check(df: pl.DataFrame) -> None:
    print("\n=== DATA QUALITY — NewsAPI ===")
    print(f"Shape          : {df.shape}")
    print(f"Columns        : {df.columns}")
    print(f"\nNull counts:\n{df.null_count()}")

    print("\nArticles par pays :")
    print(
        df.group_by("country")
          .len()
          .sort("len", descending=True)
    )

    print("\nTop sources :")
    print(
        df.group_by("source")
          .len()
          .sort("len", descending=True)
          .head(10)
    )

    print("\nArticles par année :")
    print(
        df.filter(pl.col("year").is_not_null())
          .group_by("year")
          .len()
          .sort("year")
    )

    print(f"\nSample:\n{df.select(['country', 'year', 'title', 'source']).head(3)}")


# =========================
# PIPELINE ENTRY POINT
# =========================
def run_pipeline() -> None:
    print("Starting NewsAPI ingestion pipeline...")
    print(f"  → Période : {DATE_FROM} → {DATE_TO}")
    print(f"  → {len(GEO_QUERIES)} queries géopolitiques\n")

    all_records = fetch_all_queries()

    print("\nTransforming data...")
    df = transform_newsapi_data(all_records)
    df = clean_newsapi_dataset(df)
    report_cleaning_summary(df, "NewsAPI")

    data_quality_check(df)

    print("\nSaving raw data...")
    save_raw_data(df)

    print("Saving to DuckDB...")
    save_to_duckdb(df)

    print("\nNewsAPI ingestion completed successfully.")


if __name__ == "__main__":
    run_pipeline()