"""
gdelt_scraper.py
----------------
Pipeline GDELT (Global Database of Events, Language, and Tone).
Données entièrement gratuites, sans clé API, mises à jour quotidiennement.

Métriques collectées (par pays, agrégées sur DAYS_BACK jours) :
  avg_goldstein      : score moyen d'hostilité (-10=conflit max, +10=coopération max)
  avg_tone           : tonalité médiatique (-100=très négatif, +100=très positif)
  conflict_events    : nombre d'événements de conflit (QuadClass 3 ou 4)
  cooperation_events : nombre d'événements de coopération (QuadClass 1 ou 2)
  total_mentions     : volume total de citations médias
  instability_index  : indice composite d'instabilité [0-10]

Source : http://data.gdeltproject.org/events/ (GDELT 1.0)
Format : TSV zippé, ~10-20 MB/jour, téléchargement direct sans auth
"""

import csv
import hashlib
import io
import time
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl
import requests

from src.utils.config_loader import load_config

config   = load_config()
RAW_PATH = config["storage"]["raw_data_path"]
DB_PATH  = config["database"]["path"]

BASE_URL  = "http://data.gdeltproject.org/events"
CACHE_TTL = 86400 * 2      # 48h (les fichiers GDELT ne changent pas après publication)
CACHE_DIR = Path(RAW_PATH) / "gdelt" / "cache"
DAYS_BACK = 5              # jours à collecter (5 = ~50-100 MB dl, ~2 min)

# ── Indices des colonnes dans le TSV GDELT 1.0 (0-based) ────────────────────
COL_ACTOR1_CC = 7    # Actor1CountryCode (~ISO3)
COL_ACTOR2_CC = 17   # Actor2CountryCode (~ISO3)
COL_QUAD      = 29   # QuadClass: 1=VerbalCoop 2=MatCoop 3=VerbalConflict 4=MatConflict
COL_GOLDSTEIN = 30   # GoldsteinScale: -10 (hostile) → +10 (coopératif)
COL_MENTIONS  = 31   # NumMentions
COL_ARTICLES  = 33   # NumArticles
COL_TONE      = 34   # AvgTone

# ── Corrections codes CAMEO non-standard → ISO3 ──────────────────────────────
CAMEO_FIXES = {
    "ROM": "ROU",  # Romania (ancien code CAMEO)
    "SER": "SRB",  # Serbia
    "KSV": "XKX",  # Kosovo
    "ZAR": "COD",  # DRC (ancien code Zaïre)
    "MCD": "MKD",  # North Macedonia
    "TMP": "TLS",  # Timor-Leste (ancien code)
}


# ════════════════════════════════════════
# CACHE
# ════════════════════════════════════════
def _cache_path(date_str: str) -> Path:
    return CACHE_DIR / f"gdelt_{date_str}.parquet"

def _cache_valid(p: Path) -> bool:
    return p.exists() and (time.time() - p.stat().st_mtime) < CACHE_TTL


# ════════════════════════════════════════
# DOWNLOAD + PARSE (1 fichier = 1 jour)
# ════════════════════════════════════════
def _download_and_aggregate(date_str: str) -> list[dict]:
    """
    Télécharge le fichier GDELT d'une journée, parse en mémoire,
    et retourne les agrégats par pays.
    """
    url = f"{BASE_URL}/{date_str}.export.CSV.zip"
    print(f"  → [FETCH] {date_str}  ({url})")

    try:
        r = requests.get(url, timeout=90, stream=False)
        if r.status_code == 404:
            print(f"    ⚠ Pas de données pour {date_str} (délai de publication GDELT)")
            return []
        if r.status_code != 200:
            print(f"    ✗ HTTP {r.status_code}")
            return []
        size_mb = len(r.content) / 1e6
        print(f"    → {size_mb:.1f} MB reçus")
    except requests.exceptions.RequestException as e:
        print(f"    ✗ Erreur réseau : {e}")
        return []

    # Agréger par pays directement en mémoire
    agg: dict[str, dict] = {}

    try:
        with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
            fname = zf.namelist()[0]
            with zf.open(fname) as raw:
                reader = csv.reader(
                    io.TextIOWrapper(raw, encoding="utf-8", errors="replace"),
                    delimiter="\t",
                )
                for row in reader:
                    if len(row) < 35:
                        continue

                    cc = row[COL_ACTOR1_CC].strip()
                    if not cc or len(cc) != 3:
                        cc = row[COL_ACTOR2_CC].strip()
                    if not cc or len(cc) != 3:
                        continue

                    cc = CAMEO_FIXES.get(cc, cc)

                    try:
                        quad      = int(row[COL_QUAD])
                        goldstein = float(row[COL_GOLDSTEIN]) if row[COL_GOLDSTEIN] else 0.0
                        tone      = float(row[COL_TONE])      if row[COL_TONE]      else 0.0
                        mentions  = int(row[COL_MENTIONS])    if row[COL_MENTIONS]  else 0
                        articles  = int(row[COL_ARTICLES])    if row[COL_ARTICLES]  else 0
                    except (ValueError, IndexError):
                        continue

                    if cc not in agg:
                        agg[cc] = {
                            "g_sum": 0.0, "t_sum": 0.0,
                            "conflict": 0, "coop": 0,
                            "mentions": 0, "articles": 0, "n": 0,
                        }
                    d = agg[cc]
                    d["g_sum"]   += goldstein
                    d["t_sum"]   += tone
                    d["mentions"] += mentions
                    d["articles"] += articles
                    d["n"]        += 1
                    if quad in (3, 4):
                        d["conflict"] += 1
                    elif quad in (1, 2):
                        d["coop"] += 1

    except Exception as e:
        print(f"    ✗ Erreur parsing : {e}")
        return []

    year = int(date_str[:4])
    records = []
    for cc, d in agg.items():
        if d["n"] == 0:
            continue
        avg_g    = d["g_sum"] / d["n"]
        avg_t    = d["t_sum"] / d["n"]
        total_ev = d["conflict"] + d["coop"]
        conf_ratio = d["conflict"] / total_ev if total_ev > 0 else 0.0

        # Indice d'instabilité composite [0-10]
        # Goldstein normalisé (−10→+10) inversé + tone normalisé + ratio conflits
        instab = (
            ((-avg_g + 10) / 20) * 0.5
            + (min(max(-avg_t, -50.0), 0.0) / -50.0) * 0.3
            + conf_ratio * 0.2
        ) * 10

        records.append({
            "country_code":       cc,
            "year":               year,
            "avg_goldstein":      round(avg_g, 3),
            "avg_tone":           round(avg_t, 3),
            "conflict_events":    d["conflict"],
            "cooperation_events": d["coop"],
            "total_mentions":     d["mentions"],
            "instability_index":  round(max(0.0, min(10.0, instab)), 3),
        })

    print(f"    → {len(records)} pays agrégés")
    return records


# ════════════════════════════════════════
# ORCHESTRATION MULTI-JOURS
# ════════════════════════════════════════
def fetch_all(days_back: int = DAYS_BACK) -> list[dict]:
    all_records: list[dict] = []
    today = datetime.now()

    print(f"  → Collecte sur {days_back} jours (cache 48h actif)\n")

    for i in range(1, days_back + 1):
        date_str = (today - timedelta(days=i)).strftime("%Y%m%d")
        cp = _cache_path(date_str)

        if _cache_valid(cp):
            cached = pl.read_parquet(cp).to_dicts()
            print(f"  [CACHE] {date_str} → {len(cached)} pays")
            all_records.extend(cached)
            continue

        records = _download_and_aggregate(date_str)
        if records:
            CACHE_DIR.mkdir(parents=True, exist_ok=True)
            pl.DataFrame(records).write_parquet(cp)
        all_records.extend(records)
        time.sleep(1.2)   # pause polie entre requêtes

    return all_records


# ════════════════════════════════════════
# TRANSFORM — agrégation finale par pays
# ════════════════════════════════════════
def transform(records: list[dict]) -> pl.DataFrame:
    if not records:
        raise ValueError("Aucun enregistrement GDELT collecté.")

    df = pl.DataFrame(records)

    df_agg = (
        df.group_by("country_code")
        .agg([
            pl.col("avg_goldstein").mean().round(3),
            pl.col("avg_tone").mean().round(3),
            pl.col("conflict_events").sum(),
            pl.col("cooperation_events").sum(),
            pl.col("total_mentions").sum(),
            pl.col("instability_index").mean().round(3),
            pl.col("year").max(),
        ])
    )

    return df_agg.sort("instability_index", descending=True)


# ════════════════════════════════════════
# SAVE — UPSERT dans DuckDB
# ════════════════════════════════════════
def save_to_duckdb(df: pl.DataFrame) -> None:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(DB_PATH)
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS gdelt_events (
                country_code        VARCHAR PRIMARY KEY,
                year                INTEGER,
                avg_goldstein       DOUBLE,
                avg_tone            DOUBLE,
                conflict_events     INTEGER,
                cooperation_events  INTEGER,
                total_mentions      INTEGER,
                instability_index   DOUBLE
            )
        """)

        conn.register("df_view", df.to_arrow())
        cols   = list(df.columns)
        non_pk = [c for c in cols if c != "country_code"]

        conn.execute(f"""
            MERGE INTO gdelt_events AS target
            USING df_view AS source
            ON target.country_code = source.country_code
            WHEN MATCHED THEN
                UPDATE SET {", ".join(f"{c} = source.{c}" for c in non_pk)}
            WHEN NOT MATCHED THEN
                INSERT ({", ".join(cols)}) VALUES ({", ".join(f"source.{c}" for c in cols)})
        """)

        total = conn.execute("SELECT COUNT(*) FROM gdelt_events").fetchone()[0]
        print(f"  → DuckDB : {total} pays dans gdelt_events")
    finally:
        conn.close()


# ════════════════════════════════════════
# DATA QUALITY
# ════════════════════════════════════════
def data_quality_check(df: pl.DataFrame) -> None:
    print("\n=== DATA QUALITY — GDELT ===")
    print(f"Pays couverts : {df.height}")
    print("\nTop 10 pays les plus instables :")
    print(
        df.select(["country_code", "instability_index", "avg_goldstein",
                   "avg_tone", "conflict_events"])
        .head(10)
    )
    print("\nTop 5 pays les plus coopératifs :")
    print(
        df.sort("avg_goldstein", descending=True)
        .select(["country_code", "avg_goldstein", "cooperation_events"])
        .head(5)
    )


# ════════════════════════════════════════
# ENTRY POINT
# ════════════════════════════════════════
def run_pipeline() -> None:
    print("=" * 60)
    print("  GDELT Pipeline — Événements géopolitiques mondiaux")
    print(f"  Source  : data.gdeltproject.org (public, sans API key)")
    print(f"  Période : {DAYS_BACK} derniers jours")
    print("=" * 60 + "\n")

    t0 = time.time()

    records = fetch_all(DAYS_BACK)
    df      = transform(records)

    data_quality_check(df)
    save_to_duckdb(df)

    print(f"\nGDELT pipeline terminé en {time.time()-t0:.1f}s ✅")
    print(f"Couverture : {df.height} pays")


if __name__ == "__main__":
    run_pipeline()
