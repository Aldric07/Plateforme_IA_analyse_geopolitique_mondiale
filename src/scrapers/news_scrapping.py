"""
news_scrapping.py
-----------------
Pipeline NewsAPI — rôle refocalisé : collecte de TEXTE D'ARTICLES pour le LLM.
La détection de conflits/instabilité est désormais assurée par GDELT (plus précis).

Rôle de NewsAPI dans l'architecture :
  - Collecte des titres, descriptions et contenus d'articles par pays
  - Alimente le module llm_context_builder pour la narration IA
  - Conserve la couverture des ~57 pays principaux (plan gratuit : ~57 req/jour)
  - Les EXTRA_COUNTRIES sont supprimés : GDELT les couvre, quota économisé pour le texte

Plan gratuit : 100 req/jour → 57 pays via top-headlines ≈ 57 req → OK
"""

import hashlib
import json
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl
import requests
from dotenv import load_dotenv

from src.utils.config_loader import load_config

load_dotenv()

# ════════════════════════════════════════
# CONFIG
# ════════════════════════════════════════
config = load_config()

RAW_PATH     = config["storage"]["raw_data_path"]
DB_PATH      = config["database"]["path"]
NEWS_API_KEY = os.getenv("NEWS_API_KEY")

if not NEWS_API_KEY:
    raise EnvironmentError(
        "NEWS_API_KEY manquante dans .env\n"
        "→ Inscris-toi sur https://newsapi.org et ajoute NEWS_API_KEY=ta_cle"
    )

EVERYTHING_URL    = "https://newsapi.org/v2/everything"
TOP_HEADLINES_URL = "https://newsapi.org/v2/top-headlines"

# ── Plan NewsAPI (ajuste selon ton abonnement) ──────────────────────────────
# "free"      → 100 req/jour  (compte gratuit)
# "developer" → 500 req/jour  (Developer plan)
# "business"  → 2500 req/jour (Business plan)
PLAN = os.getenv("NEWSAPI_PLAN", "free")

PLAN_QUOTAS = {"free": 100, "developer": 500, "business": 2500}
DAILY_QUOTA = PLAN_QUOTAS.get(PLAN, 100)
QUOTA_SAFETY_MARGIN = 5            # on s'arrête quand il reste 5 requêtes

RATE_LIMIT   = 1.2                 # délai entre requêtes (s) — respecte la limite 60 req/min
CACHE_TTL    = 86400               # 24h
CACHE_DIR    = Path(RAW_PATH) / "newsapi" / "cache"
PAGE_SIZE    = 100

DATE_FROM = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
DATE_TO   = datetime.now().strftime("%Y-%m-%d")

# ════════════════════════════════════════
# THÈME UNIQUE (fusion des 2 anciens)
# Une seule requête par pays au lieu de deux.
# ════════════════════════════════════════
COMBINED_QUERY = (
    "conflict OR war OR military OR coup OR invasion OR attack "
    "OR crisis OR recession OR inflation OR sanctions OR IMF OR debt"
)
TOPIC_LABEL = "geopolitics"

# ════════════════════════════════════════
# TABLE PAYS — top-headlines (alpha2 NewsAPI)
# Triés par priorité éditoriale pour maximiser la couverture utile
# si le quota est atteint avant la fin.
# ════════════════════════════════════════
COUNTRIES: dict[str, tuple[str, str]] = {
    # Tier 1 — très forte couverture internationale
    "us": ("United States",     "USA"),
    "gb": ("United Kingdom",    "GBR"),
    "fr": ("France",            "FRA"),
    "de": ("Germany",           "DEU"),
    "ru": ("Russia",            "RUS"),
    "cn": ("China",             "CHN"),
    "ua": ("Ukraine",           "UKR"),
    "il": ("Israel",            "ISR"),
    "in": ("India",             "IND"),
    "br": ("Brazil",            "BRA"),
    # Tier 2 — bonne couverture
    "ae": ("United Arab Emirates", "ARE"),
    "ar": ("Argentina",         "ARG"),
    "au": ("Australia",         "AUS"),
    "be": ("Belgium",           "BEL"),
    "ca": ("Canada",            "CAN"),
    "eg": ("Egypt",             "EGY"),
    "es": ("Spain",             "ESP"),
    "id": ("Indonesia",         "IDN"),
    "ir": ("Iran",              "IRN"),   # pas dans l'original — ajout clé
    "jp": ("Japan",             "JPN"),
    "kr": ("South Korea",       "KOR"),
    "mx": ("Mexico",            "MEX"),
    "ng": ("Nigeria",           "NGA"),
    "nl": ("Netherlands",       "NLD"),
    "pk": ("Pakistan",          "PAK"),
    "pl": ("Poland",            "POL"),
    "sa": ("Saudi Arabia",      "SAU"),
    "tr": ("Turkey",            "TUR"),
    "za": ("South Africa",      "ZAF"),
    "tw": ("Taiwan",            "TWN"),
    # Tier 3 — couverture standard
    "at": ("Austria",           "AUT"),
    "bg": ("Bulgaria",          "BGR"),
    "ch": ("Switzerland",       "CHE"),
    "co": ("Colombia",          "COL"),
    "cu": ("Cuba",              "CUB"),
    "cz": ("Czech Republic",    "CZE"),
    "dk": ("Denmark",           "DNK"),
    "fi": ("Finland",           "FIN"),
    "gr": ("Greece",            "GRC"),
    "hk": ("Hong Kong",         "HKG"),
    "hu": ("Hungary",           "HUN"),
    "ie": ("Ireland",           "IRL"),
    "it": ("Italy",             "ITA"),
    "lt": ("Lithuania",         "LTU"),
    "lv": ("Latvia",            "LVA"),
    "ma": ("Morocco",           "MAR"),
    "my": ("Malaysia",          "MYS"),
    "no": ("Norway",            "NOR"),
    "nz": ("New Zealand",       "NZL"),
    "ph": ("Philippines",       "PHL"),
    "pt": ("Portugal",          "PRT"),
    "ro": ("Romania",           "ROU"),
    "rs": ("Serbia",            "SRB"),
    "se": ("Sweden",            "SWE"),
    "sg": ("Singapore",         "SGP"),
    "si": ("Slovenia",          "SVN"),
    "sk": ("Slovakia",          "SVK"),
    "th": ("Thailand",          "THA"),
    "ve": ("Venezuela",         "VEN"),
}

# ════════════════════════════════════════
# EXTRA COUNTRIES — /everything en batches
# Groupés par région géographique pour des requêtes cohérentes.
# Chaque batch = 1 seule requête API couvrant N pays.
# ════════════════════════════════════════
EXTRA_COUNTRY_BATCHES: list[list[tuple[str, str]]] = [
    # Afrique subsaharienne (1)
    [("Ethiopia","ETH"), ("Kenya","KEN"), ("Tanzania","TZA"), ("Uganda","UGA"), ("Rwanda","RWA")],
    # Afrique subsaharienne (2)
    [("Nigeria","NGA"), ("Ghana","GHA"), ("Senegal","SEN"), ("Cameroon","CMR"), ("Ivory Coast","CIV")],
    # Afrique centrale & Sahel
    [("Mali","MLI"), ("Burkina Faso","BFA"), ("Niger","NER"), ("Chad","TCD"), ("Central African Republic","CAF")],
    # Afrique australe & Est
    [("Zimbabwe","ZWE"), ("Zambia","ZMB"), ("Mozambique","MOZ"), ("Malawi","MWI"), ("Botswana","BWA")],
    # Corne de l'Afrique & Grands Lacs
    [("Somalia","SOM"), ("South Sudan","SSD"), ("Sudan","SDN"), ("Burundi","BDI"), ("Congo","COG")],
    # Afrique de l'Ouest (2)
    [("Guinea","GIN"), ("Sierra Leone","SLE"), ("Liberia","LBR"), ("Togo","TGO"), ("Benin","BEN")],
    # Afrique du Nord
    [("Libya","LBY"), ("Tunisia","TUN"), ("Algeria","DZA"), ("Mauritania","MRT"), ("Angola","AGO")],
    # Autre Afrique
    [("Namibia","NAM"), ("Lesotho","LSO"), ("Gabon","GAB"), ("Madagascar","MDG"), ("Mauritius","MUS")],
    # Moyen-Orient
    [("Syria","SYR"), ("Yemen","YEM"), ("Iraq","IRQ"), ("Lebanon","LBN"), ("Jordan","JOR")],
    # Moyen-Orient (2) + Asie centrale
    [("Kuwait","KWT"), ("Palestine","PSE"), ("Kazakhstan","KAZ"), ("Uzbekistan","UZB"), ("Azerbaijan","AZE")],
    # Asie centrale & Caucase
    [("Tajikistan","TJK"), ("Kyrgyzstan","KGZ"), ("Turkmenistan","TKM"), ("Armenia","ARM"), ("Georgia","GEO")],
    # Asie du Sud & Sud-Est
    [("Bangladesh","BGD"), ("Sri Lanka","LKA"), ("Nepal","NPL"), ("Myanmar","MMR"), ("Cambodia","KHM")],
    # Asie du Sud-Est (2) + Océanie
    [("Vietnam","VNM"), ("Laos","LAO"), ("Mongolia","MNG"), ("North Korea","PRK"), ("Afghanistan","AFG")],
    # Balkans & Europe de l'Est
    [("Bosnia and Herzegovina","BIH"), ("Kosovo","XKX"), ("Albania","ALB"), ("North Macedonia","MKD"), ("Moldova","MDA")],
    # Europe (petits pays) + Caraïbes
    [("Montenegro","MNE"), ("Belarus","BLR"), ("Iceland","ISL"), ("Cyprus","CYP"), ("Luxembourg","LUX")],
    # Amériques (Centre & Caraïbes)
    [("Haiti","HTI"), ("Cuba","CUB"), ("Jamaica","JAM"), ("Trinidad and Tobago","TTO"), ("Dominican Republic","DOM")],
    # Amérique centrale
    [("Guatemala","GTM"), ("Honduras","HND"), ("El Salvador","SLV"), ("Nicaragua","NIC"), ("Panama","PAN")],
    # Amérique du Sud
    [("Chile","CHL"), ("Peru","PER"), ("Bolivia","BOL"), ("Paraguay","PRY"), ("Uruguay","URY")],
    # Amérique du Sud (2)
    [("Ecuador","ECU"), ("Costa Rica","CRI"), ("DRC","COD"), ("Gambia","GMB"), ("Namibia","NAM")],
]

# Table unifiée nom → ISO3 (pour transform)
NAME_TO_ISO3: dict[str, str] = {
    name: iso for _, (name, iso) in COUNTRIES.items()
}
for batch in EXTRA_COUNTRY_BATCHES:
    for name, iso in batch:
        NAME_TO_ISO3[name] = iso

# ════════════════════════════════════════
# ESTIMATION DU COÛT EN REQUÊTES
# ════════════════════════════════════════
ESTIMATED_REQUESTS = len(COUNTRIES) + len(EXTRA_COUNTRY_BATCHES)

# ════════════════════════════════════════
# QUOTA TRACKER
# ════════════════════════════════════════
QUOTA_FILE = Path(RAW_PATH) / "newsapi" / "quota.json"

def _quota_load() -> dict:
    today = datetime.now().strftime("%Y-%m-%d")
    if QUOTA_FILE.exists():
        try:
            d = json.loads(QUOTA_FILE.read_text())
            if d.get("date") == today:
                return d
        except Exception:
            pass
    return {"date": today, "used": 0}

def _quota_save(q: dict) -> None:
    QUOTA_FILE.parent.mkdir(parents=True, exist_ok=True)
    QUOTA_FILE.write_text(json.dumps(q))

def _quota_consume() -> bool:
    """Consomme 1 requête. Retourne False si quota épuisé."""
    q = _quota_load()
    if q["used"] >= DAILY_QUOTA - QUOTA_SAFETY_MARGIN:
        remaining = DAILY_QUOTA - q["used"]
        print(f"  ✗ Quota atteint ({q['used']}/{DAILY_QUOTA}). "
              f"Marge de sécurité : {remaining} req restantes.")
        return False
    q["used"] += 1
    _quota_save(q)
    remaining = DAILY_QUOTA - q["used"]
    if remaining <= 20:
        print(f"  ⚠ Quota : seulement {remaining} requêtes restantes aujourd'hui")
    return True

def quota_remaining() -> int:
    q = _quota_load()
    return max(0, DAILY_QUOTA - q["used"] - QUOTA_SAFETY_MARGIN)

# ════════════════════════════════════════
# CACHE
# ════════════════════════════════════════
def _cache_path(key: str) -> Path:
    h = hashlib.md5(key.encode()).hexdigest()
    return CACHE_DIR / f"{h}.json"

def _cache_valid(p: Path) -> bool:
    return p.exists() and (time.time() - p.stat().st_mtime) < CACHE_TTL

def _cache_save(p: Path, data: list) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, ensure_ascii=False))

def _cache_load(p: Path) -> list:
    return json.loads(p.read_text())

# ════════════════════════════════════════
# REQUÊTE HTTP COMMUNE
# ════════════════════════════════════════
def _do_request(url: str, params: dict, label: str, country_iso_map: dict[str, str]) -> list[dict]:
    """
    Exécute une requête et retourne une liste de records normalisés.
    country_iso_map : {nom_pays → iso3} pour les articles du batch.
    """
    print(f"  → [FETCH] {label}")
    try:
        r = requests.get(url, params=params, timeout=15)

        if r.status_code == 429:
            print("  ⚠ Rate limit HTTP 429 — arrêt immédiat pour aujourd'hui")
            return []
        if r.status_code == 401:
            raise EnvironmentError("NEWS_API_KEY invalide.")
        if r.status_code >= 500:
            print(f"  ⚠ Erreur serveur {r.status_code} — skip")
            return []
        if r.status_code != 200:
            print(f"  ✗ HTTP {r.status_code}: {r.text[:200]}")
            return []

        records = []
        for art in r.json().get("articles", []):
            title = art.get("title", "") or ""
            if title.strip().lower() in ("[removed]", "", "none"):
                continue

            published = art.get("publishedAt", "")
            try:
                date_str = datetime.strptime(published[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
            except Exception:
                date_str = None

            # Détermination du pays depuis le titre/description (pour batches)
            country_name, iso3 = _detect_country(art, country_iso_map)

            # Filtre de pertinence pour top-headlines (pas de q= dans la requête)
            # On accepte l'article si au moins 1 mot-clé géopolitique est présent
            if not _is_relevant(title, art.get("description", "") or ""):
                continue

            records.append({
                "article_id":   hashlib.md5(
                                    (art.get("url", "") + country_name + TOPIC_LABEL).encode()
                                ).hexdigest(),
                "topic":        TOPIC_LABEL,
                "country":      country_name,
                "country_code": iso3,
                "title":        title,
                "description":  art.get("description", "") or "",
                "content":      (art.get("content") or "")[:2000],
                "source":       art.get("source", {}).get("name", ""),
                "author":       art.get("author", "") or "",
                "url":          art.get("url", "") or "",
                "date":         date_str,
            })

        print(f"     → {len(records)} articles")
        return records

    except EnvironmentError:
        raise
    except requests.exceptions.RequestException as e:
        print(f"  ⚠ Erreur réseau: {e}")
        return []
    except Exception as e:
        print(f"  ✗ {e}")
        return []


# Mots-clés LLM-utiles : on élargit au-delà du conflit pur
# NewsAPI → texte pour le LLM, pas seulement détection de conflits
_LLM_KEYWORDS = {
    # Conflits & sécurité
    "war","conflict","military","coup","invasion","attack","missile","troops",
    "ceasefire","rebel","sanctions","casualties","killed","offensive","strike",
    # Politique & diplomatie
    "election","vote","government","minister","president","parliament","treaty",
    "diplomacy","nato","united nations","referendum","protest","arrested","trial",
    # Économie & société
    "crisis","recession","inflation","imf","debt","gdp","trade","tariff",
    "unemployment","poverty","famine","drought","flood","earthquake","refugee",
    # Gouvernance
    "corruption","reform","agreement","deal","summit","bilateral","aid",
}

def _is_relevant(title: str, description: str) -> bool:
    """Retourne True si l'article est utile pour le LLM (politique/éco/sécurité)."""
    text = (title + " " + description).lower()
    return any(kw in text for kw in _LLM_KEYWORDS)

def _detect_country(art: dict, country_iso_map: dict[str, str]) -> tuple[str, str]:
    """
    Pour un article d'un batch multi-pays, détecte le pays mentionné
    dans le titre/description. Retourne (nom, iso3).
    Si plusieurs pays détectés, prend le premier trouvé.
    Si aucun, retourne le premier pays du batch comme fallback.
    """
    text = " ".join([
        art.get("title", "") or "",
        art.get("description", "") or "",
    ]).lower()

    for name, iso3 in country_iso_map.items():
        if name.lower() in text:
            return name, iso3

    # Fallback : premier pays du map
    first = next(iter(country_iso_map.items()))
    return first[0], first[1]

# ════════════════════════════════════════
# FETCH — top-headlines (pays avec code alpha2)
# ════════════════════════════════════════
def fetch_top_headlines(alpha2: str, country_name: str, iso3: str) -> list[dict]:
    cache_key = f"thl_v2:{alpha2}:{DATE_FROM}"  # v2 : invalide le cache vide de la version précédente
    cp = _cache_path(cache_key)

    if _cache_valid(cp):
        d = _cache_load(cp)
        print(f"    [CACHE] top-headlines {country_name} → {len(d)}")
        return d

    if not _quota_consume():
        return []

    # ⚠️ NE PAS mettre q= ici : sur le plan gratuit, une query longue avec OR
    # multiples fait retourner 0 résultats silencieusement par NewsAPI.
    # Le filtre `country=` seul suffit et retourne bien les headlines locales.
    params = {
        "country":  alpha2,
        "pageSize": PAGE_SIZE,
        "apiKey":   NEWS_API_KEY,
    }

    country_iso_map = {country_name: iso3}
    records = _do_request(TOP_HEADLINES_URL, params, f"{country_name} (top-headlines)", country_iso_map)

    # Pour top-headlines, le pays est connu à l'avance → on force l'assignation
    for r in records:
        r["country"]      = country_name
        r["country_code"] = iso3

    if records:
        _cache_save(cp, records)
    time.sleep(RATE_LIMIT)
    return records

# ════════════════════════════════════════
# FETCH — everything en BATCH (N pays en 1 requête)
# ════════════════════════════════════════
def fetch_everything_batch(batch: list[tuple[str, str]]) -> list[dict]:
    """
    Récupère les actualités pour un groupe de pays en une seule requête.
    batch : [(nom_pays, iso3), ...]
    La query combine les noms de pays + les termes géopolitiques.
    """
    names = [name for name, _ in batch]
    iso_map = {name: iso for name, iso in batch}

    batch_key = "|".join(sorted(names))
    cache_key  = f"ev_batch:{batch_key}:{DATE_FROM}"
    cp = _cache_path(cache_key)

    if _cache_valid(cp):
        d = _cache_load(cp)
        print(f"    [CACHE] batch {names[0]}+{len(names)-1} → {len(d)}")
        return d

    if not _quota_consume():
        return []

    # Query : "(PaysA OR PaysB OR PaysC) AND (conflict OR crisis ...)"
    country_filter = " OR ".join(f'"{n}"' for n in names)
    query = f"({country_filter}) AND ({COMBINED_QUERY})"

    params = {
        "q":        query,
        "from":     DATE_FROM,
        "to":       DATE_TO,
        "language": "en",
        "sortBy":   "relevancy",
        "pageSize": PAGE_SIZE,
        "apiKey":   NEWS_API_KEY,
    }

    label = f"{names[0]} +{len(names)-1} pays (batch everything)"
    records = _do_request(EVERYTHING_URL, params, label, iso_map)

    if records:
        _cache_save(cp, records)
    time.sleep(RATE_LIMIT)
    return records

# ════════════════════════════════════════
# ORCHESTRATION
# ════════════════════════════════════════
def fetch_all() -> list[dict]:
    """
    Stratégie quota-aware :
    Phase 1 — top-headlines par pays (1 req/pays, résultats locaux précis)
    Phase 2 — everything en batches de N pays (1 req/batch)

    Les pays sont traités par ordre de priorité éditoriale.
    Si le quota est atteint, on s'arrête proprement.
    """
    all_records: list[dict] = []

    q = _quota_load()
    print(f"  → Plan : {PLAN.upper()} ({DAILY_QUOTA} req/jour)")
    print(f"  → Quota utilisé aujourd'hui : {q['used']}/{DAILY_QUOTA}")
    print(f"  → Quota disponible : {quota_remaining()}")
    print(f"  → Requêtes estimées (sans cache) : ~{ESTIMATED_REQUESTS}")
    print(f"  → Pays couverts : {len(COUNTRIES)} (headlines) + "
          f"{sum(len(b) for b in EXTRA_COUNTRY_BATCHES)} (batches)\n")

    req_count = 0

    # ── Phase 1 : top-headlines (pays avec code alpha2) ─────────────
    print("── Phase 1 : top-headlines ──")
    for alpha2, (name, iso3) in COUNTRIES.items():
        if quota_remaining() <= 0:
            print(f"\n  ⚠ Quota épuisé en phase 1. {req_count} requêtes effectuées.")
            break
        records = fetch_top_headlines(alpha2, name, iso3)
        all_records.extend(records)
        req_count += 1

    # ── Phase 2 : everything en batches (pays sans code alpha2) ────────
    print("\n── Phase 2 : batches /everything ──")
    for batch in EXTRA_COUNTRY_BATCHES:
        if quota_remaining() <= 0:
            print(f"\n  ⚠ Quota épuisé en phase 2. {req_count} requêtes effectuées.")
            break
        records = fetch_everything_batch(batch)
        all_records.extend(records)
        req_count += 1

    q_final = _quota_load()
    print(f"\n  → Total brut : {len(all_records)} articles")
    print(f"  → Requêtes consommées cette session : {req_count}")
    print(f"  → Quota total utilisé aujourd'hui : {q_final['used']}/{DAILY_QUOTA}")
    return all_records

# ════════════════════════════════════════
# TRANSFORM
# ════════════════════════════════════════
def transform(records: list[dict]) -> pl.DataFrame:
    if not records:
        raise ValueError("Aucun article collecté.")

    df = pl.DataFrame(records, schema={
        "article_id":   pl.Utf8,
        "topic":        pl.Utf8,
        "country":      pl.Utf8,
        "country_code": pl.Utf8,
        "title":        pl.Utf8,
        "description":  pl.Utf8,
        "content":      pl.Utf8,
        "source":       pl.Utf8,
        "author":       pl.Utf8,
        "url":          pl.Utf8,
        "date":         pl.Utf8,
    })

    df = df.with_columns(
        pl.col("date").str.to_date("%Y-%m-%d", strict=False)
    )
    df = df.with_columns(
        pl.col("date").dt.year().cast(pl.Int32).alias("year")
    )

    df = df.filter(
        pl.col("date").is_not_null() &
        pl.col("country_code").is_not_null() &
        pl.col("title").is_not_null() &
        (pl.col("title").str.len_chars() >= 10)
    )

    df = df.unique(subset=["article_id"])

    str_cols = [c for c, t in df.schema.items() if t == pl.Utf8]
    df = df.with_columns([
        pl.when(pl.col(c) == "").then(None).otherwise(pl.col(c)).alias(c)
        for c in str_cols
    ])

    key_cols   = ["country", "country_code", "year"]
    other_cols = [c for c in df.columns if c not in key_cols]
    return df.select(key_cols + other_cols)

# ════════════════════════════════════════
# SAVE RAW
# ════════════════════════════════════════
def save_raw(df: pl.DataFrame) -> None:
    out = Path(RAW_PATH) / "newsapi"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"newsapi_{datetime.now().strftime('%Y-%m-%d')}.csv"
    df.write_csv(path)
    print(f"  → CSV : {path}")

# ════════════════════════════════════════
# SAVE DUCKDB — MERGE upsert
# ════════════════════════════════════════
def save_to_duckdb(df: pl.DataFrame) -> None:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(DB_PATH)

    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS newsapi_articles (
                article_id   VARCHAR PRIMARY KEY,
                topic        VARCHAR,
                country      VARCHAR,
                country_code VARCHAR,
                year         INTEGER,
                title        VARCHAR,
                description  VARCHAR,
                content      VARCHAR,
                source       VARCHAR,
                author       VARCHAR,
                url          VARCHAR,
                date         DATE
            )
        """)

        existing = {r[0] for r in conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = 'newsapi_articles'"
        ).fetchall()}
        for col, typ in [("topic","VARCHAR"),("country_code","VARCHAR")]:
            if col not in existing:
                conn.execute(f"ALTER TABLE newsapi_articles ADD COLUMN {col} {typ}")
                print(f"    + Migration : colonne '{col}' ajoutée")

        conn.register("df_view", df.to_arrow())

        cols   = [c for c in df.columns if c in {
            "article_id","topic","country","country_code","year",
            "title","description","content","source","author","url","date"
        }]
        pk     = ["article_id"]
        non_pk = [c for c in cols if c not in pk]

        conn.execute(f"""
            MERGE INTO newsapi_articles AS target
            USING df_view AS source
            ON target.article_id = source.article_id
            WHEN MATCHED THEN
                UPDATE SET {", ".join(f"{c} = source.{c}" for c in non_pk)}
            WHEN NOT MATCHED THEN
                INSERT ({", ".join(cols)}) VALUES ({", ".join(f"source.{c}" for c in cols)})
        """)

        total = conn.execute("SELECT COUNT(*) FROM newsapi_articles").fetchone()[0]
        n_countries = conn.execute(
            "SELECT COUNT(DISTINCT country_code) FROM newsapi_articles "
            "WHERE country_code IS NOT NULL"
        ).fetchone()[0]
        print(f"  → DuckDB : {total} articles / {n_countries} pays distincts")

    finally:
        conn.close()

# ════════════════════════════════════════
# DATA QUALITY
# ════════════════════════════════════════
def data_quality_check(df: pl.DataFrame) -> None:
    print("\n=== DATA QUALITY — NewsAPI ===")
    print(f"Shape              : {df.shape}")

    n_with_code = df.filter(pl.col("country_code").is_not_null()).height
    pct = n_with_code / len(df) * 100 if len(df) else 0
    print(f"Avec country_code  : {n_with_code}/{len(df)} ({pct:.1f}%)")
    print(f"Pays distincts     : {df['country_code'].n_unique()}")

    print("\nTop 15 pays (articles) :")
    print(
        df.group_by(["country","country_code"])
          .len()
          .sort("len", descending=True)
          .head(15)
    )

    print("\nTop 5 sources :")
    print(df.group_by("source").len().sort("len", descending=True).head(5))
    print(f"\nSample :\n{df.select(['country_code','country','title']).head(3)}")

# ════════════════════════════════════════
# PIPELINE ENTRY POINT
# ════════════════════════════════════════
def run_pipeline() -> None:
    n_extra = sum(len(b) for b in EXTRA_COUNTRY_BATCHES)
    print("=" * 60)
    print("  NewsAPI Pipeline — couverture mondiale (quota-aware)")
    print(f"  Plan         : {PLAN.upper()} ({DAILY_QUOTA} req/jour)")
    print(f"  Période      : {DATE_FROM} → {DATE_TO}")
    print(f"  Pays couverts: {len(COUNTRIES)} (headlines) + {n_extra} (batches)")
    print(f"  Req. estimées: ~{ESTIMATED_REQUESTS} (sans cache)")
    print("=" * 60 + "\n")

    t0 = time.time()

    all_records = fetch_all()

    print("\nTransforming...")
    df = transform(all_records)

    data_quality_check(df)

    print("\nSaving raw data...")
    save_raw(df)

    print("Saving to DuckDB...")
    save_to_duckdb(df)

    print(f"\nNewsAPI pipeline terminé en {time.time()-t0:.1f}s ✅")
    print(f"Couverture finale : {df['country_code'].n_unique()} pays sur la carte")


if __name__ == "__main__":
    run_pipeline()