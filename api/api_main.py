"""
api/main.py
-----------
API FastAPI — expose les données pour la carte du monde.

Routes :
  GET  /prompts              → liste des prompts prédéfinis
  GET  /map-data/{prompt_id} → données carte pour un prompt
  GET  /status               → état de la base de données
  POST /refresh/{pipeline}   → relance un pipeline de scraping

Lancement :
  uvicorn api.main:app --reload --port 8000
"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from src.core.prompt_router import list_prompts, run_prompt, PROMPTS_BY_ID
from src.utils.config_loader import load_config

config  = load_config()
DB_PATH = config["database"]["path"]


# ─────────────────────────────────────────────
# LIFESPAN
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    print("🚀 WorldMap API démarrée")
    yield
    print("🛑 WorldMap API arrêtée")


# ─────────────────────────────────────────────
# APP
# ─────────────────────────────────────────────
app = FastAPI(
    title       = "WorldMap API",
    description = "API de données géopolitiques pour la carte du monde interactive",
    version     = "1.0.0",
    lifespan    = lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins     = ["*"],
    allow_credentials = True,
    allow_methods     = ["*"],
    allow_headers     = ["*"],
)


# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────
def db_exists() -> bool:
    return Path(DB_PATH).exists()


def get_table_counts() -> dict[str, int]:
    if not db_exists():
        return {}
    counts = {}
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        tables = [r[0] for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()]
        for t in tables:
            counts[t] = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    finally:
        conn.close()
    return counts


# ─────────────────────────────────────────────
# ROUTES
# ─────────────────────────────────────────────

@app.get("/", tags=["Root"])
def root() -> dict:
    return {
        "api":     "WorldMap API",
        "version": "1.0.0",
        "docs":    "/docs",
        "routes": ["/prompts", "/map-data/{prompt_id}", "/status", "/refresh/{pipeline}"],
    }


@app.get("/status", tags=["Status"])
def status() -> dict:
    """État de la base de données et des tables disponibles."""
    if not db_exists():
        return {
            "db_ready": False,
            "message":  "Base de données non initialisée. Lance : python -m src.core.orchestrator",
            "tables":   {},
        }
    counts = get_table_counts()
    ready_tables = {t: c for t, c in counts.items() if c > 0}
    return {
        "db_ready":  bool(ready_tables),
        "db_path":   DB_PATH,
        "tables":    counts,
        "prompts_available": len([
            p for p in PROMPTS_BY_ID.values()
            if p.source == "world_bank"   and counts.get("world_bank_data", 0)  > 0
            or p.source == "world_happiness" and counts.get("world_happiness", 0) > 0
            or p.source == "news"         and counts.get("newsapi_articles", 0) > 0
            or p.source == "mixed"        and counts.get("world_bank_data", 0)  > 0
        ]),
    }


@app.get("/prompts", tags=["Prompts"])
def get_prompts() -> list[dict]:
    """Retourne la liste de tous les prompts prédéfinis."""
    return list_prompts()


@app.get("/map-data/{prompt_id}", tags=["Map Data"])
def get_map_data(prompt_id: str) -> dict[str, Any]:
    """
    Retourne les données cartographiques pour un prompt donné.

    Réponse :
    {
        meta: { id, label, icon, source, value_label, unit, color_scale, description, total },
        data: [ { country_code, country, value }, ... ],
        stats: { min, max, mean, median }
    }
    """
    if not db_exists():
        raise HTTPException(
            status_code = 503,
            detail      = "Base de données non initialisée. Lance l'orchestrateur d'abord.",
        )

    if prompt_id not in PROMPTS_BY_ID:
        raise HTTPException(
            status_code = 404,
            detail      = f"Prompt '{prompt_id}' inconnu. "
                          f"IDs valides : {list(PROMPTS_BY_ID.keys())}",
        )

    t0 = time.perf_counter()

    try:
        result = run_prompt(prompt_id)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

    # Calcul des stats (pour l'affichage de la légende)
    values = [r["value"] for r in result["data"] if r["value"] is not None]
    stats: dict[str, float | None] = {"min": None, "max": None, "mean": None, "median": None}

    if values:
        values_sorted = sorted(values)
        n = len(values_sorted)
        stats = {
            "min":    round(min(values), 3),
            "max":    round(max(values), 3),
            "mean":   round(sum(values) / n, 3),
            "median": round(
                (values_sorted[n // 2] + values_sorted[(n - 1) // 2]) / 2, 3
            ),
        }

    result["stats"]      = stats
    result["elapsed_ms"] = elapsed_ms

    return result


@app.post("/refresh/{pipeline}", tags=["Admin"])
def refresh_pipeline(pipeline: str) -> dict:
    """
    Relance un pipeline de scraping.
    pipeline : 'wb' | 'whr' | 'news' | 'all'
    """
    valid = {"wb", "whr", "news", "all"}
    if pipeline not in valid:
        raise HTTPException(
            status_code = 400,
            detail      = f"Pipeline invalide. Valeurs : {valid}",
        )

    import subprocess
    import sys

    cmd = [sys.executable, "-m", "src.core.orchestrator"]
    if pipeline != "all":
        cmd += ["--only", pipeline]

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    return {
        "message":  f"Pipeline '{pipeline}' lancé en arrière-plan (PID {proc.pid})",
        "pipeline": pipeline,
    }


# ─────────────────────────────────────────────
# DEV ONLY : données de test (mock)
# ─────────────────────────────────────────────
@app.get("/mock/{prompt_id}", tags=["Dev / Mock"])
def get_mock_data(prompt_id: str) -> dict[str, Any]:
    """
    Retourne des données fictives pour tester l'UI sans BDD.
    Les valeurs sont aléatoires mais réalistes.
    """
    import random

    if prompt_id not in PROMPTS_BY_ID:
        raise HTTPException(status_code=404, detail=f"Prompt '{prompt_id}' inconnu.")

    prompt = PROMPTS_BY_ID[prompt_id]

    # Pays de test (codes ISO 3166-1 alpha-3)
    mock_countries = [
        ("FIN","Finland"),("DNK","Denmark"),("NOR","Norway"),("ISL","Iceland"),
        ("CHE","Switzerland"),("NLD","Netherlands"),("SWE","Sweden"),("NZL","New Zealand"),
        ("AUS","Australia"),("CAN","Canada"),("DEU","Germany"),("AUT","Austria"),
        ("IRL","Ireland"),("BEL","Belgium"),("CZE","Czechia"),("GBR","United Kingdom"),
        ("FRA","France"),("USA","United States"),("JPN","Japan"),("KOR","South Korea"),
        ("ITA","Italy"),("ESP","Spain"),("PRT","Portugal"),("POL","Poland"),
        ("BRA","Brazil"),("MEX","Mexico"),("ARG","Argentina"),("CHL","Chile"),
        ("ZAF","South Africa"),("EGY","Egypt"),("NGA","Nigeria"),("KEN","Kenya"),
        ("IND","India"),("CHN","China"),("IDN","Indonesia"),("TUR","Turkey"),
        ("IRN","Iran"),("PAK","Pakistan"),("BGD","Bangladesh"),("VNM","Vietnam"),
        ("RUS","Russia"),("UKR","Ukraine"),("SDN","Sudan"),("SYR","Syria"),
        ("AFG","Afghanistan"),("YEM","Yemen"),("VEN","Venezuela"),("HTI","Haiti"),
    ]

    random.seed(42)
    data = [
        {
            "country_code": cc,
            "country":      name,
            "value":        round(random.uniform(0.1, 9.5), 2),
        }
        for cc, name in mock_countries
    ]
    data.sort(key=lambda x: x["value"], reverse=True)

    values = [d["value"] for d in data]
    return {
        "meta": {
            "id":          prompt.id,
            "label":       prompt.label,
            "icon":        prompt.icon,
            "source":      prompt.source + " (mock)",
            "value_label": prompt.value_label,
            "unit":        prompt.unit,
            "color_scale": prompt.color_scale,
            "description": prompt.description + " [DONNÉES FICTIVES]",
            "tags":        prompt.tags,
            "total":       len(data),
        },
        "data": data,
        "stats": {
            "min":    round(min(values), 3),
            "max":    round(max(values), 3),
            "mean":   round(sum(values) / len(values), 3),
            "median": round(sorted(values)[len(values) // 2], 3),
        },
        "elapsed_ms": 0,
    }
