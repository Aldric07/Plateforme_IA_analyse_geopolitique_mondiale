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

import json
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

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
        "routes": [
            "/prompts",
            "/map-data/{prompt_id}",
            "/correlation-summary",
            "/status",
            "/refresh/{pipeline}",
        ],
    }


@app.get("/analysis/{country_code}", tags=["Analysis"])
async def analyze_country(
    country_code: str,
    model: str = "qwen2.5:3b",
    prompt_label: str | None = None,
    value_label:  str | None = None,
    unit:         str | None = None,
    value:        float | None = None,
    rank:         int | None = None,
    total:        int | None = None,
) -> StreamingResponse:
    """
    Génère en streaming une analyse géopolitique pour un pays.
    Les paramètres optionnels (prompt_label, value_label, unit, value, rank)
    permettent de contextualiser l'analyse sur le classement affiché dans l'UI.
    Réponse : Server-Sent Events  data: {"token": "..."} puis data: [DONE]
    """
    if not db_exists():
        raise HTTPException(503, "Base de données non initialisée.")

    from src.analysis.llm_interpreter import is_ollama_available, stream_country_analysis

    if not is_ollama_available():
        raise HTTPException(
            503,
            "Ollama non disponible. Lance : ollama serve  puis  ollama pull llama3.2:3b",
        )

    cc = country_code.upper()
    metric_context = {
        "prompt_label": prompt_label,
        "value_label":  value_label,
        "unit":         unit,
        "value":        value,
        "rank":         rank,
        "total":        total,
    }

    async def event_stream():
        try:
            for token in stream_country_analysis(cc, model, metric_context):
                payload = json.dumps({"token": token}, ensure_ascii=False)
                yield f"data: {payload}\n\n"
        except Exception as e:
            yield f"data: {json.dumps({'token': f'[Erreur : {e}]'})}\n\n"
        finally:
            yield "data: [DONE]\n\n"

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/ollama/status", tags=["Analysis"])
def ollama_status() -> dict:
    """Vérifie si Ollama tourne et liste les modèles disponibles."""
    from src.analysis.llm_interpreter import is_ollama_available, available_models
    ok     = is_ollama_available()
    models = available_models() if ok else []
    return {"available": ok, "models": models}


@app.get("/context/{country_code}", tags=["Analysis"])
def get_country_context(country_code: str, n_articles: int = 8) -> dict:
    """
    Retourne le contexte LLM structuré pour un pays (toutes sources).
    Inclut : GDELT, World Bank, WHR, articles NewsAPI.
    """
    if not db_exists():
        raise HTTPException(status_code=503, detail="Base de données non initialisée.")
    try:
        from src.analysis.llm_context_builder import build_country_context
        return build_country_context(country_code.upper(), n_articles)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/context/{country_code}/prompt", tags=["Analysis"])
def get_country_prompt(country_code: str, n_articles: int = 8) -> dict:
    """
    Retourne le prompt LLM formaté pour un pays, prêt à envoyer à Mistral/Llama.
    """
    if not db_exists():
        raise HTTPException(status_code=503, detail="Base de données non initialisée.")
    try:
        from src.analysis.llm_context_builder import build_llm_prompt
        prompt = build_llm_prompt(country_code.upper(), n_articles)
        return {"country_code": country_code.upper(), "prompt": prompt}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/correlation-summary", tags=["Analysis"])
def correlation_summary() -> dict[str, Any]:
    """Retourne un résumé d'analyse de corrélations entre les indicateurs."""
    if not db_exists():
        raise HTTPException(
            status_code = 503,
            detail      = "Base de données non initialisée. Lance l'orchestrateur d'abord.",
        )

    try:
        from src.analysis.correlation_engine import run_correlation_analysis
        from src.analysis.llm_interpreter import interpret_correlations

        results = run_correlation_analysis(top_n=15)
        return interpret_correlations(results, top_n=5)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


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
