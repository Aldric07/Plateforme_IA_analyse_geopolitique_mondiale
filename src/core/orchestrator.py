"""
orchestrator.py
---------------
Lance les 3 pipelines de scraping dans l'ordre et peuple DuckDB.
Point d'entrée unique pour initialiser toutes les données du projet.

Usage :
    python -m src.core.orchestrator            # tout
    python -m src.core.orchestrator --only wb  # world_bank seulement
    python -m src.core.orchestrator --only whr # world_happiness seulement
    python -m src.core.orchestrator --only news # newsapi seulement
"""

from __future__ import annotations

import argparse
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

import duckdb

from src.utils.config_loader import load_config

config  = load_config()
DB_PATH = config["database"]["path"]


# ─────────────────────────────────────────────
# LOGGING HELPER
# ─────────────────────────────────────────────
def log(msg: str, level: str = "INFO") -> None:
    ts = datetime.now().strftime("%H:%M:%S")
    icons = {"INFO": "ℹ️ ", "OK": "✅", "WARN": "⚠️ ", "ERROR": "❌", "START": "🚀"}
    print(f"[{ts}] {icons.get(level, '')} {msg}")


# ─────────────────────────────────────────────
# VÉRIFICATION DES TABLES EN BASE
# ─────────────────────────────────────────────
def check_db_tables() -> dict[str, int]:
    """Retourne le nombre de lignes par table existante."""
    tables = {
        "world_bank_data":    0,
        "world_happiness":    0,
        "newsapi_articles":   0,
        "gdelt_events":       0,
    }
    if not Path(DB_PATH).exists():
        return tables

    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        existing = {row[0] for row in conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'main'"
        ).fetchall()}

        for table in tables:
            if table in existing:
                tables[table] = conn.execute(
                    f"SELECT COUNT(*) FROM {table}"
                ).fetchone()[0]
    finally:
        conn.close()

    return tables


# ─────────────────────────────────────────────
# PIPELINE : WORLD BANK
# ─────────────────────────────────────────────
def run_world_bank() -> bool:
    log("Démarrage World Bank pipeline...", "START")
    t0 = time.time()
    try:
        from src.scrapers.world_bank import main as wb_main
        wb_main()
        log(f"World Bank terminé en {time.time()-t0:.1f}s", "OK")
        return True
    except Exception as e:
        log(f"World Bank échoué : {e}", "ERROR")
        traceback.print_exc()
        return False


# ─────────────────────────────────────────────
# PIPELINE : WORLD HAPPINESS
# ─────────────────────────────────────────────
def run_world_happiness() -> bool:
    log("Démarrage World Happiness pipeline...", "START")
    t0 = time.time()
    try:
        from src.scrapers.world_happiness import run_pipeline as whr_pipeline
        whr_pipeline()
        log(f"World Happiness terminé en {time.time()-t0:.1f}s", "OK")
        return True
    except Exception as e:
        log(f"World Happiness échoué : {e}", "ERROR")
        traceback.print_exc()
        return False


# ─────────────────────────────────────────────
# PIPELINE : NEWS API
# ─────────────────────────────────────────────
def run_news() -> bool:
    log("Démarrage NewsAPI pipeline...", "START")
    t0 = time.time()
    try:
        from src.scrapers.news_scrapping import run_pipeline as news_pipeline
        news_pipeline()
        log(f"NewsAPI terminé en {time.time()-t0:.1f}s", "OK")
        return True
    except Exception as e:
        log(f"NewsAPI échoué : {e}", "ERROR")
        traceback.print_exc()
        return False


# ─────────────────────────────────────────────
# PIPELINE : GDELT
# ─────────────────────────────────────────────
def run_gdelt() -> bool:
    log("Démarrage GDELT pipeline...", "START")
    t0 = time.time()
    try:
        from src.scrapers.gdelt_scraper import run_pipeline as gdelt_pipeline
        gdelt_pipeline()
        log(f"GDELT terminé en {time.time()-t0:.1f}s", "OK")
        return True
    except Exception as e:
        log(f"GDELT échoué : {e}", "ERROR")
        traceback.print_exc()
        return False


# ─────────────────────────────────────────────
# PIPELINE : CORRELATION
# ─────────────────────────────────────────────

def run_correlation() -> bool:
    log("Démarrage Correlation pipeline...", "START")
    t0 = time.time()
    try:
        from src.analysis.correlation_engine import run_correlation_analysis
        run_correlation_analysis(top_n=12)
        log(f"Correlation terminé en {time.time()-t0:.1f}s", "OK")
        return True
    except Exception as e:
        log(f"Correlation échoué : {e}", "ERROR")
        traceback.print_exc()
        return False


# ─────────────────────────────────────────────
# PIPELINE : LLM / INTERPRÉTATION
# ─────────────────────────────────────────────

def run_llm() -> bool:
    log("Démarrage LLM pipeline...", "START")
    t0 = time.time()
    try:
        from src.analysis.correlation_engine import run_correlation_analysis
        from src.analysis.llm_interpreter import interpret_correlations

        results = run_correlation_analysis(top_n=15)
        summary = interpret_correlations(results, top_n=6)

        output_path = Path("data/processed/correlation_insights.txt")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(summary["summary"], encoding="utf-8")

        log(f"LLM interprétation sauvegardée : {output_path}", "OK")
        return True
    except Exception as e:
        log(f"LLM échoué : {e}", "ERROR")
        traceback.print_exc()
        return False


# ─────────────────────────────────────────────
# STATUS REPORT
# ─────────────────────────────────────────────
def print_status() -> None:
    tables = check_db_tables()
    log("=== ÉTAT DE LA BASE ===", "INFO")
    for table, count in tables.items():
        status = "OK" if count > 0 else "WARN"
        log(f"  {table:30} : {count:>7} lignes", status)


# ─────────────────────────────────────────────
# MAIN ORCHESTRATOR
# ─────────────────────────────────────────────
def run_all(only: str | None = None) -> None:
    total_start = time.time()
    log("=" * 50, "INFO")
    log("ORCHESTRATOR — Début de l'ingestion", "START")
    log("=" * 50, "INFO")

    print_status()
    print()

    results: dict[str, bool] = {}

    if only in (None, "wb"):
        results["world_bank"] = run_world_bank()
        print()

    if only in (None, "whr"):
        results["world_happiness"] = run_world_happiness()
        print()

    if only in (None, "news"):
        results["news"] = run_news()
        print()

    if only in (None, "gdelt"):
        results["gdelt"] = run_gdelt()
        print()

    if only in (None, "corr"):
        results["correlation"] = run_correlation()
        print()

    if only in (None, "llm"):
        results["llm"] = run_llm()
        print()

    # Rapport final
    elapsed = time.time() - total_start
    log("=" * 50, "INFO")
    log(f"ORCHESTRATOR — Terminé en {elapsed:.1f}s", "OK")
    for pipeline, ok in results.items():
        log(f"  {pipeline:20} : {'✅ OK' if ok else '❌ ÉCHEC'}", "INFO")

    print()
    print_status()

    # Exit code non-zéro si un pipeline a échoué
    if not all(results.values()):
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Orchestrateur des pipelines de scraping")
    parser.add_argument(
        "--only",
        choices=["wb", "whr", "news", "gdelt", "corr", "llm"],
        default=None,
        help="Lancer uniquement un pipeline spécifique",
    )
    args = parser.parse_args()
    run_all(only=args.only)
