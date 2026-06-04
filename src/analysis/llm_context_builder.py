"""
llm_context_builder.py
-----------------------
Construit le contexte structuré pour le LLM à partir de toutes les sources.

Pour un pays donné, agrège :
  - Score GDELT (instabilité, Goldstein, tonalité médiatique)
  - Articles NewsAPI récents (texte pour narration)
  - Indicateurs World Bank (PIB/hab, espérance de vie, chômage...)
  - Score de bonheur WHR

Sortie : dict structuré + prompt texte prêt à envoyer à Mistral/Llama
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

from src.utils.config_loader import load_config

config  = load_config()
DB_PATH = config["database"]["path"]


# ════════════════════════════════════════
# REQUÊTES PAR SOURCE
# ════════════════════════════════════════

def _get_gdelt(conn: duckdb.DuckDBPyConnection, cc: str) -> dict | None:
    """Scores GDELT pour un pays."""
    tables = {r[0] for r in conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()}
    if "gdelt_events" not in tables:
        return None

    row = conn.execute("""
        SELECT avg_goldstein, avg_tone, conflict_events,
               cooperation_events, total_mentions, instability_index
        FROM gdelt_events
        WHERE country_code = ?
    """, [cc]).fetchone()

    if not row:
        return None
    return {
        "avg_goldstein":      row[0],
        "avg_tone":           row[1],
        "conflict_events":    row[2],
        "cooperation_events": row[3],
        "total_mentions":     row[4],
        "instability_index":  row[5],
    }


def _get_articles(conn: duckdb.DuckDBPyConnection, cc: str, n: int = 8) -> list[dict]:
    """Articles NewsAPI récents pour un pays."""
    tables = {r[0] for r in conn.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
    ).fetchall()}
    if "newsapi_articles" not in tables:
        return []

    rows = conn.execute("""
        SELECT title, description, source, date
        FROM newsapi_articles
        WHERE country_code = ?
          AND title IS NOT NULL
        ORDER BY date DESC NULLS LAST
        LIMIT ?
    """, [cc, n]).fetchall()

    return [
        {"title": r[0], "description": r[1] or "", "source": r[2] or "", "date": str(r[3] or "")}
        for r in rows
    ]


def _get_world_bank(conn: duckdb.DuckDBPyConnection, cc: str) -> dict | None:
    """Indicateurs World Bank les plus récents."""
    row = conn.execute("""
        SELECT country, year, gdp_per_capita, life_expectancy,
               internet_users, unemployment, inflation, renewable_energy
        FROM world_bank_data
        WHERE country_code = ?
          AND year >= 2019
        ORDER BY year DESC
        LIMIT 1
    """, [cc]).fetchone()

    if not row:
        return None
    return {
        "country":         row[0],
        "year":            row[1],
        "gdp_per_capita":  row[2],
        "life_expectancy": row[3],
        "internet_users":  row[4],
        "unemployment":    row[5],
        "inflation":       row[6],
        "renewable_energy":row[7],
    }


def _get_happiness(conn: duckdb.DuckDBPyConnection, cc: str) -> dict | None:
    """Score WHR le plus récent."""
    row = conn.execute("""
        SELECT year, happiness_score, freedom, corruption, generosity
        FROM world_happiness
        WHERE country_code = ?
        ORDER BY year DESC
        LIMIT 1
    """, [cc]).fetchone()

    if not row:
        return None
    return {
        "year":            row[0],
        "happiness_score": row[1],
        "freedom":         row[2],
        "corruption":      row[3],
        "generosity":      row[4],
    }


# ════════════════════════════════════════
# CONTEXT BUILDER PRINCIPAL
# ════════════════════════════════════════

def build_country_context(country_code: str, n_articles: int = 8) -> dict[str, Any]:
    """
    Retourne un dict structuré avec toutes les données disponibles pour un pays.

    {
      "country_code": "UKR",
      "country_name": "Ukraine",
      "gdelt":        { avg_goldstein, avg_tone, conflict_events, ... },
      "world_bank":   { gdp_per_capita, life_expectancy, ... },
      "happiness":    { happiness_score, freedom, ... },
      "articles":     [ { title, description, source, date }, ... ],
      "data_sources": ["gdelt", "world_bank", "happiness", "news"]
    }
    """
    if not Path(DB_PATH).exists():
        raise FileNotFoundError(f"Base de données introuvable : {DB_PATH}")

    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        gdelt      = _get_gdelt(conn, country_code)
        articles   = _get_articles(conn, country_code, n_articles)
        world_bank = _get_world_bank(conn, country_code)
        happiness  = _get_happiness(conn, country_code)
    finally:
        conn.close()

    country_name = (
        world_bank["country"] if world_bank
        else country_code
    )

    sources_available = []
    if gdelt:      sources_available.append("gdelt")
    if world_bank: sources_available.append("world_bank")
    if happiness:  sources_available.append("happiness")
    if articles:   sources_available.append("news")

    return {
        "country_code":   country_code,
        "country_name":   country_name,
        "gdelt":          gdelt,
        "world_bank":     world_bank,
        "happiness":      happiness,
        "articles":       articles,
        "data_sources":   sources_available,
    }


def build_llm_prompt(
    country_code: str,
    n_articles: int = 4,
    metric_context: dict | None = None,
) -> str:
    """
    Construit un prompt ciblé sur le classement/métrique actif dans l'interface.

    metric_context (optionnel) :
      { prompt_label, value_label, unit, value, rank }
    """
    ctx = build_country_context(country_code, n_articles)
    name = ctx["country_name"]
    lines: list[str] = [
        f"=== ANALYSE : {name} ({country_code}) ===\n",
    ]

    # ── GDELT ────────────────────────────────────────────────────────
    if ctx["gdelt"]:
        g = ctx["gdelt"]
        instab   = g["instability_index"]
        goldstein = g["avg_goldstein"]
        tone      = g["avg_tone"]
        conf      = g["conflict_events"]
        coop      = g["cooperation_events"]
        lines += [
            "## Signaux géopolitiques (GDELT — 7 derniers jours)",
            f"- Indice d'instabilité  : {instab:.2f}/10"
            + (" [CRITIQUE]" if instab > 7 else " [ÉLEVÉ]" if instab > 5 else ""),
            f"- Score Goldstein       : {goldstein:+.2f} (-10=conflits, +10=coopération)",
            f"- Tonalité médiatique   : {tone:+.2f} (négatif = couverture hostile)",
            f"- Événements de conflit : {conf}",
            f"- Événements coopératifs: {coop}",
            "",
        ]

    # ── WORLD BANK ───────────────────────────────────────────────────
    if ctx["world_bank"]:
        wb = ctx["world_bank"]

        def fmt(v: Any, suffix: str = "") -> str:
            return f"{v:.1f}{suffix}" if v is not None else "N/A"

        lines += [
            f"## Indicateurs économiques (World Bank {wb['year']})",
            f"- PIB/habitant          : {fmt(wb['gdp_per_capita'], ' USD')}",
            f"- Espérance de vie      : {fmt(wb['life_expectancy'], ' ans')}",
            f"- Chômage               : {fmt(wb['unemployment'], '%')}",
            f"- Inflation             : {fmt(wb['inflation'], '%')}",
            f"- Accès internet        : {fmt(wb['internet_users'], '%')}",
            f"- Énergie renouvelable  : {fmt(wb['renewable_energy'], '%')}",
            "",
        ]

    # ── WORLD HAPPINESS ──────────────────────────────────────────────
    if ctx["happiness"]:
        wh = ctx["happiness"]
        lines += [
            f"## Bien-être & gouvernance (WHR {wh['year']})",
            f"- Score de bonheur : {wh['happiness_score']:.2f}/10" if wh["happiness_score"] else "",
            f"- Liberté individuelle : {wh['freedom']:.3f}/1 (1=très libre)" if wh["freedom"] else "",
            f"- Absence de corruption : {wh['corruption']:.3f}/1 (1=très peu corrompu)" if wh["corruption"] else "",
            "",
        ]

    # ── ARTICLES NEWSAPI ─────────────────────────────────────────────
    if ctx["articles"]:
        lines.append(f"## Actualités récentes ({len(ctx['articles'])} articles — NewsAPI)")
        for i, art in enumerate(ctx["articles"], 1):
            date = f" [{art['date'][:10]}]" if art["date"] else ""
            src  = f" — {art['source']}" if art["source"] else ""
            lines.append(f"{i}. {art['title']}{src}{date}")
            if art["description"]:
                lines.append(f"   {art['description'][:200]}")
        lines.append("")

    # ── QUESTION LLM ─────────────────────────────────────────────────
    mc = metric_context or {}
    label  = mc.get("prompt_label")
    vlabel = mc.get("value_label", "")
    unit   = mc.get("unit", "")
    value  = mc.get("value")
    rank   = mc.get("rank")

    lines.append("---")

    if label and rank is not None:
        if value is not None:
            val_str = f"{value:,.2f} {unit}".strip() if unit else f"{value:,.2f}"
        else:
            val_str = "N/A"
        total = mc.get("total")
        if total and rank:
            pct = round((rank / total) * 100)
            rank_context = f"rang #{rank} sur {total} pays (top {pct}%)"
        else:
            rank_context = f"rang #{rank}"
        lines += [
            f"---",
            f"Les données ci-dessus sont les indicateurs officiels de {name}.",
            f"Question : {name} est au {rank_context} dans le classement \"{label}\" "
            f"avec {vlabel} = {val_str}.",
            f"Explique en 4 à 5 phrases en français POURQUOI ce pays obtient ce score.",
            f"Utilise les chiffres fournis ci-dessus ET tes connaissances générales sur ce pays.",
            f"Donne au moins 2 exemples concrets (politiques, événements, réalités sociales).",
            f"Rédige un texte continu, sans titre, sans liste, sans markdown.",
        ]
    elif label:
        lines += [
            f"---",
            f"Les données ci-dessus sont les indicateurs officiels de {name}.",
            f"Explique en 4 à 5 phrases en français la situation de {name} dans le contexte \"{label}\".",
            f"Utilise les chiffres fournis ET tes connaissances sur ce pays.",
            f"Donne des exemples concrets. Texte continu, sans titre, sans liste, sans markdown.",
        ]
    else:
        lines += [
            f"---",
            f"Les données ci-dessus sont les indicateurs officiels de {name}.",
            f"Explique en 4 à 5 phrases en français la situation géopolitique et économique de {name}.",
            f"Utilise les chiffres fournis ET tes connaissances sur ce pays.",
            f"Donne des exemples concrets. Texte continu, sans titre, sans liste, sans markdown.",
        ]

    return "\n".join(line for line in lines if line is not None)


# ════════════════════════════════════════
# ACCÈS RAPIDE MULTI-PAYS
# ════════════════════════════════════════

def get_top_unstable_contexts(n: int = 5) -> list[dict]:
    """Retourne les contextes des N pays les plus instables (selon GDELT)."""
    if not Path(DB_PATH).exists():
        return []

    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        tables = {r[0] for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
        ).fetchall()}
        if "gdelt_events" not in tables:
            return []
        rows = conn.execute(
            "SELECT country_code FROM gdelt_events ORDER BY instability_index DESC LIMIT ?", [n]
        ).fetchall()
    finally:
        conn.close()

    return [build_country_context(r[0]) for r in rows]


if __name__ == "__main__":
    import sys
    cc = sys.argv[1] if len(sys.argv) > 1 else "UKR"
    print(build_llm_prompt(cc))
