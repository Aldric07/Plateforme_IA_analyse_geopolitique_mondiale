"""
prompt_router.py
----------------
Mappe chaque prompt prédéfini à :
  - la source (world_bank | world_happiness | news | mixed)
  - la table DuckDB à interroger
  - la requête SQL qui retourne {country_code, country, value, label}
  - les métadonnées d'affichage (titre, icône, palette de couleurs)
"""

from __future__ import annotations
from dataclasses import dataclass, field
from typing import Literal

import duckdb
import polars as pl
from pathlib import Path

from src.utils.config_loader import load_config

config  = load_config()
DB_PATH = config["database"]["path"]

Source = Literal["world_bank", "world_happiness", "news", "gdelt", "mixed"]

NEWS_COUNTRY_TO_ISO3 = {
    "ukraine": "UKR",
    "russia": "RUS",
    "israel": "ISR",
    "iran": "IRN",
    "china": "CHN",
    "myanmar": "MMR",
    "sudan": "SDN",
    "france": "FRA",
    "germany": "DEU",
    "turkey": "TUR",
    "brazil": "BRA",
    "india": "IND",
    "pakistan": "PAK",
    "venezuela": "VEN",
    "north korea": "PRK",
    "ethiopia": "ETH",
    "haiti": "HTI",
    "united states": "USA",
    "europe": None,
    "africa": None,
}

# ─────────────────────────────────────────────
# DATACLASS : définition d'un prompt prédéfini
# ─────────────────────────────────────────────
@dataclass
class PromptDefinition:
    id:          str            # slug unique ex: "happiest_countries"
    label:       str            # texte affiché sur le bouton UI
    icon:        str            # emoji
    source:      Source
    sql:         str            # requête SQL → colonnes: country_code, country, value
    value_label: str            # légende de la valeur ex: "Score bonheur"
    unit:        str            # ex: "%", "score", "M$"
    color_scale: list[str]      # dégradé de couleurs [bas → haut]
    description: str = ""       # tooltip / description courte
    tags:        list[str] = field(default_factory=list)


# ─────────────────────────────────────────────
# PALETTES DE COULEURS
# ─────────────────────────────────────────────
PALETTES = {
    "green":    ["#f7fcf0", "#addd8e", "#31a354", "#006837"],
    "blue":     ["#eff3ff", "#9ecae1", "#3182bd", "#08519c"],
    "orange":   ["#feedde", "#fdbe85", "#fd8d3c", "#d94701"],
    "red":      ["#fff5f0", "#fc9272", "#de2d26", "#67000d"],
    "purple":   ["#f2f0f7", "#cbc9e2", "#9e9ac8", "#6a51a3"],
    "yellow":   ["#ffffe5", "#f7dc6f", "#f39c12", "#b7950b"],
    "teal":     ["#e5f5f9", "#99d8c9", "#2ca25f", "#006d2c"],
    "diverging":["#d73027", "#f46d43", "#e0f3f8", "#74add1", "#313695"],
}

# ─────────────────────────────────────────────
# CATALOGUE DES PROMPTS PRÉDÉFINIS
# ─────────────────────────────────────────────
PREDEFINED_PROMPTS: list[PromptDefinition] = [

    # ── WORLD HAPPINESS REPORT ──────────────────────────────────────
    PromptDefinition(
        id          = "happiest_countries",
        label       = "Pays les plus heureux",
        icon        = "😊",
        source      = "world_happiness",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(happiness_score), 2) AS value
            FROM world_happiness
            WHERE happiness_score IS NOT NULL
              AND year >= 2020
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Score de bonheur",
        unit        = "/ 10",
        color_scale = PALETTES["yellow"],
        description = "Indice de bonheur moyen (2020-2024) — World Happiness Report",
        tags        = ["bien-être", "qualité de vie"],
    ),

    PromptDefinition(
        id          = "most_free_countries",
        label       = "Pays les plus libres",
        icon        = "🕊️",
        source      = "world_happiness",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(freedom), 3) AS value
            FROM world_happiness
            WHERE freedom IS NOT NULL
              AND year >= 2020
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Score de liberté",
        unit        = "/ 1",
        color_scale = PALETTES["blue"],
        description = "Liberté de faire ses propres choix de vie — World Happiness Report",
        tags        = ["liberté", "démocratie"],
    ),

    PromptDefinition(
        id          = "most_generous_countries",
        label       = "Pays les plus généreux",
        icon        = "🤝",
        source      = "world_happiness",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(generosity), 3) AS value
            FROM world_happiness
            WHERE generosity IS NOT NULL
              AND year >= 2020
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Score de générosité",
        unit        = "/ 1",
        color_scale = PALETTES["teal"],
        description = "Générosité perçue de la population — World Happiness Report",
        tags        = ["solidarité", "société"],
    ),

    PromptDefinition(
        id          = "least_corrupt_countries",
        label       = "Pays les moins corrompus",
        icon        = "⚖️",
        source      = "world_happiness",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(1 - AVG(corruption), 3) AS value
            FROM world_happiness
            WHERE corruption IS NOT NULL
              AND year >= 2020
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Score d'intégrité",
        unit        = "/ 1",
        color_scale = PALETTES["green"],
        description = "Inverse de la perception de corruption (1 = très intègre)",
        tags        = ["gouvernance", "confiance"],
    ),

    # ── WORLD BANK ───────────────────────────────────────────────────
    PromptDefinition(
        id          = "highest_gdp_per_capita",
        label       = "PIB par habitant le plus élevé",
        icon        = "📈",
        source      = "world_bank",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(gdp_per_capita), 0) AS value
            FROM world_bank_data
            WHERE gdp_per_capita IS NOT NULL
              AND year >= 2020
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "PIB par habitant",
        unit        = "USD",
        color_scale = PALETTES["green"],
        description = "PIB par habitant moyen (2020-2023) — Banque Mondiale",
        tags        = ["économie", "richesse"],
    ),

    PromptDefinition(
        id          = "least_populated",
        label       = "Pays les moins surpeuplés",
        icon        = "👥",
        source      = "world_bank",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(population) / 1e6, 2) AS value
            FROM world_bank_data
            WHERE population IS NOT NULL
              AND year = (SELECT MAX(year) FROM world_bank_data WHERE population IS NOT NULL)
            GROUP BY country_code, country
            ORDER BY value ASC
        """,
        value_label = "Population",
        unit        = "M hab.",
        color_scale = list(reversed(PALETTES["orange"])),
        description = "Population totale (dernière année disponible) — Banque Mondiale",
        tags        = ["démographie", "densité"],
    ),

    PromptDefinition(
        id          = "renewable_energy_leaders",
        label       = "Leaders en énergie renouvelable",
        icon        = "⚡",
        source      = "world_bank",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(renewable_energy), 1) AS value
            FROM world_bank_data
            WHERE renewable_energy IS NOT NULL
              AND year >= 2019
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Part d'énergie renouvelable",
        unit        = "%",
        color_scale = PALETTES["teal"],
        description = "% d'énergie renouvelable dans la consommation finale — Banque Mondiale",
        tags        = ["énergie", "environnement", "climat"],
    ),

    PromptDefinition(
        id          = "most_connected_countries",
        label       = "Pays les plus connectés",
        icon        = "🌐",
        source      = "world_bank",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(internet_users), 1) AS value
            FROM world_bank_data
            WHERE internet_users IS NOT NULL
              AND year >= 2020
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Utilisateurs internet",
        unit        = "%",
        color_scale = PALETTES["blue"],
        description = "% de la population utilisant internet — Banque Mondiale",
        tags        = ["technologie", "numérique"],
    ),

    PromptDefinition(
        id          = "most_touristic_countries",
        label       = "Pays les plus touristiques",
        icon        = "✈️",
        source      = "world_bank",
        sql         = """
            SELECT
                country_code,
                country,
                ROUND(AVG(tourism) / 1e6, 1) AS value
            FROM world_bank_data
            WHERE tourism IS NOT NULL
              AND year >= 2018
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Arrivées touristiques",
        unit        = "M / an",
        color_scale = PALETTES["purple"],
        description = "Arrivées de touristes internationaux (millions) — Banque Mondiale",
        tags        = ["tourisme", "voyage"],
    ),

    # ── NEWS API ─────────────────────────────────────────────────────
    PromptDefinition(
        id          = "most_mentioned_conflicts",
        label       = "Pays en conflit (médias)",
        icon        = "⚔️",
        source      = "news",
        sql         = """
            SELECT
                country_code,
                country,
                COUNT(*) AS value
            FROM newsapi_articles
            WHERE country_code IS NOT NULL
              AND (
                title       ILIKE '%war%'      OR title       ILIKE '%conflict%'
                OR title    ILIKE '%military%' OR title       ILIKE '%coup%'
                OR title    ILIKE '%invasion%' OR title       ILIKE '%attack%'
                OR title    ILIKE '%missile%'  OR title       ILIKE '%troops%'
                OR title    ILIKE '%killed%'   OR title       ILIKE '%offensive%'
                OR description ILIKE '%war%'      OR description ILIKE '%conflict%'
                OR description ILIKE '%military%' OR description ILIKE '%invasion%'
                OR description ILIKE '%attack%'   OR description ILIKE '%troops%'
              )
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Articles sur conflits",
        unit        = "articles",
        color_scale = PALETTES["red"],
        description = "Nombre d'articles médias sur les conflits (30 derniers jours) — NewsAPI",
        tags        = ["conflit", "guerre", "sécurité"],
    ),

    PromptDefinition(
        id          = "economic_crisis_media",
        label       = "Crises économiques (médias)",
        icon        = "📉",
        source      = "news",
        sql         = """
            SELECT
                country_code,
                country,
                COUNT(*) AS value
            FROM newsapi_articles
            WHERE country_code IS NOT NULL
              AND (
                title       ILIKE '%crisis%'    OR title       ILIKE '%recession%'
                OR title    ILIKE '%inflation%' OR title       ILIKE '%IMF%'
                OR title    ILIKE '%sanctions%' OR title       ILIKE '%debt%'
                OR title    ILIKE '%economy%'   OR title       ILIKE '%gdp%'
                OR title    ILIKE '%tariff%'    OR title       ILIKE '%unemployment%'
                OR description ILIKE '%crisis%'    OR description ILIKE '%recession%'
                OR description ILIKE '%inflation%' OR description ILIKE '%sanctions%'
                OR description ILIKE '%economy%'   OR description ILIKE '%gdp%'
              )
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Articles sur crises éco.",
        unit        = "articles",
        color_scale = PALETTES["orange"],
        description = "Couverture médiatique des crises économiques (30 j.) — NewsAPI",
        tags        = ["économie", "crise", "instabilité"],
    ),

    PromptDefinition(
        id          = "media_coverage",
        label       = "Couverture médiatique mondiale",
        icon        = "📰",
        source      = "news",
        sql         = """
            SELECT
                country_code,
                country,
                COUNT(*) AS value
            FROM newsapi_articles
            WHERE country_code IS NOT NULL
            GROUP BY country_code, country
            ORDER BY value DESC
        """,
        value_label = "Articles collectés",
        unit        = "articles",
        color_scale = PALETTES["blue"],
        description = "Nombre total d'articles collectés par pays (30 derniers jours) — NewsAPI",
        tags        = ["médias", "couverture", "presse"],
    ),

    # ── GDELT ────────────────────────────────────────────────────────
    PromptDefinition(
        id          = "most_unstable_countries",
        label       = "Pays les plus instables",
        icon        = "🔥",
        source      = "gdelt",
        sql         = """
            SELECT
                g.country_code,
                COALESCE(wb.country, g.country_code) AS country,
                ROUND(g.instability_index, 2) AS value
            FROM gdelt_events g
            LEFT JOIN (
                SELECT DISTINCT country_code, FIRST(country) AS country
                FROM world_bank_data GROUP BY country_code
            ) wb ON g.country_code = wb.country_code
            WHERE g.instability_index IS NOT NULL
            ORDER BY value DESC
        """,
        value_label = "Indice d'instabilité",
        unit        = "/ 10",
        color_scale = PALETTES["red"],
        description = "Indice composite GDELT : hostilité + tonalité médiatique + ratio conflits (7 derniers jours)",
        tags        = ["instabilité", "conflit", "géopolitique", "GDELT"],
    ),

    PromptDefinition(
        id          = "most_hostile_media_coverage",
        label       = "Couverture médiatique hostile",
        icon        = "📡",
        source      = "gdelt",
        sql         = """
            SELECT
                g.country_code,
                COALESCE(wb.country, g.country_code) AS country,
                ROUND(g.avg_tone, 2) AS value
            FROM gdelt_events g
            LEFT JOIN (
                SELECT DISTINCT country_code, FIRST(country) AS country
                FROM world_bank_data GROUP BY country_code
            ) wb ON g.country_code = wb.country_code
            WHERE g.avg_tone IS NOT NULL
            ORDER BY value ASC
        """,
        value_label = "Tonalité médiatique",
        unit        = "(négatif = hostile)",
        color_scale = list(reversed(PALETTES["orange"])),
        description = "Tonalité moyenne des articles médias mondiaux par pays — GDELT AvgTone",
        tags        = ["médias", "opinion", "tonalité", "GDELT"],
    ),

    PromptDefinition(
        id          = "most_cooperative_countries",
        label       = "Pays les plus coopératifs",
        icon        = "🤝",
        source      = "gdelt",
        sql         = """
            SELECT
                g.country_code,
                COALESCE(wb.country, g.country_code) AS country,
                ROUND(g.avg_goldstein, 2) AS value
            FROM gdelt_events g
            LEFT JOIN (
                SELECT DISTINCT country_code, FIRST(country) AS country
                FROM world_bank_data GROUP BY country_code
            ) wb ON g.country_code = wb.country_code
            WHERE g.avg_goldstein IS NOT NULL
            ORDER BY value DESC
        """,
        value_label = "Score de coopération",
        unit        = "(-10 à +10)",
        color_scale = PALETTES["teal"],
        description = "Score GoldsteinScale moyen : +10 = coopération maximale, -10 = conflit maximal — GDELT",
        tags        = ["coopération", "diplomatie", "paix", "GDELT"],
    ),

    PromptDefinition(
        id          = "most_conflict_events",
        label       = "Foyers de conflits (GDELT)",
        icon        = "💥",
        source      = "gdelt",
        sql         = """
            SELECT
                g.country_code,
                COALESCE(wb.country, g.country_code) AS country,
                g.conflict_events AS value
            FROM gdelt_events g
            LEFT JOIN (
                SELECT DISTINCT country_code, FIRST(country) AS country
                FROM world_bank_data GROUP BY country_code
            ) wb ON g.country_code = wb.country_code
            WHERE g.conflict_events IS NOT NULL
              AND g.conflict_events > 0
            ORDER BY value DESC
        """,
        value_label = "Événements de conflit",
        unit        = "événements",
        color_scale = PALETTES["purple"],
        description = "Nombre d'événements de type conflit/hostilité recensés par GDELT (7 derniers jours)",
        tags        = ["conflit", "guerre", "hostilité", "GDELT"],
    ),

    # ── MIXTE (WB + WHR) ─────────────────────────────────────────────
    PromptDefinition(
        id          = "best_quality_of_life",
        label       = "Meilleure qualité de vie",
        icon        = "🏆",
        source      = "mixed",
        sql         = """
            WITH wb AS (
                SELECT country_code, country,
                    AVG(gdp_per_capita)  AS gdp,
                    AVG(life_expectancy) AS life_exp,
                    AVG(internet_users)  AS internet
                FROM world_bank_data
                WHERE year >= 2020
                GROUP BY country_code, country
            ),
            whr AS (
                SELECT country_code,
                    AVG(happiness_score) AS happiness,
                    AVG(freedom)         AS freedom
                FROM world_happiness
                WHERE year >= 2020
                GROUP BY country_code
            )
            SELECT
                wb.country_code,
                wb.country,
                ROUND(
                    (
                        COALESCE(happiness / 10.0,  0) * 0.35 +
                        COALESCE(freedom,            0) * 0.25 +
                        COALESCE(life_exp / 100.0,   0) * 0.25 +
                        COALESCE(internet / 100.0,   0) * 0.15
                    ), 3
                ) AS value
            FROM wb
            LEFT JOIN whr ON wb.country_code = whr.country_code
            WHERE happiness IS NOT NULL
            ORDER BY value DESC
        """,
        value_label = "Indice qualité de vie",
        unit        = "/ 1",
        color_scale = PALETTES["green"],
        description = "Score composite : bonheur (35%) + liberté (25%) + espérance de vie (25%) + internet (15%)",
        tags        = ["bien-être", "qualité de vie", "composite"],
    ),
]

# Index par id pour accès rapide
PROMPTS_BY_ID: dict[str, PromptDefinition] = {p.id: p for p in PREDEFINED_PROMPTS}


# ─────────────────────────────────────────────
# RUNNER : exécute la requête SQL sur DuckDB
# ─────────────────────────────────────────────
def run_prompt(prompt_id: str) -> dict:
    """
    Exécute le prompt prédéfini et retourne un dict prêt pour l'API :
    {
        meta: { id, label, icon, value_label, unit, color_scale, description },
        data: [ { country_code, country, value }, ... ]
    }
    """
    if prompt_id not in PROMPTS_BY_ID:
        raise ValueError(f"Prompt inconnu : '{prompt_id}'. "
                         f"IDs disponibles : {list(PROMPTS_BY_ID.keys())}")

    prompt = PROMPTS_BY_ID[prompt_id]

    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        # Vérification : la table GDELT existe-t-elle ?
        if prompt.source == "gdelt":
            existing_tables = {
                row[0] for row in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
                ).fetchall()
            }
            if "gdelt_events" not in existing_tables:
                conn.close()
                return {
                    "meta": {
                        "id": prompt.id, "label": prompt.label, "icon": prompt.icon,
                        "source": prompt.source, "value_label": prompt.value_label,
                        "unit": prompt.unit, "color_scale": prompt.color_scale,
                        "description": "⚠ Données GDELT non encore collectées. "
                                       "Lance : python -m src.core.orchestrator --only gdelt",
                        "tags": prompt.tags, "total": 0,
                    },
                    "data": [],
                }

        prompt_sql = prompt.sql
        if prompt.source == "news":
            existing_cols = {
                row[0] for row in conn.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = 'newsapi_articles'"
                ).fetchall()
            }
            if "country_code" not in existing_cols:
                prompt_sql = prompt.sql.replace(
                    "SELECT\n                country_code,\n                country,",
                    "SELECT\n                country AS country_code,\n                country,"
                )
                prompt_sql = prompt_sql.replace(
                    "GROUP BY country_code, country",
                    "GROUP BY country, country"
                )

        df: pl.DataFrame = conn.execute(prompt_sql).pl()
    finally:
        conn.close()

    if prompt.source == "news":
        df = df.with_columns(
            pl.when(
                pl.col("country_code").is_null() |
                (pl.col("country_code") == "") |
                (pl.col("country_code").str.len_chars() != 3)
            )
            .then(
                pl.col("country").map_elements(
                    lambda c: NEWS_COUNTRY_TO_ISO3.get(c.lower(), None)
                    if isinstance(c, str) else None,
                    return_dtype=pl.Utf8
                )
            )
            .otherwise(pl.col("country_code"))
            .alias("country_code")
        )

    # Nettoyage : supprimer les lignes sans country_code
    df = df.filter(
        pl.col("country_code").is_not_null() &
        (pl.col("country_code") != "")
    )

    records = df.to_dicts()

    return {
        "meta": {
            "id":          prompt.id,
            "label":       prompt.label,
            "icon":        prompt.icon,
            "source":      prompt.source,
            "value_label": prompt.value_label,
            "unit":        prompt.unit,
            "color_scale": prompt.color_scale,
            "description": prompt.description,
            "tags":        prompt.tags,
            "total":       len(records),
        },
        "data": records,
    }


def list_prompts() -> list[dict]:
    """Retourne la liste des prompts disponibles pour l'UI (sans SQL)."""
    return [
        {
            "id":          p.id,
            "label":       p.label,
            "icon":        p.icon,
            "source":      p.source,
            "description": p.description,
            "tags":        p.tags,
        }
        for p in PREDEFINED_PROMPTS
    ]


if __name__ == "__main__":
    print("=== Prompts disponibles ===")
    for p in list_prompts():
        print(f"  {p['icon']} [{p['source']:15}] {p['id']}")
