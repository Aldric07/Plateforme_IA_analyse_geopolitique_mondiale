from __future__ import annotations

from datetime import datetime
from typing import Any

import polars as pl

CURRENT_YEAR = datetime.now().year


def drop_invalid_rows(df: pl.DataFrame, required_columns: list[str]) -> pl.DataFrame:
    """Supprime les lignes manquantes sur les colonnes requises."""
    for col in required_columns:
        if col not in df.columns:
            raise ValueError(f"Colonne requise manquante : {col}")
    mask = pl.lit(True)
    for col in required_columns:
        mask = mask & pl.col(col).is_not_null()
    return df.filter(mask)


def drop_duplicates(df: pl.DataFrame, subset: list[str]) -> pl.DataFrame:
    """Supprime les doublons sur les clés principales."""
    existing = [c for c in subset if c in df.columns]
    if not existing:
        return df
    return df.unique(subset=existing)


def filter_year_range(
    df: pl.DataFrame,
    year_col: str = "year",
    min_year: int = 1960,
    max_year: int = CURRENT_YEAR,
) -> pl.DataFrame:
    """Garde uniquement les années plausibles."""
    if year_col not in df.columns:
        return df
    return df.filter(
        pl.col(year_col).is_not_null() &
        pl.col(year_col).is_between(min_year, max_year)
    )


def filter_numeric_ranges(
    df: pl.DataFrame,
    ranges: dict[str, tuple[float, float]],
) -> pl.DataFrame:
    """Filtre les valeurs numériques en dehors des bornes plausibles."""
    for col, (low, high) in ranges.items():
        if col not in df.columns:
            continue
        df = df.filter(
            pl.col(col).is_null() | pl.col(col).is_between(low, high)
        )
    return df


def clean_world_bank_dataset(df: pl.DataFrame) -> pl.DataFrame:
    """Nettoie le dataset World Bank avant stockage."""
    required = ["country", "country_code", "year"]
    df = drop_invalid_rows(df, required)
    df = filter_year_range(df, "year", 1960, CURRENT_YEAR)
    df = drop_duplicates(df, ["country_code", "year"])

    ranges = {
        "gdp_per_capita": (0.0, 500_000_000.0),
        "population": (0.0, 2_500_000_000.0),
        "renewable_energy": (0.0, 100.0),
        "internet_users": (0.0, 100.0),
        "tourism": (0.0, 2_000_000_000.0),
        "life_expectancy": (20.0, 90.0),
        "gdp": (0.0, 100_000_000_000_000.0),
        "unemployment": (0.0, 100.0),
        "inflation": (-50.0, 200.0),
        "education": (0.0, 110.0),
        "net_migration": (-50_000_000.0, 50_000_000.0),
        "poverty_rate": (0.0, 100.0),
        "child_mortality": (0.0, 200.0),
        "battle_deaths": (0.0, 500_000.0),
        "gini_index": (0.0, 100.0),
        "urban_population": (0.0, 100.0),
    }
    df = filter_numeric_ranges(df, ranges)
    return df


def clean_world_happiness_dataset(df: pl.DataFrame) -> pl.DataFrame:
    """Nettoie le dataset World Happiness avant stockage."""
    required = ["country", "year", "happiness_score"]
    df = drop_invalid_rows(df, required)
    df = filter_year_range(df, "year", 2005, CURRENT_YEAR)
    df = drop_duplicates(df, ["country", "year"])

    ranges = {
        "happiness_score": (0.0, 10.0),
        "social_support": (0.0, 1.0),
        "life_expectancy": (20.0, 90.0),
        "freedom": (0.0, 1.0),
        "generosity": (-1.0, 1.0),
        "corruption": (0.0, 1.0),
    }
    df = filter_numeric_ranges(df, ranges)
    return df


def clean_newsapi_dataset(df: pl.DataFrame) -> pl.DataFrame:
    """Nettoie le dataset NewsAPI avant stockage."""
    required = ["article_id", "query", "country", "country_code", "title", "url", "date"]
    df = drop_invalid_rows(df, required)
    df = filter_year_range(df, "year", 2000, CURRENT_YEAR)
    df = drop_duplicates(df, ["article_id"])

    # Réduire les articles invalides sans année ou dont l'URL est vide
    if "year" in df.columns:
        df = df.filter(pl.col("year").is_not_null())

    return df


def report_cleaning_summary(df: pl.DataFrame, name: str) -> None:
    """Affiche un résumé du nettoyage dans la console."""
    print(f"\n=== CLEANING — {name} ===")
    print(f"Rows after cleaning: {df.height}")
    print(f"Columns: {df.columns}")
    print(f"Null counts:\n{df.null_count()}")
