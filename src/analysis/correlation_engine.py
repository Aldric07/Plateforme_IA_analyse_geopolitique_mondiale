from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Iterable

import duckdb
import numpy as np
import polars as pl
from scipy.stats import pearsonr, spearmanr

from src.utils.config_loader import load_config

config = load_config()
DB_PATH = config["database"]["path"]

MIN_SAMPLES = 12
OUTPUT_DIR = Path("data/processed")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


@dataclass
class CorrelationResult:
    feature_x: str
    feature_y: str
    pearson: float
    pearson_p: float
    spearman: float
    spearman_p: float
    n_samples: int


def _load_table(table_name: str) -> pl.DataFrame:
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        return conn.execute(f"SELECT * FROM {table_name}").pl()
    finally:
        conn.close()


def _load_news_table() -> pl.DataFrame | None:
    conn = duckdb.connect(DB_PATH, read_only=True)
    try:
        tables = {
            row[0] for row in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        if "newsapi_articles" not in tables:
            return None
    finally:
        conn.close()

    news = _load_table("newsapi_articles")
    if news.is_empty():
        return None
    return news


def _aggregate_news_signals(news: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    news = news.with_columns(
        pl.col("query").cast(pl.Utf8).str.to_lowercase().alias("query_lower")
    )
    news = news.with_columns(
        pl.when(
            pl.col("query_lower").str.contains("war|conflict|military|coup")
        )
        .then(1)
        .otherwise(0)
        .alias("conflict_flag"),
        pl.when(
            pl.col("query_lower").str.contains("crisis|recession|inflation|imf")
        )
        .then(1)
        .otherwise(0)
        .alias("economic_flag")
    )

    news_year = (
        news.group_by(["country_code", "year"])
            .agg([
                pl.first("country").alias("country"),
                pl.count().alias("news_total_articles"),
                pl.sum("conflict_flag").alias("news_conflict_articles"),
                pl.sum("economic_flag").alias("news_economic_articles"),
            ])
            .with_columns(
                pl.when(
                    pl.col("country_code").is_not_null() &
                    (pl.col("country_code") != "")
                )
                .then(pl.col("country_code"))
                .otherwise(pl.col("country"))
                .alias("join_key")
            )
            .with_columns(pl.col("year").cast(pl.Int32))
    )

    news_country = (
        news.with_columns(
            pl.when(
                pl.col("country_code").is_not_null() &
                (pl.col("country_code") != "")
            )
            .then(pl.col("country_code"))
            .otherwise(pl.col("country"))
            .alias("join_key")
        )
        .group_by("join_key")
        .agg([
            pl.first("country").alias("country"),
            pl.count().alias("news_total_articles"),
            pl.sum("conflict_flag").alias("news_conflict_articles"),
            pl.sum("economic_flag").alias("news_economic_articles"),
        ])
    )

    news_year = news_year.rename({
        "news_total_articles": "news__total_articles",
        "news_conflict_articles": "news__conflict_articles",
        "news_economic_articles": "news__economic_articles",
    })
    news_country = news_country.rename({
        "news_total_articles": "news__country_total_articles",
        "news_conflict_articles": "news__country_conflict_articles",
        "news_economic_articles": "news__country_economic_articles",
    })

    return news_year, news_country


def _make_join_key(df: pl.DataFrame) -> pl.DataFrame:
    if "country_code" not in df.columns or "country" not in df.columns:
        raise ValueError("Les tables doivent contenir les colonnes country_code et country")

    return df.with_columns(
        pl.when(
            pl.col("country_code").is_not_null() & (pl.col("country_code") != "")
        )
        .then(pl.col("country_code"))
        .otherwise(pl.col("country"))
        .alias("join_key")
    )


def load_joined_dataset() -> pl.DataFrame:
    """Charge et aligne World Bank + World Happiness sur un join_key par pays et année."""
    world_bank = _load_table("world_bank_data")
    world_happiness = _load_table("world_happiness")

    world_bank = _make_join_key(world_bank).with_columns(pl.col("year").cast(pl.Int32))
    world_happiness = _make_join_key(world_happiness).with_columns(pl.col("year").cast(pl.Int32))

    world_bank = world_bank.rename(
        {col: f"wb__{col}" for col in world_bank.columns if col not in ["join_key", "year"]}
    )
    world_happiness = world_happiness.rename(
        {col: f"whr__{col}" for col in world_happiness.columns if col not in ["join_key", "year"]}
    )

    joined = world_bank.join(world_happiness, on=["join_key", "year"], how="inner")

    news = _load_news_table()
    if news is not None:
        news_year, news_country = _aggregate_news_signals(news)
        joined = joined.join(news_year, on=["join_key", "year"], how="left")
        joined = joined.join(news_country, on=["join_key"], how="left")

    if joined.is_empty():
        raise RuntimeError("Aucune ligne commune trouvée entre world_bank_data et world_happiness.")

    return joined


NUMERIC_TYPES = (
    pl.Int8, pl.Int16, pl.Int32, pl.Int64,
    pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64,
    pl.Float16, pl.Float32, pl.Float64,
)


def _numeric_feature_columns(df: pl.DataFrame, prefix: str) -> list[str]:
    return [
        col for col, dtype in df.schema.items()
        if col.startswith(prefix) and isinstance(dtype, NUMERIC_TYPES)
    ]


def _safe_correlation(x: np.ndarray, y: np.ndarray) -> tuple[float, float, float, float] | None:
    if x.size < MIN_SAMPLES or y.size < MIN_SAMPLES:
        return None
    if np.nanstd(x) == 0 or np.nanstd(y) == 0:
        return None
    try:
        pearson_corr, pearson_p = pearsonr(x, y)
    except Exception:
        return None
    try:
        spearman_corr, spearman_p = spearmanr(x, y)
    except Exception:
        return None

    if not np.isfinite(pearson_corr) or not np.isfinite(spearman_corr):
        return None

    return pearson_corr, pearson_p, spearman_corr, spearman_p


def compute_correlations(df: pl.DataFrame) -> list[CorrelationResult]:
    bank_features = _numeric_feature_columns(df, "wb__")
    happy_features = _numeric_feature_columns(df, "whr__")

    if not bank_features and not happy_features:
        raise RuntimeError(
            "Pas assez de variables numériques pour calculer la corrélation."
        )

    news_features = _numeric_feature_columns(df, "news__")

    results: list[CorrelationResult] = []

    def compute_pairs(cols_a: list[str], cols_b: list[str]) -> None:
        for a in cols_a:
            for b in cols_b:
                pair_df = df.select([a, b]).drop_nulls()
                if pair_df.is_empty():
                    continue

                data = pair_df.to_numpy()
                x = data[:, 0].astype(float)
                y = data[:, 1].astype(float)
                corr = _safe_correlation(x, y)
                if corr is None:
                    continue

                pearson_corr, pearson_p, spearman_corr, spearman_p = corr
                results.append(
                    CorrelationResult(
                        feature_x=a,
                        feature_y=b,
                        pearson=pearson_corr,
                        pearson_p=pearson_p,
                        spearman=spearman_corr,
                        spearman_p=spearman_p,
                        n_samples=len(x),
                    )
                )

    if bank_features and happy_features:
        compute_pairs(bank_features, happy_features)

    if news_features:
        if bank_features:
            compute_pairs(bank_features, news_features)
        if happy_features:
            compute_pairs(happy_features, news_features)

    return results


def rank_correlations(results: Iterable[CorrelationResult]) -> list[CorrelationResult]:
    return sorted(results, key=lambda item: abs(item.pearson), reverse=True)


def _format_value(value: float) -> str:
    return f"{value:+.3f}"


def report_top_correlations(
    results: list[CorrelationResult],
    top_n: int = 10,
) -> None:
    if not results:
        print("Aucune corrélation significative calculée.")
        return

    sorted_results = rank_correlations(results)
    positive = [r for r in sorted_results if r.pearson > 0]
    negative = [r for r in sorted_results if r.pearson < 0]

    def print_section(title: str, items: list[CorrelationResult]) -> None:
        print(f"\n--- {title} ---")
        print(
            "feature_x | feature_y | pearson | spearman | n_samples"
        )
        print("-" * 72)
        for row in items[:top_n]:
            print(
                f"{row.feature_x:30} | {row.feature_y:30} | "
                f"{_format_value(row.pearson):>7} | {row.spearman:+.3f} | {row.n_samples:>4}"
            )

    print_section("Top corrélations positives", positive)
    print_section("Top corrélations négatives", negative)


def save_results(results: list[CorrelationResult], file_name: str | None = None) -> Path:
    if file_name is None:
        file_name = f"correlations_{Path(DB_PATH).stem}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    output_path = OUTPUT_DIR / file_name
    rows = [
        {
            "feature_x": r.feature_x,
            "feature_y": r.feature_y,
            "pearson": r.pearson,
            "pearson_p": r.pearson_p,
            "spearman": r.spearman,
            "spearman_p": r.spearman_p,
            "n_samples": r.n_samples,
        }
        for r in results
    ]
    pl.DataFrame(rows).write_csv(output_path)
    return output_path


def run_correlation_analysis(top_n: int = 10) -> list[CorrelationResult]:
    print("=== CORRELATION ANALYSIS ===")
    joined = load_joined_dataset()
    news_count = len(_numeric_feature_columns(joined, 'news__'))
    wb_count = len(_numeric_feature_columns(joined, 'wb__'))
    whr_count = len(_numeric_feature_columns(joined, 'whr__'))
    header = f"Variables disponibles : {wb_count} WB x {whr_count} WHR"
    if news_count:
        header += f" x {news_count} News"
    print(f"Lignes alignées sur pays+année : {joined.height}")
    print(header)

    results = compute_correlations(joined)
    print(f"Corrélations calculées : {len(results)}")
    report_top_correlations(results, top_n=top_n)

    output_path = save_results(results)
    print(f"Résultats sauvegardés : {output_path}")
    return results


if __name__ == "__main__":
    run_correlation_analysis(top_n=12)
