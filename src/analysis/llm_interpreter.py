"""
llm_interpreter.py
------------------
Deux responsabilités :
  1. Formatage des corrélations statistiques (endpoint /correlation-summary)
  2. Intégration Groq — génération rapide de narrations géopolitiques par pays

Modèle : llama-3.1-8b-instant (gratuit, ~500 tok/s, 14 400 req/jour)
Variable d'env : GROQ_API_KEY
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Generator, Iterable

from dotenv import load_dotenv

from src.analysis.correlation_engine import CorrelationResult

load_dotenv()

GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")
GROQ_MODEL   = os.getenv("GROQ_MODEL", "llama-3.1-8b-instant")

SYSTEM_PROMPT = (
    "Tu es un analyste géopolitique expert. "
    "Tu fournis des analyses factuelles, précises et nuancées en français. "
    "Tu utilises les données fournies ET tes connaissances générales sur le pays. "
    "Tu rédiges uniquement du texte continu : pas de markdown, pas de titres, "
    "pas de listes, pas de ** ni de #. Style analytique et factuel."
)


# ════════════════════════════════════════
# GROQ — utilitaires
# ════════════════════════════════════════

def _client():
    try:
        from groq import Groq
        return Groq(api_key=GROQ_API_KEY)
    except ImportError:
        raise RuntimeError("Package manquant : pip install groq")


def is_groq_available() -> bool:
    if not GROQ_API_KEY:
        return False
    try:
        client = _client()
        client.chat.completions.create(
            model=GROQ_MODEL,
            messages=[{"role": "user", "content": "ok"}],
            max_tokens=1,
        )
        return True
    except Exception:
        return False


def available_models() -> list[str]:
    return [GROQ_MODEL]


# ════════════════════════════════════════
# STREAMING — analyse pays
# ════════════════════════════════════════

def stream_groq(prompt: str, model: str = GROQ_MODEL) -> Generator[str, None, None]:
    """Yield tokens depuis Groq (SSE pour /analysis/{cc})."""
    if not GROQ_API_KEY:
        yield "[Erreur : GROQ_API_KEY manquante dans .env]"
        return
    try:
        client = _client()
        stream = client.chat.completions.create(
            model=model,
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user",   "content": prompt},
            ],
            max_tokens=400,
            temperature=0.7,
            stream=True,
        )
        for chunk in stream:
            token = chunk.choices[0].delta.content
            if token:
                yield token
    except Exception as e:
        yield f"[Erreur Groq : {e}]"


def generate_text(prompt: str, model: str = GROQ_MODEL) -> str:
    return "".join(stream_groq(prompt, model))


# ════════════════════════════════════════
# ANALYSE PAYS — entrée principale
# ════════════════════════════════════════

def stream_country_analysis(
    country_code: str,
    model: str = GROQ_MODEL,
    metric_context: dict | None = None,
) -> Generator[str, None, None]:
    from src.analysis.llm_context_builder import build_llm_prompt
    prompt = build_llm_prompt(country_code.upper(), n_articles=4, metric_context=metric_context)
    yield from stream_groq(prompt, model)


def generate_country_analysis(
    country_code: str,
    model: str = GROQ_MODEL,
    metric_context: dict | None = None,
) -> str:
    return "".join(stream_country_analysis(country_code, model, metric_context))


# ════════════════════════════════════════
# CORRÉLATIONS — formatage (inchangé)
# ════════════════════════════════════════

@dataclass
class InterpretationSummary:
    summary: str
    top_positive: list[str]
    top_negative: list[str]
    total_pairs: int


def _pretty_feature_name(feature: str) -> str:
    for prefix, suffix in [("wb__", "(économie)"), ("whr__", "(bien-être)"),
                            ("news__", "(médias)"), ("gdelt__", "(GDELT)")]:
        if feature.startswith(prefix):
            return feature.replace(prefix, "").replace("_", " ").capitalize() + f" {suffix}"
    return feature.replace("_", " ").capitalize()


def _format_row(result: CorrelationResult) -> str:
    return (
        f"{_pretty_feature_name(result.feature_x)} ↔ {_pretty_feature_name(result.feature_y)} : "
        f"Pearson={result.pearson:+.3f}, p={result.pearson_p:.3g}, "
        f"Spearman={result.spearman:+.3f}, n={result.n_samples}"
    )


def summarize_correlations(results: Iterable[CorrelationResult], top_n: int = 5) -> InterpretationSummary:
    results = sorted(results, key=lambda r: abs(r.pearson), reverse=True)
    if not results:
        return InterpretationSummary("Aucune corrélation détectée.", [], [], 0)
    pos = [r for r in results if r.pearson > 0]
    neg = [r for r in results if r.pearson < 0]
    lines = [
        f"Analyse de {len(results)} paires d'indicateurs :",
        f"Top {min(top_n, len(pos))} corrélations positives :",
        *[f"  • {_format_row(r)}" for r in pos[:top_n]],
        *(
            [f"Top {min(top_n, len(neg))} corrélations négatives :",
             *[f"  • {_format_row(r)}" for r in neg[:top_n]]]
            if neg else []
        ),
    ]
    return InterpretationSummary(
        summary="\n".join(lines),
        top_positive=[_format_row(r) for r in pos[:top_n]],
        top_negative=[_format_row(r) for r in neg[:top_n]],
        total_pairs=len(results),
    )


def interpret_correlations(results: Iterable[CorrelationResult], top_n: int = 5) -> dict:
    s = summarize_correlations(results, top_n)
    return {"summary": s.summary, "top_positive": s.top_positive,
            "top_negative": s.top_negative, "total_pairs": s.total_pairs}


if __name__ == "__main__":
    import sys
    cc = sys.argv[1] if len(sys.argv) > 1 else "FRA"
    print(f"Groq disponible : {is_groq_available()}")
    print(f"Modèle : {GROQ_MODEL}\n")
    print(generate_country_analysis(cc))
