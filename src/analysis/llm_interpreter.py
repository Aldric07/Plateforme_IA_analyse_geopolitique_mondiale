"""
llm_interpreter.py
------------------
Deux responsabilités :
  1. Formatage des corrélations statistiques (endpoint /correlation-summary)
  2. Intégration Ollama — génération de narrations géopolitiques par pays

Modèle par défaut : qwen2.5:3b
Variables d'env   : OLLAMA_MODEL, OLLAMA_HOST
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Generator, Iterable

import requests as req
from dotenv import load_dotenv

from src.analysis.correlation_engine import CorrelationResult

load_dotenv()

OLLAMA_HOST   = os.getenv("OLLAMA_HOST",  "http://localhost:11434")
DEFAULT_MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5:3b")


# ════════════════════════════════════════
# OLLAMA — utilitaires
# ════════════════════════════════════════

def is_ollama_available() -> bool:
    try:
        r = req.get(f"{OLLAMA_HOST}/api/tags", timeout=3)
        return r.status_code == 200
    except Exception:
        return False


def available_models() -> list[str]:
    try:
        r = req.get(f"{OLLAMA_HOST}/api/tags", timeout=3)
        return [m["name"] for m in r.json().get("models", [])]
    except Exception:
        return []


def stream_ollama(prompt: str, model: str = DEFAULT_MODEL) -> Generator[str, None, None]:
    """Yield tokens depuis Ollama (SSE pour /analysis/{cc})."""
    try:
        with req.post(
            f"{OLLAMA_HOST}/api/generate",
            json={"model": model, "prompt": prompt, "stream": True, "num_predict": 220},
            stream=True,
            timeout=180,
        ) as r:
            if r.status_code != 200:
                yield f"\n[Erreur Ollama HTTP {r.status_code}]"
                return
            for raw_line in r.iter_lines():
                if not raw_line:
                    continue
                try:
                    data = json.loads(raw_line)
                except json.JSONDecodeError:
                    continue
                token = data.get("response", "")
                if token:
                    yield token
                if data.get("done"):
                    break
    except req.exceptions.ConnectionError:
        yield "\n[Ollama non disponible — lance : ollama serve]"
    except Exception as e:
        yield f"\n[Erreur : {e}]"


def generate_text(prompt: str, model: str = DEFAULT_MODEL) -> str:
    return "".join(stream_ollama(prompt, model))


# ════════════════════════════════════════
# ANALYSE PAYS — entrée principale
# ════════════════════════════════════════

def stream_country_analysis(
    country_code: str,
    model: str = DEFAULT_MODEL,
    metric_context: dict | None = None,
) -> Generator[str, None, None]:
    from src.analysis.llm_context_builder import build_llm_prompt
    prompt = build_llm_prompt(country_code.upper(), n_articles=4, metric_context=metric_context)
    yield from stream_ollama(prompt, model)


def generate_country_analysis(
    country_code: str,
    model: str = DEFAULT_MODEL,
    metric_context: dict | None = None,
) -> str:
    return "".join(stream_country_analysis(country_code, model, metric_context))


# ════════════════════════════════════════
# CORRÉLATIONS — formatage (existant)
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


def summarize_correlations(
    results: Iterable[CorrelationResult],
    top_n: int = 5,
) -> InterpretationSummary:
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


def interpret_correlations(
    results: Iterable[CorrelationResult],
    top_n: int = 5,
) -> dict[str, object]:
    s = summarize_correlations(results, top_n)
    return {
        "summary":      s.summary,
        "top_positive": s.top_positive,
        "top_negative": s.top_negative,
        "total_pairs":  s.total_pairs,
    }


if __name__ == "__main__":
    import sys
    cc = sys.argv[1] if len(sys.argv) > 1 else "FRA"
    print(f"Ollama disponible : {is_ollama_available()}")
    print(f"Modèles : {available_models()}")
    print(f"\nAnalyse {cc}...\n")
    print(generate_country_analysis(cc))
