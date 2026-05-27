# 🌍 WorldMap — Global Data Explorer

Carte du monde interactive alimentée par **World Bank**, **World Happiness Report** et **NewsAPI**.

---

## Structure du projet

```
project/
├── src/
│   ├── scrapers/
│   │   ├── world_bank.py         ✅ (ton fichier, amélioré)
│   │   ├── world_happiness.py    ✅ (ton fichier, amélioré)
│   │   └── news_scrapping.py     ✅ (ton fichier, amélioré)
│   ├── core/
│   │   ├── prompt_router.py      ★ NOUVEAU — mappe prompts → SQL
│   │   └── orchestrator.py       ★ NOUVEAU — lance les 3 pipelines
│   └── utils/
│       └── config_loader.py      (existant)
├── api/
│   └── main.py                   ★ NOUVEAU — FastAPI
├── front/
│   └── index.html                ★ NOUVEAU — Carte D3.js
├── requirements.txt
└── .env                          (à créer)
```

---

## Démarrage rapide

### 1. Installation
```bash
pip install -r requirements.txt
```

### 2. Variables d'environnement (.env)
```env
NEWS_API_KEY=ta_cle_newsapi
```
→ Clé gratuite sur https://newsapi.org

### 3. Scraper les données
```bash
# Tout scraper (World Bank + World Happiness + NewsAPI)
python -m src.core.orchestrator

# Ou un seul pipeline
python -m src.core.orchestrator --only wb    # World Bank seulement
python -m src.core.orchestrator --only whr   # World Happiness seulement
python -m src.core.orchestrator --only news  # NewsAPI seulement
```

> ⚠️ Le World Happiness Report nécessite un CSV local.
> Télécharge-le sur https://worldhappiness.report/data/ et configure le chemin dans `config.yaml`.

### 4. Lancer l'API
```bash
uvicorn api.main:app --reload --port 8000
```
→ Docs interactives : http://localhost:8000/docs

### 5. Ouvrir la carte
```bash
# Option simple : ouvrir directement le fichier
open front/index.html

# Option serveur local (recommandée)
python -m http.server 3000 --directory front
# → http://localhost:3000
```

---

## Prompts prédéfinis disponibles

| Icône | Prompt | Source |
|-------|--------|--------|
| 😊 | Pays les plus heureux | World Happiness Report |
| 🕊️ | Pays les plus libres | World Happiness Report |
| 🤝 | Pays les plus généreux | World Happiness Report |
| ⚖️ | Pays les moins corrompus | World Happiness Report |
| 📈 | PIB par habitant le plus élevé | World Bank |
| 👥 | Pays les moins surpeuplés | World Bank |
| ⚡ | Leaders énergie renouvelable | World Bank |
| 🌐 | Pays les plus connectés | World Bank |
| ✈️ | Pays les plus touristiques | World Bank |
| ⚔️ | Pays en conflit (médias) | NewsAPI |
| 📉 | Crises économiques (médias) | NewsAPI |
| 🏆 | Meilleure qualité de vie | Score composite WB+WHR |

---

## Routes API

| Méthode | Route | Description |
|---------|-------|-------------|
| GET | `/prompts` | Liste des prompts |
| GET | `/map-data/{id}` | Données réelles |
| GET | `/mock/{id}` | Données fictives (test) |
| GET | `/status` | État de la BDD |
| POST | `/refresh/{pipeline}` | Relance un scraper |

---

## Mode démo (sans API)
La carte fonctionne en mode démo avec des données fictives si l'API est hors ligne.
Ouvre simplement `front/index.html` dans un navigateur.
