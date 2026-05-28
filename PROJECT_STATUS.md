# 🗺️ Cartographie de Signaux Faibles — État d'Avancement

**Titre complet :** Cartographie de signaux faibles : pipeline de scraping multi-sources et analyse de corrélations interprétée par LLM open-source

---

## Récapitulatif par Phase

### ✅ **Phase 1 : Cadrage & Pipeline de Scraping (Semaines 1-2)**

**Statut : COMPLÉTÉ**

- [x] **Choix des 3 sources** :
  - World Bank API (indicateurs macroéconomiques)
  - World Happiness Report (bien-être, qualité de vie)
  - NewsAPI (signaux faibles — conflits, crises, tensions)

- [x] **Pipeline modulaire** :
  - `src/scrapers/world_bank.py` — Fetch/transform/save (10 indicateurs)
  - `src/scrapers/world_happiness.py` — Chargement CSV → normalisation
  - `src/scrapers/news_scrapping.py` — 20 queries géopolitiques, cache 24h

- [x] **Gestion du rate-limiting & cache** :
  - Cache local 24h pour World Bank (hash MD5)
  - NewsAPI : pause adaptée (1.2s entre requêtes, pause 5s tous les 10 queries)
  - Retry automatique (3 tentatives) sur timeout réseau

- [x] **Configuration modulaire (YAML)** :
  - `config/config.yaml` — paths, URLs, queries centralisées
  - Facile d'ajouter nouvelles sources

- [x] **Orchestrateur** :
  - `src/core/orchestrator.py` — lance les 3 pipelines avec `--only [wb|whr|news|all]`
  - Logging structuré, status final

**Livrable :** Pipeline réutilisable + config YAML extensible ✅

---

### ✅ **Phase 2 : Nettoyage, Normalisation & Feature Engineering (Semaines 3-4)**

**Statut : PARTIELLEMENT COMPLÉTÉ**

- [x] **Module de nettoyage centralisé** (`src/scrapers/data_cleaning.py`) :
  - Suppression lignes invalides (colonnes requises manquantes)
  - Suppression doublons sur clés métiers
  - Filtre années plausibles (1960-2026)
  - Filtre valeurs numériques aberrantes (bornes par colonne)
  - Rapport de nettoyage console

- [x] **Intégration dans les 3 pipelines** :
  - World Bank : `clean_world_bank_dataset()` → déduplique sur `(country_code, year)`
  - World Happiness : `clean_world_happiness_dataset()` → déduplique sur `(country, year)`
  - NewsAPI : `clean_newsapi_dataset()` → déduplique sur `article_id`

- [x] **Schéma unifié DuckDB** :
  - `world_bank_data` : 17161 lignes (224 pays, 1960-2025)
  - `world_happiness` : 2336 lignes (195 pays, 2005-2024)
  - `newsapi_articles` : 1088 lignes (20 pays, articles 2026)

- [x] **Upsert propre** (MERGE, pas DROP TABLE)

- ❌ **Feature engineering avancé** :
  - ❌ Géocodage (bonus, non lancé)
  - ❌ Enrichissement NER sur articles NewsAPI
  - ⚠️ À faire si temps

- ❌ **Tests unitaires** sur le nettoyage
  - ⚠️ À faire Phase 8 ou bonus

**Livrable :** Données nettoyées, stockées, prêtes pour l'analyse ✅ (sauf FE avancé)

---

### ⏳ **Phase 3 : Détection de Corrélations / "Tangentes" (Semaines 5-6)**

**Statut : À DÉMARRER**

**Ce qui manque :**

- [ ] **Corrélations statistiques classiques** (Pearson, Spearman)
  - Exemple : PIB/habitant ↔ bonheur ? → score de corrélation
  - Implémenter dans `src/analysis/correlation_engine.py`

- [ ] **Analyses temporelles** (cross-correlation, causalité Granger)
  - Exemple : crise économique (NewsAPI) → baisse bonheur 3 mois après ?
  - Library : `scipy.signal.correlate`, `statsmodels.tsa.stattools.grangercausalitytests`

- [ ] **Clustering** (K-means, DBSCAN)
  - Grouper pays par profils similaires
  - Library : `scikit-learn`

- [ ] **Embeddings sémantiques** (Sentence-Transformers)
  - Relier articles NewsAPI → données quantitatives par sémantique
  - Library : `sentence-transformers` + `cosine_similarity`
  - Exemple : article "Ukraine conflict" → embedding → cherche pays en conflit

- [ ] **Scoring & ranking des corrélations**
  - Output : liste `[{source_dataset, target_dataset, correlation_type, score, interpretation_prompt}]`

**Livrable escompté :** Module `src/analysis/correlation_detector.py` + graphe JSON des relations

---

### ⏳ **Phase 4 : Interprétation par LLM + Dashboard (Semaines 7-8)**

**Statut : À DÉMARRER**

- [ ] **Intégration LLM local** (Ollama)
  - Setup Ollama + Mistral 7B / Llama 3.1 8B
  - Client Python via `ollama` package ou REST
  - Prompt engineering : "Étant donné cette corrélation X ↔ Y, qu'est-ce que ça suggère ?"

- [ ] **Architecture RAG simple** (LangChain ou LlamaIndex)
  - Charger données nettoyées comme contexte
  - LLM génère narration + citations sources

- [ ] **Dashboard interactif** (Streamlit ou Gradio)
  - Filtrer par pays, thème, période
  - Afficher corrélations détectées + score
  - Générer narration IA à la demande
  - Exporter rapport en Markdown/PDF

- [ ] **Tests & validation**
  - Vérifier cohérence des interprétations IA
  - Tests unitaires sur les pipelines (pytest)

**Livrable escompté :** Dashboard + rapports narratifs générés IA

---

## État technique détaillé

### Architecture actuelle

```
project/
├── src/
│   ├── scrapers/
│   │   ├── world_bank.py         ✅ (complet + nettoyage)
│   │   ├── world_happiness.py    ✅ (complet + nettoyage)
│   │   ├── news_scrapping.py     ✅ (complet + nettoyage)
│   │   └── data_cleaning.py      ✅ NOUVEAU (Phase 2)
│   ├── core/
│   │   ├── orchestrator.py       ✅ (complet)
│   │   └── prompt_router.py      ✅ (prompts prédéfinis)
│   ├── analysis/
│   │   ├── correlation_engine.py    ⏳ À CRÉER (Phase 3)
│   │   └── llm_interpreter.py       ⏳ À CRÉER (Phase 4)
│   └── utils/
│       └── config_loader.py      ✅ (existant)
├── api/
│   ├── api_main.py               ✅ (FastAPI + routes)
│   └── main.py                   ✅ (wrapper)
├── front/
│   └── index.html                ✅ (D3.js carte)
├── config/
│   └── config.yaml               ✅ (config centralisée)
├── data/
│   ├── database/
│   │   └── geopolitics.duckdb    ✅ (3 tables, ~20k lignes)
│   └── raw/
│       ├── world_bank/           ✅ (cache API)
│       ├── world_happiness/      ✅ (CSV traité)
│       └── newsapi/              ✅ (cache + articles)
├── requirements.txt              ✅ (dépendances)
└── PROJECT_STATUS.md             📄 (ce fichier)
```

### Dépendances actuelles

```
requests, polars, duckdb, fastapi, uvicorn, python-dotenv
```

### Dépendances à ajouter (Phase 3-4)

```
scikit-learn, scipy, sentence-transformers, pandas, statsmodels  # Phase 3
ollama, langchain, llama-index, streamlit or gradio              # Phase 4
pytest, httpx                                                      # tests
```

---

## Points clés réussis ✅

1. **Scraping modulaire** — 3 sources hétérogènes intégrées proprement
2. **Gestion des données sale** — nettoyage automatisé centralisé
3. **Stockage analytique** — DuckDB + upsert MERGE (pas de perte de data)
4. **API REST** — routes `/prompts`, `/map-data`, `/status`, `/refresh`
5. **Dashboard initial** — D3.js interactif (données fictives + vraies)
6. **Orchestration** — lancement pipeline facile, logging clair
7. **Cache & rate-limiting** — respecte quotas API, rejeu rapide

---

## Travail restant par priorité

### **Priorité 1 — Détection de corrélations (Phase 3)**
- Créer `src/analysis/correlation_engine.py`
- Implémenter corrélations statistiques simples (Pearson + Spearman)
- Tester sur World Bank ↔ World Happiness
- Estim. : **4-5 jours**

### **Priorité 2 — LLM + Narration (Phase 4)**
- Setup Ollama local + Mistral 7B
- Wrapper Python pour inférence
- Prompt engineering pour narrations
- Estim. : **3-4 jours**

### **Priorité 3 — Dashboard final (Phase 4)**
- Streamlit app pour explorer corrélations
- Intégration LLM → générer récits
- Export rapports
- Estim. : **3-4 jours**

### **Priorité 4 — Tests & Documentation (Phase 8)**
- Pytest sur pipelines
- Docstrings complètes
- README d'installation
- Estim. : **2-3 jours**

### **Bonus — Feature engineering avancé (Phase 2-3)**
- NER sur articles NewsAPI
- Géocodage
- Embeddings sémantiques avancés
- Estim. : **3-5 jours (optionnel)**

---

## Recommandations pour la suite

1. **Week 5-6 (Correlation)** : Commencer par corrélations statistiques simples (Pearson).
   - Input : 2 colonnes quantitatives du même dataset ou jointurées
   - Output : score + p-value
   - Valider sur cas d'usage réels (ex. PIB ↔ internet_users)

2. **Week 7-8 (LLM)** : Ne pas surcharger en embeddings/RAG le premier sprint.
   - Ollama local + Mistral 7B suffit
   - Prompt simple : "Voici X et Y corrélés à 0.85. Pourquoi ?"
   - Accumuler expérience avant Llama-Index/LangChain complexe

3. **Tests** : Ajouter dès maintenant des tests sur les nettoyeurs de data.
   - Évite bugs silencieux upstream

4. **Documentation** : Mettre à jour README au fur et à mesure (1h/week).

---

## Commits clés effectués

- ✅ Intégration 3 sources scraping
- ✅ Orchestrateur + config YAML
- ✅ Module data_cleaning centralisé
- ✅ API FastAPI + routes
- ⏳ Correlation engine (à venir)
- ⏳ LLM interpreter (à venir)
- ⏳ Streamlit dashboard (à venir)

---

**Temps total investi :** ~6 jours (Phases 1-2)  
**Temps estimé restant :** ~10-14 jours (Phases 3-4 + tests)  
**Timeline : OK pour 8 semaines ✅**

---

## Contact / Questions

Pour lancer la Phase 3 (détection de corrélations), il faut décider :
1. Commencer par Pearson/Spearman simples ou attaquer Granger + embeddings ?
2. Quel LLM open-source : Mistral 7B, Llama 3.1 8B, ou Qwen 2.5 ?
3. Dashboard : Streamlit ou Gradio ?

