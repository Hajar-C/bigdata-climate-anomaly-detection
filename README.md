# Pipeline Big Data d'Analyse des Anomalies Climatiques

**Une pipeline Big Data complète pour détecter et analyser les anomalies climatiques mondiales, avec restitution Power BI**

[Présentation](#1-présentation-générale-du-projet) •
[Technologies](#3-technologies-utilisées-explications-simples) •
[Architecture](#4-architecture-globale-du-projet) •
[Installation](#8-comment-lancer-le-projet-débutant-friendly) •
[Livrables](#2-contenu-du-dépôt-vue-densemble)

---

## Table des Matières

1. [Présentation Générale du Projet](#1-présentation-générale-du-projet)
2. [Contenu du Dépôt (Vue d'Ensemble)](#2-contenu-du-dépôt-vue-densemble)
3. [Technologies Utilisées](#3-technologies-utilisées-explications-simples)
4. [Architecture Globale](#4-architecture-globale-du-projet)
5. [Explication des Dossiers et Fichiers](#5-explication-détaillée-des-dossiers-et-fichiers)
6. [Fonctionnement Pas à Pas de la Pipeline](#6-fonctionnement-pas-à-pas-de-la-pipeline)
7. [Limite Connue : Nature des Données de la Table de Faits](#7-limite-connue--nature-des-données-de-la-table-de-faits)
8. [Comment Lancer le Projet](#8-comment-lancer-le-projet-débutant-friendly)
9. [Restitution Power BI](#9-restitution-power-bi)
10. [Compétences et Apports du Projet](#10-compétences-et-apports-du-projet)
11. [Améliorations Futures Possibles](#11-améliorations-futures-possibles)
12. [Résumé Final](#12-résumé-final-pour-non-techniciens)

---

## 1. Présentation Générale du Projet

### Quel problème ce projet résout-il ?

Imaginez que vous êtes chargé d'analyser **des millions de relevés de température** provenant de stations météorologiques du monde entier. Comment identifier rapidement les anomalies ? Comment savoir si une température est "anormale" pour une période donnée ?

Ce projet répond à ce défi avec une **pipeline Big Data automatisée**, du téléchargement des données brutes jusqu'au tableau de bord Power BI final :

- **Collecter** des données climatiques massives (températures mondiales, métadonnées de stations)
- **Nettoyer** ces données (suppression des erreurs, valeurs manquantes, formats incohérents)
- **Analyser** statistiquement pour détecter les anomalies (Z-score)
- **Identifier** les événements extrêmes (canicules, vagues de froid)
- **Restituer** les résultats dans un modèle en étoile Excel puis dans un rapport Power BI

### Cas d'utilisation réels

```
Hôpitaux      → Préparation aux pics de consultations lors des canicules
Agriculture   → Prédiction des gelées pour protéger les récoltes
Gouvernement  → Allocation des ressources en cas d'événement extrême
Recherche     → Études sur le réchauffement climatique
Énergie       → Anticipation de la demande énergétique
```

---

## 2. Contenu du Dépôt (Vue d'Ensemble)

Ce dépôt regroupe **le code de la pipeline** et **les livrables académiques** du projet dans un seul endroit :

```
bigdata-climate-anomaly-detection/          (racine du dépôt)
│
├── README.md                    # Ce document
├── LICENSE                      # Licence MIT
├── .gitignore
│
├── Projet BD.pbix                          # Rapport Power BI (dashboards finaux)
├── climate_star_schema_powerbi.xlsx        # Modèle en étoile (dimensions + faits) utilisé par Power BI
├── rapport big data.pdf                    # Rapport écrit complet du projet
├── projet big data ppt.pdf                 # Support de présentation (soutenance)
│
└── bigdata project/              # Code source de la pipeline Big Data
    ├── docker-compose.yml        # Orchestration Hadoop + Spark + Jupyter
    ├── Dockerfile                # Image Airflow + Java (préparée, non branchée par défaut)
    ├── hadoop.env                # Configuration Hadoop (non versionné, voir plus bas)
    ├── requirements.txt          # Dépendances Python
    ├── jobs/                     # Scripts PySpark (Bronze → Silver → Gold)
    ├── notebooks/                # Notebook d'analyse exploratoire
    ├── scripts/                  # Scripts d'automatisation (run_pipeline.sh, reset_env.sh)
    ├── data/                     # Données (non versionné : régénéré par la pipeline)
    ├── powerbi_output/           # Export CSV à plat (non versionné : régénéré)
    ├── config/, plugins/, logs/  # Dossiers réservés, actuellement vides
    └── .gitignore                # Règles d'exclusion propres à la pipeline
```

**Pourquoi cette organisation ?** Le code (`bigdata project/`) reste isolé dans son propre sous-dossier avec son propre `.gitignore`, pendant que les livrables académiques (rapport, présentation, fichiers Power BI) restent visibles et accessibles directement à la racine du dépôt, sans dossier intermédiaire.

> **Fichiers volumineux :** `Projet BD.pbix` (~11 Mo) et `climate_star_schema_powerbi.xlsx` (~30 Mo) sont des formats binaires propriétaires (Power BI / Excel) : Git ne peut pas en afficher le "diff", mais ils sont suivis normalement dans ce dépôt pour rester accessibles avec le reste du projet.

---

## 3. Technologies Utilisées (Explications Simples)

### Big Data : Qu'est-ce que c'est ?

**En langage simple :** Le Big Data, c'est quand vous avez TELLEMENT de données qu'un ordinateur normal ne peut pas les traiter efficacement. Ce projet traite des **millions de relevés de température** sur plusieurs décennies, provenant de milliers de stations météorologiques.

| Caractéristique | Signification | Exemple dans ce projet |
|-----------------|---------------|------------------------|
| **Volume** | Quantité énorme de données | Des décennies de températures mondiales (fichier source de ~2,7 Mo compressé en texte, des dizaines de milliers de lignes) |
| **Vélocité** | Données générées rapidement | Pipeline conçue pour des mises à jour périodiques |
| **Variété** | Différents formats | Fichiers texte à largeur fixe, CSV, Parquet, Excel, Power BI |

### Apache Hadoop / HDFS

**En langage simple :** Hadoop permet de répartir de très gros fichiers sur plusieurs machines tout en sachant où retrouver chaque morceau.

**Rôle dans ce projet :** stocke les données Bronze (brutes), Silver (nettoyées) et Gold (analysées) sur un cluster HDFS local (1 namenode + 1 datanode via Docker).

### Apache Spark

**En langage simple :** Spark lit et transforme les données en les répartissant sur plusieurs cœurs/machines, ce qui le rend bien plus rapide que Pandas ou Excel sur de gros volumes.

**Rôle dans ce projet :** lit les fichiers texte bruts, les nettoie, calcule les statistiques (moyenne, écart-type, Z-score), détecte les anomalies et exporte les résultats en CSV.

### Docker

**En langage simple :** Docker empaquette Hadoop, Spark, Jupyter et toutes leurs dépendances dans des conteneurs prêts à l'emploi, pour que l'environnement soit identique sur n'importe quelle machine.

**Rôle dans ce projet :** `bigdata project/docker-compose.yml` démarre l'ensemble du cluster (namenode, datanode, spark-master, spark-worker, jupyter) en une seule commande.

### Python / PySpark

**Rôle dans ce projet :** tous les scripts de traitement (`bigdata project/jobs/*.py`) sont écrits en Python et pilotent Spark via l'API PySpark.

### Power BI / Excel (restitution)

**Rôle dans ce projet :** `climate_star_schema_powerbi.xlsx` structure les sorties de la pipeline en modèle en étoile (dimensions + faits), consommé ensuite par `Projet BD.pbix` pour construire les tableaux de bord finaux.

### Batch Processing vs Streaming

Ce projet utilise le **traitement par lot (batch)** : les données historiques sont traitées d'un bloc, à la demande (ou périodiquement), et non en flux continu temps réel.

---

## 4. Architecture Globale du Projet

### Vue d'Ensemble

Ce projet utilise l'**Architecture Medallion** (Bronze → Silver → Gold), un standard de l'industrie pour les pipelines de données, suivie d'une restitution Power BI :

```mermaid
flowchart LR
    subgraph Sources["Sources de Données"]
        A1[Berkeley Earth<br/>Températures Mondiales]
        A2[NOAA GHCND<br/>Métadonnées Stations]
    end

    subgraph Download["Téléchargement"]
        B[00_download_data.py]
    end

    subgraph Bronze["Couche Bronze"]
        C[01_ingest_to_bronze.py]
        C1[(HDFS<br/>/climate/bronze)]
    end

    subgraph Silver["Couche Silver"]
        D[02_bronze_to_silver.py]
        D1[(HDFS<br/>/climate/silver)]
    end

    subgraph Gold["Couche Gold"]
        E[03_silver_to_gold.py]
        E1[(HDFS<br/>/climate/gold)]
    end

    subgraph Output["Sorties CSV"]
        F1[climate_kpis.csv]
        F2[stations_dim.csv]
        F3[climate_anomalies_monthly.csv]
        F4[climate_extremes.csv]
    end

    subgraph Restitution["Restitution"]
        G[climate_star_schema_powerbi.xlsx]
        H[Projet BD.pbix]
        I[Jupyter Notebook]
    end

    A1 --> B
    A2 --> B
    B --> C
    C --> C1
    C1 --> D
    D --> D1
    D1 --> E
    E --> E1
    E --> F1
    E --> F2
    E --> F3
    E --> F4
    F1 --> G
    F2 --> G
    F3 --> G
    F4 --> G
    G --> H
    F1 --> I
```

### Explication des Couches

| Couche | Nom | Contenu | Qualité |
|--------|-----|---------|---------|
| 1 | **Bronze** | Données brutes telles qu'elles arrivent (converties en Parquet) | Aucun traitement |
| 2 | **Silver** | Données nettoyées, typées et validées | Qualité vérifiée |
| 3 | **Gold** | Données agrégées, Z-score calculé | Prêtes à consommer |
| 4 | **Restitution** | Modèle en étoile Excel → Power BI | Prête pour l'analyse métier |

### Infrastructure Docker

```
┌────────────────────────────────────────────────────────────────────────┐
│                DOCKER COMPOSE (dossier bigdata project/)                │
├────────────────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐     ┌─────────────────┐                           │
│  │   NAMENODE      │     │   DATANODE      │                           │
│  │   (HDFS Master) │◄───►│   (HDFS Worker) │                           │
│  │   Port: 9870    │     │   Port: 9864    │                           │
│  └─────────────────┘     └─────────────────┘                           │
│           │                                                             │
│           ▼                                                             │
│  ┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐   │
│  │  SPARK MASTER   │◄───►│  SPARK WORKER   │     │  JUPYTER LAB    │   │
│  │   Port: 9090    │     │   (2 cores, 2G) │     │   Port: 8888    │   │
│  │   Port: 7077    │     │                 │     │                 │   │
│  └─────────────────┘     └─────────────────┘     └─────────────────┘   │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 5. Explication Détaillée des Dossiers et Fichiers

### Fichiers Racine (livrables académiques)

| Fichier | Rôle |
|---------|------|
| `rapport big data.pdf` | Rapport écrit complet : contexte, méthodologie, résultats |
| `projet big data ppt.pdf` | Support de présentation utilisé en soutenance |
| `climate_star_schema_powerbi.xlsx` | Modèle en étoile : dimensions (`dim_station`, `dim_date`, `dim_year`) et faits (`fact_climat-kpis`, `fact_climat-extremes`, `fact_global_trend`, `climate_anomalies_monthly`), alimentées à partir des CSV Gold |
| `Projet BD.pbix` | Rapport Power BI final (dashboards) construit sur le modèle en étoile ci-dessus |

### `bigdata project/docker-compose.yml`

Définit et orchestre tous les services Docker (`namenode`, `datanode`, `spark-master`, `spark-worker`, `jupyter`). Sans ce fichier, il faudrait démarrer manuellement chaque service.

### `bigdata project/Dockerfile`

Image Docker basée sur Apache Airflow 2.8.1 (Python 3.10) avec OpenJDK 17 ajouté (requis pour PySpark). **Note :** cette image n'est actuellement pas référencée dans `docker-compose.yml` — elle prépare une orchestration Airflow future (voir [Améliorations Futures](#11-améliorations-futures-possibles)), la pipeline s'exécute aujourd'hui via `spark-submit` direct ou `scripts/run_pipeline.sh`.

### `bigdata project/hadoop.env`

Configure les paramètres Hadoop partagés par les conteneurs (adresse du namenode, permissions désactivées pour simplifier le développement). Non versionné (dépend de l'environnement local), voir `.gitignore`.

### `bigdata project/requirements.txt`

```
apache-airflow-providers-apache-spark==4.7.1
pyspark==3.5.0
pandas==2.1.4
requests==2.31.0
```

### `bigdata project/jobs/` — Le Cœur de la Pipeline

#### `common.py`
Centralise la configuration partagée : adresse du cluster Spark (`spark://spark-master:7077`), chemins HDFS (`/climate/bronze`, `/climate/silver`, `/climate/gold`), chemin d'export local (`Power bi/`), et un logger standard. Importé par tous les autres scripts.

#### `00_download_data.py`
Télécharge les données sources :

| Fichier | Source | Contenu |
|---------|--------|---------|
| `Global_Temperatures.txt` | Berkeley Earth | Anomalies de température mondiales quotidiennes |
| `ghcnd-stations.txt` | NOAA GHCND | **Métadonnées** des stations météo (id, coordonnées, nom) — pas de relevés quotidiens |

Si le téléchargement échoue (pas de connexion, URL indisponible), le script **génère des données synthétiques** (5 ans simulés) pour que la pipeline reste exécutable en local.

#### `01_ingest_to_bronze.py`
Convertit les deux fichiers texte bruts en Parquet sur HDFS, avec ajout de métadonnées (`ingestion_date`, `source`).

#### `02_bronze_to_silver.py`
- **Berkeley Earth :** ignore les lignes de commentaire (`%`), découpe par espaces, cast `year`/`month`/`day`/`anomaly`, supprime les lignes invalides.
- **NOAA Stations :** parsing par positions fixes (`station_id`, `latitude`, `longitude`, `elevation`, `state`, `name`), suppression des lignes sans coordonnées.

#### `03_silver_to_gold.py`
Calcule les agrégats et exporte 4 fichiers CSV (voir [section 7](#7-limite-connue--nature-des-données-de-la-table-de-faits) pour une clarification importante sur deux d'entre eux) :

| Fichier | Contenu réel | Utilisation |
|---------|--------------|-------------|
| `climate_kpis.csv` | Statistiques **réelles** annuelles sur l'anomalie globale Berkeley Earth (moyenne, min, max, écart-type, nombre de stations) | Dashboard exécutif |
| `stations_dim.csv` | Référentiel des stations NOAA (id, nom, pays/état, coordonnées, altitude) | Dimension géographique |
| `climate_anomalies_monthly.csv` | Table de faits **simulée** Station × Mois avec Z-score | Analyse détaillée (démonstration) |
| `climate_extremes.csv` | Sous-ensemble de la table ci-dessus où `\|z_score\| >= 2.5` | Alertes (démonstration) |

### `bigdata project/notebooks/climate_analysis.ipynb`
Notebook d'analyse exploratoire et de visualisation des sorties Gold (distribution des anomalies, tendances temporelles, cartes de stations, Z-score).

### `bigdata project/scripts/`
- `run_pipeline.sh` : exécute séquentiellement les 3 jobs Spark (Bronze → Silver → Gold).
- `reset_env.sh` : `docker compose down -v` puis `docker compose up -d --build` pour repartir de zéro.

### Dossiers non versionnés (dans `bigdata project/`)

`data/`, `powerbi_output/`, `logs/`, `.env` et `hadoop.env` sont exclus du dépôt Git (voir `bigdata project/.gitignore`) : ce sont soit des sorties régénérées automatiquement par la pipeline, soit des fichiers d'environnement locaux. `config/` et `plugins/` sont des dossiers réservés, actuellement vides.

---

## 6. Fonctionnement Pas à Pas de la Pipeline

```
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│  START   │───►│ DOWNLOAD │───►│  BRONZE  │───►│  SILVER  │───►│   GOLD   │
│          │    │   Data   │    │  Ingest  │    │  Clean   │    │ Analyze  │
└──────────┘    └──────────┘    └──────────┘    └──────────┘    └──────────┘
                     │               │               │               │
                     ▼               ▼               ▼               ▼
               data/raw/      hdfs://bronze    hdfs://silver    CSV + HDFS
```

### Étape 0 : Téléchargement des Données
```powershell
docker exec spark-master python /opt/spark/jobs/00_download_data.py
```

### Étape 1 : Ingestion Bronze
```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/01_ingest_to_bronze.py
```
Convertit le texte brut en Parquet, ajoute la traçabilité (date d'ingestion, source).

### Étape 2 : Nettoyage Silver
```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/02_bronze_to_silver.py
```
Filtre les commentaires, parse les champs, type les colonnes, supprime les lignes invalides.

### Étape 3 : Analyse Gold
```powershell
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/03_silver_to_gold.py
```
Calcule les agrégats annuels, construit la table de faits, calcule le Z-score, exporte les 4 CSV.

**Calcul du Z-Score :**
```
Z-Score = (Valeur - Moyenne) / Écart-type
Si |Z-Score| >= 2.5 → Événement extrême
   Z > 0  → EXTREME_HEAT (canicule)
   Z < 0  → EXTREME_COLD (vague de froid)
```

---

## 7. Limite Connue : Nature des Données de la Table de Faits

En lisant le code de `03_silver_to_gold.py`, un point important est à connaître avant toute interprétation des résultats ou toute soutenance :

`ghcnd-stations.txt` (NOAA) ne contient que des **métadonnées de stations** (id, coordonnées, nom) — **pas de relevés de température quotidiens par station**. Il n'existe donc pas de clé de jointure réelle entre les stations et les séries temporelles de Berkeley Earth, qui sont elles des anomalies **globales** (pas par station).

Pour produire malgré tout une table de faits "Station × Mois" exploitable dans Power BI, le script effectue :
1. Un **cross join** entre un échantillon de 50 stations et les anomalies mensuelles globales.
2. Un **bruit local déterministe** injecté autour de cette anomalie globale (basé sur un hash de `station_id`/année/mois).
3. Des **pics forcés périodiquement** pour garantir la présence d'événements extrêmes (`|z_score| >= 2.5`) à des fins de démonstration.

**Conséquence concrète :**
- `climate_kpis.csv` reflète des **données réelles** (agrégats sur l'anomalie globale Berkeley Earth).
- `climate_anomalies_monthly.csv` et `climate_extremes.csv` — et donc les onglets Power BI qui en dépendent (`climate_anomalies_monthly`, `fact_climat-extremes`) — sont des **données simulées à but pédagogique** et ne doivent pas être présentées comme des mesures réelles par station.

C'est un point à mentionner explicitement en cas de soutenance ou de réutilisation du jeu de données.

---

## 8. Comment Lancer le Projet (Débutant-Friendly)

### Prérequis

| Outil | Version minimale | Vérification |
|-------|------------------|--------------|
| **Docker Desktop** | 24.0+ | `docker --version` |
| **Docker Compose** | 2.20+ | `docker compose version` |
| **RAM disponible** | 4 Go minimum | Gestionnaire des tâches |
| **Espace disque** | 10 Go | - |

### Installation Pas à Pas

```powershell
# 1. Cloner le projet
git clone https://github.com/Hajar-C/bigdata-climate-anomaly-detection.git
cd bigdata-climate-anomaly-detection

# 2. Se placer dans le dossier de la pipeline (contient docker-compose.yml)
cd "bigdata project"

# 3. Démarrer l'environnement Docker
docker compose up -d

# 4. Vérifier que les 5 conteneurs tournent
docker ps
# namenode, datanode, spark-master, spark-worker, jupyter-lab

# 5. Exécuter la pipeline complète (PowerShell)
docker exec spark-master python /opt/spark/jobs/00_download_data.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/01_ingest_to_bronze.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/02_bronze_to_silver.py
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/03_silver_to_gold.py
```

Ou, depuis Bash/WSL/Linux/Mac (toujours depuis `bigdata project/`) :
```bash
bash scripts/run_pipeline.sh
```

### Accès aux interfaces

| Interface | URL | Identifiants |
|-----------|-----|--------------|
| **Spark Master UI** | http://localhost:9090 | - |
| **HDFS UI** | http://localhost:9870 | - |
| **Jupyter Lab** | http://localhost:8888 | Token: `bigdata` |

Les fichiers CSV finaux sont dans `bigdata project/data/Power bi/` (et une copie à plat dans `bigdata project/powerbi_output/`).

### Réinitialiser l'environnement
```powershell
cd "bigdata project"
docker compose down -v
docker compose up -d
```

### Erreurs Courantes

| Erreur | Cause | Solution |
|--------|-------|----------|
| `Cannot connect to Docker daemon` | Docker n'est pas démarré | Lancer Docker Desktop |
| `Port already in use` | Un autre service utilise le port | `netstat -ano \| findstr :9090` puis libérer le port |
| `Namenode not ready` | Le namenode n'a pas fini d'initialiser | Attendre 30-60 secondes et réessayer |
| `Out of memory` | RAM insuffisante allouée à Docker | Docker Desktop → Settings → Resources → augmenter à 4 Go+ |
| `File not found: Global_Temperatures.txt` | Le téléchargement a échoué | Relancer `00_download_data.py` |

---

## 9. Restitution Power BI

1. **`bigdata project/data/Power bi/*.csv`** (ou `powerbi_output/`) : sorties de la couche Gold.
2. **`climate_star_schema_powerbi.xlsx`** : reprend ces CSV et les organise en modèle en étoile — dimensions (`dim_station`, `dim_date`, `dim_year`) et faits (`fact_climat-kpis`, `fact_climat-extremes`, `fact_global_trend`, `climate_anomalies_monthly`).
3. **`Projet BD.pbix`** : se connecte à ce modèle en étoile pour construire les visualisations finales (KPIs annuels, carte des stations, événements extrêmes, tendances).

> `fact_global_trend` (Excel) correspond à un `global_yearly_trend.csv` que l'on retrouve encore dans `data/Power bi/` et `powerbi_output/`, mais qu'**aucun script actuel de `jobs/` ne génère** — c'est un résidu d'une version antérieure de la pipeline (avant le refactor de nettoyage final). À régénérer manuellement ou à reconstruire dans `03_silver_to_gold.py` si besoin.

Pour ouvrir les livrables : **Power BI Desktop** pour `Projet BD.pbix`, **Excel** (ou LibreOffice Calc) pour `climate_star_schema_powerbi.xlsx`.

---

## 10. Compétences et Apports du Projet

```
┌─────────────────────────────────────────────────────────────────────────┐
│  DATA ENGINEERING                    BIG DATA TECHNOLOGIES              │
│  • Architecture Medallion            • Apache Spark (PySpark)           │
│  • ETL/ELT Pipelines                 • Hadoop HDFS                      │
│  • Data Quality                      • Docker & Orchestration           │
│                                                                          │
│  ANALYSE DE DONNÉES                  RESTITUTION                        │
│  • Statistiques (Z-Score)            • Modélisation en étoile (Excel)   │
│  • Détection d'anomalies             • Power BI                         │
│  • Visualisation (Jupyter)           • Git/GitHub                       │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 11. Améliorations Futures Possibles

- **Orchestration Airflow** : le `Dockerfile` (Airflow + Java) et `hadoop.env`/`.env` sont déjà prêts pour brancher un DAG Airflow qui exécute `00_` → `03_` automatiquement ; il ne reste qu'à ajouter le service Airflow dans `docker-compose.yml` et un DAG.
- **Vraies données par station** : remplacer la table de faits simulée (voir [section 7](#7-limite-connue--nature-des-données-de-la-table-de-faits)) par de vrais relevés quotidiens par station (ex. fichiers `.dly` du réseau NOAA GHCN-Daily) pour une analyse Station × Mois authentique.
- **Régénérer `fact_global_trend`** : soit via un job Spark dédié, soit en le retirant du modèle Excel s'il n'est plus pertinent.
- **Tests et CI/CD** : ajouter des tests unitaires sur les transformations PySpark et une GitHub Action qui build les images Docker.
- **Dashboard temps réel** : Kafka + Spark Streaming pour des alertes en direct.
- **Déploiement Cloud** : Azure Databricks, AWS EMR ou GCP Dataproc pour la scalabilité.

---

## 12. Résumé Final (Pour Non-Techniciens)

> *Ce projet est un système automatique qui collecte et analyse des mesures de température mondiales pour détecter des événements climatiques anormaux (canicules, vagues de froid), et restitue les résultats dans un rapport Power BI.*

```
Usine de Traitement de l'Eau            Ce Projet
─────────────────────────────           ────────────────────
Eau brute (rivière)          →          Données brutes (fichiers texte)
        ↓                                        ↓
Filtration (sable)           →          Nettoyage (suppression erreurs)
        ↓                                        ↓
Traitement (chlore)          →          Analyse (calculs statistiques)
        ↓                                        ↓
Contrôle qualité             →          Détection anomalies (Z-score)
        ↓                                        ↓
Eau potable                  →          Rapport Power BI
```

---

## Ressources Supplémentaires

### Livrables du Projet
- [Rapport écrit complet](rapport%20big%20data.pdf)
- [Support de présentation](projet%20big%20data%20ppt.pdf)
- [Modèle en étoile Power BI (Excel)](climate_star_schema_powerbi.xlsx)
- [Rapport Power BI](Projet%20BD.pbix)

### Documentation Officielle
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Hadoop HDFS Guide](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html)
- [Docker Documentation](https://docs.docker.com/)

### Données Sources
- [Berkeley Earth Temperature Data](http://berkeleyearth.org/data/)
- [NOAA GHCN Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily)

---

## Auteur

**Projet académique Big Data**

Contact : [GitHub Profile](https://github.com/Hajar-C)

---

## Licence

Ce projet est sous licence MIT - voir le fichier [LICENSE](LICENSE) pour plus de détails.
