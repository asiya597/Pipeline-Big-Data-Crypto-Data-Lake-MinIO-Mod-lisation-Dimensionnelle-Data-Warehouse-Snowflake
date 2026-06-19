# 🚀 Crypto Market Big Data Pipeline

## 📌 Description du projet

Ce projet consiste à concevoir et implémenter un **pipeline Big Data complet pour l’analyse du marché des cryptomonnaies**.

L’objectif est de construire une architecture Data Engineer / Data Analyst permettant de :

* Collecter quotidiennement les données depuis l’API **CoinGecko**
* Stocker les données dans un Data Lake avec une architecture **Medallion (Bronze / Silver / Gold)**
* Nettoyer et transformer les données avec **Pandas**
* Construire un modèle dimensionnel analytique
* Charger les données dans un **Data Warehouse Snowflake**
* Automatiser le pipeline avec **Apache Airflow**
* Exploiter les données via un dashboard interactif réalisé avec **Tableau**

Flux global du projet :

```
CoinGecko API
      |
      v
Bronze Layer (Raw JSON)
      |
      v
Silver Layer (Clean Parquet)
      |
      v
Gold Layer (Dimensional Model)
      |
      v
Snowflake Data Warehouse
      |
      v
Tableau Dashboard
```

---

# 🎯 Objectifs

Les objectifs principaux sont :

* Mettre en place une architecture Big Data complète
* Appliquer une architecture Data Lake Medallion
* Concevoir un modèle dimensionnel adapté à l’analyse financière
* Automatiser les traitements ETL
* Fournir des indicateurs analytiques sur le marché crypto

Questions métier analysées :

* Quelle est l’évolution du prix des cryptomonnaies ?
* Quelles cryptos ont le plus grand volume d’échange ?
* Quelle crypto possède la meilleure performance ?
* Existe-t-il une corrélation entre volume et variation du prix ?

---

# 🏗️ Architecture du projet

## Architecture End-to-End

```
                    +----------------+
                    | CoinGecko API  |
                    +----------------+
                            |
                            |
                            v
                    +---------------+
                    | Bronze Layer  |
                    | MinIO         |
                    | Raw JSON      |
                    +---------------+
                            |
                            |
                            v
                    +---------------+
                    | Silver Layer  |
                    | Pandas        |
                    | Parquet       |
                    +---------------+
                            |
                            |
                            v
                    +---------------+
                    | Gold Layer    |
                    | Dimensionnel  |
                    | Parquet       |
                    +---------------+
                            |
                            |
                            v
                    +---------------+
                    | Snowflake     |
                    | DataWarehouse |
                    +---------------+
                            |
                            |
                            v
                    +---------------+
                    | Tableau BI    |
                    | Dashboard     |
                    +---------------+
```

---

# 🧱 Architecture Medallion

## 🥉 Bronze Layer

Objectif :
Conserver les données originales sans modification.

Technologie :

* MinIO
* JSON

Structure :

```
crypto-bronze/
    YYYY/
       MM/
          DD/
             raw.json
```

Contenu :

* réponse brute CoinGecko
* timestamp de collecte
* données originales

---

## 🥈 Silver Layer

Objectif :
Nettoyer et standardiser les données.

Technologies :

* Python
* Pandas
* Parquet

Transformations :

* nettoyage des valeurs nulles
* conversion des types
* normalisation snake_case
* suppression des doublons

Structure :

```
crypto-silver/

crypto_clean.parquet
```

---

## 🥇 Gold Layer

Objectif :

Créer le modèle analytique final.

Contient :

* tables dimensions
* tables de faits

Format :

Parquet

Structure :

```
crypto-gold/

dim_crypto.parquet

dim_date.parquet

fact_market.parquet
```

---

# ⭐ Modèle Dimensionnel

## Choix du modèle

Le projet utilise un :

## ⭐ Star Schema

Justification :

* Simple à comprendre
* Optimisé pour l’analyse BI
* Compatible Snowflake et Tableau
* Facile à maintenir

---

# 📊 Modèle de données

## Dimension Crypto

Table :

```
DIM_CRYPTO
```

Description :

Informations descriptives des cryptomonnaies.

Colonnes :

| Colonne     | Type   | Description     |
| ----------- | ------ | --------------- |
| crypto_key  | INT    | Primary Key     |
| crypto_id   | STRING | ID CoinGecko    |
| name        | STRING | Nom             |
| symbol      | STRING | Symbole         |
| market_rank | INT    | Rang market cap |

---

## Dimension Date

Table :

```
DIM_DATE
```

Colonnes :

| Colonne   | Type   |
| --------- | ------ |
| date_key  | INT PK |
| full_date | DATE   |
| year      | INT    |
| month     | INT    |
| week      | INT    |
| day       | INT    |

---

## Table de faits Market

Table :

```
FACT_MARKET
```

Granularité :

> Une ligne représente la mesure du marché d'une crypto à une date et heure donnée.

Colonnes :

| Colonne                     | Type      |
| --------------------------- | --------- |
| market_key                  | INT PK    |
| crypto_key                  | INT FK    |
| date_key                    | INT FK    |
| current_price               | FLOAT     |
| high_24h                    | FLOAT     |
| low_24h                     | FLOAT     |
| volume_24h                  | FLOAT     |
| market_cap                  | FLOAT     |
| price_change_24h            | FLOAT     |
| price_change_percentage_24h | FLOAT     |
| collected_at                | TIMESTAMP |

---

# 🛠️ Technologies utilisées

## Data Collection

* Python
* CoinGecko API

## Data Lake

* MinIO
* S3 compatible storage

## Data Processing

* Pandas
* PyArrow

## Data Warehouse

* Snowflake

## Orchestration

* Apache Airflow

## BI

* Tableau Desktop
* Tableau Public

---

# 📂 Structure du projet

```
crypto-market-pipeline/

│
├── airflow/
│   └── dags/
│       └── crypto_pipeline_dag.py
│
├── src/
│
│── ingestion/
│     └── extract_crypto.py
│
│── transformation/
│     ├── clean_silver.py
│     └── build_gold.py
│
│── snowflake/
│     └── load_tables.py
│
├── data/

│── docker-compose.yml

├── requirements.txt

├── README.md

└── .gitignore
```

---

# ⚙️ Installation

## 1. Cloner le projet

```bash
git clone <repository-url>

cd crypto-market-pipeline
```

---

## 2. Installer les dépendances

```bash
pip install -r requirements.txt
```

---

# 🐳 Services Docker

Le projet utilise :

* MinIO
* Airflow

Lancer les services :

```bash
docker-compose up -d
```

---

# 🔄 Pipeline Airflow

DAG :

```
crypto_pipeline_dag
```

Workflow :

```
ingest_bronze

        >>

transform_silver

        >>

build_gold_model

        >>

load_snowflake
```

Fonctionnalités :

* scheduling quotidien
* retries automatiques
* logs
* gestion erreurs

---

# ❄️ Chargement Snowflake

Création des tables :

```
DIM_CRYPTO

DIM_DATE

FACT_MARKET
```

Chargement :

```
Gold Parquet

        ↓

Snowflake Tables
```

Validation :

```sql
SELECT *
FROM FACT_MARKET;
```

---

# 📈 Dashboard Tableau

Connexion :

```
Tableau

      ↓

Snowflake

      ↓

Dimension Model
```

## Visualisations réalisées

### 📉 Evolution du prix

Graphique ligne :

* prix dans le temps
* comparaison multi cryptos

---

### 📊 Top cryptos volume

Bar chart :

* top 10 cryptos
* volume moyen

---

### 🔥 Heatmap

Analyse :

* variation journalière
* performance par semaine

---

### KPI Cards

Indicateurs :

* prix actuel
* variation 24h
* volume
* market cap

---

### Scatter Plot

Analyse :

Volume vs variation du prix

---

# 🧮 Champs calculés Tableau

## Variation 7 jours

```
(Current Price - Price 7 Days Ago)
/ Price 7 Days Ago
```

## Ratio Volume / Market Cap

```
Volume 24h / Market Cap
```

## Performance relative

Comparaison :

Crypto sélectionnée vs marché

---

# 🧪 Tests et validation

Validation pipeline :

✔ API fonctionne

✔ fichiers Bronze générés

✔ Silver nettoyé

✔ Gold conforme au modèle

✔ clés étrangères valides

✔ tables Snowflake chargées

✔ Dashboard connecté

---

# 📌 Conclusion

Ce projet met en œuvre une architecture Big Data complète allant de la collecte des données jusqu'à l'analyse décisionnelle.

Il démontre la mise en pratique des compétences :

* Data Engineering
* ETL
* Data Modeling
* Cloud Data Warehouse
* Orchestration
* Business Intelligence

---

# 👤 Auteur

Projet réalisé dans le cadre de la formation :

**Data Analyst / Data Engineer**

Technologies :
Python - MinIO - Snowflake - Airflow - Tableau
