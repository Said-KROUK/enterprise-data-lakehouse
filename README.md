# 🏗️ Enterprise Data Lakehouse & Automated ETL Pipeline

Bienvenue dans la documentation officielle du projet **Enterprise Data Lakehouse** ! Ce projet met en œuvre une architecture **Data Lakehouse** complète, moderne et conteneurisée, basée sur le design pattern **Medallion Architecture (Bronze ➔ Silver ➔ Gold)**.

---

## 💡 1. Objectif du Projet et Contexte Métier

Dans une entreprise e-commerce, les données transactionnelles (`users`, `products`, `orders`) sont continuellement générées dans une base de données de production (**PostgreSQL**).

Pour éviter de surcharger et ralentir le site web lors d'analyses complexes, ce projet construit un pipeline ETL automatisé et indépendant :
1. **Extraction** des données transactionnelles depuis PostgreSQL.
2. **Stockage sécurisé** dans un Data Lake local basé sur **MinIO (S3)**.
3. **Nettoyage et Calculs distribués** ultra-rapides avec **Apache Spark (PySpark)** et le format ACID **Delta Lake**.
4. **Orchestration quotidienne** sans intervention humaine via **Apache Airflow**.

---

## 🏛️ 2. L'Architecture Medallion (Bronze ➔ Silver ➔ Gold)

```mermaid
flowchart LR
    subgraph OLTP ["1. Source OLTP"]
        PG[(PostgreSQL\nsource_db)]
    end

    subgraph Bronze ["2. Couche BRONZE"]
        B_raw[raw_users / raw_products / raw_orders\nFormat Delta - MinIO]
    end

    subgraph Silver ["3. Couche SILVER"]
        S_clean[users / products / orders\nDonnées dédoublonnées & filtrées]
    end

    subgraph Gold ["4. Couche GOLD"]
        G_mart[revenue_by_category_and_city\nDatamart CA & Volume]
    end

    PG -->|Ingestion JDBC| Bronze
    Bronze -->|Nettoyage & Règles Métiers| Silver
    Silver -->|Jointures & Agrégations| Gold

    style Bronze fill:#cd7f32,color:#fff
    style Silver fill:#c0c0c0,color:#000
    style Gold fill:#ffd700,color:#000
```

### 🥉 Couche BRONZE (Raw Data)
- **Rôle** : Conservation exacte des données brutes en provenance de la base OLTP source.
- **Ajout** : Horodatage d'ingestion `_ingested_at` et système source `_source_system`.
- **Format** : Delta Lake (`s3a://bronze/raw_*`).

### 🥈 Couche SILVER (Cleansed & Formatted Data)
- **Rôle** : Nettoyage, dédoublonnage et validation qualité.
- **Traitements** : Suppression des lignes en double (`dropDuplicates`), filtrage des anomalies métier (ex: prix et montants invalides `price > 0`), normalisation des textes (`trim`, `lower`).
- **Format** : Delta Lake (`s3a://silver/*`).

### 🥇 Couche GOLD (Business Datamarts)
- **Rôle** : Agrégations décisionnelles pour la direction et les outils d'Analytics (PowerBI, Tableau).
- **Traitements** : Jointure des 3 tables Silver et calcul du **Chiffre d'Affaires** et du **Volume de Ventes** par **Catégorie de Produit** et par **Ville**.
- **Format** : Delta Lake (`s3a://gold/revenue_by_category_and_city`).

---

## 🛠️ 3. Technologies Utilisées

| Composant | Technologie | Rôle |
| :--- | :--- | :--- |
| **Conteneurisation** | Docker & Docker Compose | Gestion et isolation des 9 conteneurs de l'infrastructure. |
| **Source OLTP** | PostgreSQL 15 | Base transactionnelle simulant le site e-commerce. |
| **Stockage Objet** | MinIO (S3 compatible) | Data Lake local stockant les fichiers Delta Lake (Buckets `bronze`, `silver`, `gold`). |
| **Calcul Distribué** | Apache Spark 3.5 (PySpark) | Traitement de données volumineuses en mémoire. |
| **Format ACID** | Delta Lake 3.1.0 | Garantit les transactions ACID, le versioning et le time travel sur S3. |
| **Orchestration** | Apache Airflow 2.8+ | Planificateur automatisant l'ordre des tâches (`Bronze >> Silver >> Gold`). |

---

## 📁 4. Structure du Projet

```text
data-lakehouse/
├── docker-compose.yml             # Orchestration des 9 services
├── requirements.txt               # Dépendances Python
├── postgres_init/
│   └── init.sql                   # Script DDL/DML d'initialisation PostgreSQL
├── spark_jobs/
│   ├── ingest_bronze.py           # Job PySpark : Ingestion PostgreSQL -> Bronze Delta
│   ├── transform_silver.py        # Job PySpark : Nettoyage Bronze Delta -> Silver Delta
│   └── transform_gold.py          # Job PySpark : Agrégation Silver Delta -> Gold Delta
└── dags/
    └── medallion_pipeline_dag.py  # DAG Airflow d'orchestration
```

---

## 🚀 5. Guide de Démarrage et d'Exécution

### 1. Démarrer l'infrastructure
```bash
docker-compose up -d
```

### 2. Interfaces Web disponibles
- **Airflow Webserver** : [http://localhost:8082](http://localhost:8082) (`admin` / `admin`)
- **MinIO Console (S3)** : [http://localhost:9001](http://localhost:9001) (`minioadmin` / `minioadmin`)
- **Spark Master UI** : [http://localhost:8080](http://localhost:8080)

### 3. Exécution manuelle des scripts PySpark
```bash
# Ingestion Bronze
docker exec spark-master spark-submit --packages org.postgresql:postgresql:42.6.0,io.delta:delta-spark_2.12:3.1.0 /opt/spark_jobs/ingest_bronze.py

# Nettoyage Silver
docker exec spark-master spark-submit --packages io.delta:delta-spark_2.12:3.1.0 /opt/spark_jobs/transform_silver.py

# Agrégation Gold
docker exec spark-master spark-submit --packages io.delta:delta-spark_2.12:3.1.0 /opt/spark_jobs/transform_gold.py
```
