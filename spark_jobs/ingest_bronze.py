# =============================================================================
# Pipeline Medallion - Couche BRONZE (Ingestion Brut JDBC -> Delta Lake)
# =============================================================================

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

def build_spark_session() -> SparkSession:
    """Initialise la session Spark configurée pour MinIO (S3A) et Delta Lake 3.1.0."""
    return SparkSession.builder \
        .appName("Medallion-Bronze-Ingestion") \
        .config("spark.jars.packages", 
                "org.postgresql:postgresql:42.6.0,"
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

def ingest_table_to_bronze(spark: SparkSession, table_name: str) -> None:
    """
    Extrait une table PostgreSQL via JDBC, ajoute les métadonnées d'ingestion 
    et enregistre le résultat au format Delta Lake dans le bucket Bronze.
    """
    print(f"\n[BRONZE] Ingestion de la table source PostgreSQL '{table_name}'...")
    
    jdbc_url = "jdbc:postgresql://postgres-source:5432/source_db"
    connection_properties = {
        "user": "postgres",
        "password": "postgres",
        "driver": "org.postgresql.Driver"
    }
    
    # 1. Lecture JDBC depuis PostgreSQL Source
    df_raw = spark.read.jdbc(url=jdbc_url, table=table_name, properties=connection_properties)
    
    # 2. Enrichissement avec métadonnées d'ingestion Bronze
    df_bronze = df_raw.withColumn("_ingested_at", current_timestamp()) \
                      .withColumn("_source_system", lit("postgres_oltp"))
    
    # 3. Écriture au format Delta Lake dans MinIO S3A
    target_path = f"s3a://bronze/raw_{table_name}"
    df_bronze.write \
        .format("delta") \
        .mode("overwrite") \
        .save(target_path)
    
    print(f"✔ [BRONZE] Table '{table_name}' ingérée avec succès -> '{target_path}'")
    df_bronze.show(5, truncate=False)

def main():
    spark = build_spark_session()
    tables = ["users", "products", "orders"]
    
    try:
        for table in tables:
            ingest_table_to_bronze(spark, table)
        print("\n🎉 [BRONZE] Pipeline d'ingestion terminé avec succès !")
    except Exception as e:
        print(f"❌ [BRONZE] ERREUR CRITIQUE lors de l'ingestion : {str(e)}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()