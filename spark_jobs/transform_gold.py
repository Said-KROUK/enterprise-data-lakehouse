# =============================================================================
# Pipeline Medallion - Couche GOLD (Agrégations Métiers & Data Marts)
# =============================================================================

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as _sum, round as _round, current_timestamp

def build_spark_session() -> SparkSession:
    """Initialise la session Spark configurée pour MinIO (S3A) et Delta Lake 3.1.0."""
    return SparkSession.builder \
        .appName("Medallion-Gold-Transformation") \
        .config("spark.jars.packages", 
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

def build_revenue_by_category_and_city(spark: SparkSession) -> None:
    """
    Jointure entre orders, users et products pour calculer le Chiffre d'Affaires (CA)
    et le nombre de commandes par catégorie de produit et par ville.
    """
    print("\n[GOLD] Génération du Data Mart 'revenue_by_category_and_city'...")
    
    # 1. Lecture des tables nettoyées depuis la couche Silver
    df_users = spark.read.format("delta").load("s3a://silver/users")
    df_products = spark.read.format("delta").load("s3a://silver/products")
    df_orders = spark.read.format("delta").load("s3a://silver/orders")
    
    # 2. Jointures et filtrage des commandes valide/delivree
    df_joined = df_orders \
        .join(df_users, "user_id", "inner") \
        .join(df_products, "product_id", "inner")
    
    # 3. Agrégation par Catégorie et par Ville
    df_gold = df_joined \
        .groupBy("category", "city") \
        .agg(
            count("order_id").alias("total_orders"),
            _sum("quantity").alias("total_units_sold"),
            _round(_sum("total_amount"), 2).alias("total_revenue")
        ) \
        .withColumn("_calculated_at", current_timestamp())
    
    # 4. Sauvegarde au format Delta dans le bucket Gold
    target_path = "s3a://gold/revenue_by_category_and_city"
    df_gold.write.format("delta").mode("overwrite").save(target_path)
    
    print(f"✔ [GOLD] Data Mart 'revenue_by_category_and_city' écrit avec succès -> '{target_path}'")
    df_gold.show(10, truncate=False)

def main():
    spark = build_spark_session()
    try:
        build_revenue_by_category_and_city(spark)
        print("\n🏆 [GOLD] Architecture Medallion complétée : Couche GOLD générée avec succès !")
    except Exception as e:
        print(f"❌ [GOLD] ERREUR CRITIQUE lors du traitement Gold : {str(e)}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()