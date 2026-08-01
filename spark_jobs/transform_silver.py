# =============================================================================
# Pipeline Medallion - Couche SILVER (Nettoyage, Dédoublonnage & Validation)
# =============================================================================

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, trim, lower, when

def build_spark_session() -> SparkSession:
    """Initialise la session Spark configurée pour MinIO (S3A) et Delta Lake 3.1.0."""
    return SparkSession.builder \
        .appName("Medallion-Silver-Transformation") \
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

def process_users_silver(spark: SparkSession) -> None:
    print("\n[SILVER] Nettoyage de la table 'users'...")
    df_bronze = spark.read.format("delta").load("s3a://bronze/raw_users")
    
    # 1. Dédoublonnage sur la clé primaire user_id
    df_dedup = df_bronze.dropDuplicates(["user_id"])
    
    # 2. Nettoyage des formats et traitement des valeurs NULL
    df_silver = df_dedup \
        .withColumn("full_name", trim(col("full_name"))) \
        .withColumn("email", lower(trim(col("email")))) \
        .withColumn("email", when(col("email").isNull(), "unspecified@domain.com").otherwise(col("email"))) \
        .withColumn("city", trim(col("city"))) \
        .withColumn("_processed_at", current_timestamp())
    
    target_path = "s3a://silver/users"
    df_silver.write.format("delta").mode("overwrite").save(target_path)
    print(f"✔ [SILVER] Table 'users' sauvegardée -> '{target_path}'")
    df_silver.show(5, truncate=False)

def process_products_silver(spark: SparkSession) -> None:
    print("\n[SILVER] Nettoyage et validation de la table 'products'...")
    df_bronze = spark.read.format("delta").load("s3a://bronze/raw_products")
    
    # 1. Dédoublonnage
    df_dedup = df_bronze.dropDuplicates(["product_id"])
    
    # 2. Règle Métier : Elimination des prix négatifs ou nuls (price > 0)
    df_silver = df_dedup \
        .filter(col("price") > 0) \
        .withColumn("product_name", trim(col("product_name"))) \
        .withColumn("category", trim(col("category"))) \
        .withColumn("_processed_at", current_timestamp())
    
    target_path = "s3a://silver/products"
    df_silver.write.format("delta").mode("overwrite").save(target_path)
    print(f"✔ [SILVER] Table 'products' sauvegardée -> '{target_path}'")
    df_silver.show(5, truncate=False)

def process_orders_silver(spark: SparkSession) -> None:
    print("\n[SILVER] Nettoyage et validation de la table 'orders'...")
    df_bronze = spark.read.format("delta").load("s3a://bronze/raw_orders")
    
    # 1. Dédoublonnage sur order_id
    df_dedup = df_bronze.dropDuplicates(["order_id"])
    
    # 2. Validation Métier : Quantité et Montant Total strictement positifs
    df_silver = df_dedup \
        .filter((col("quantity") > 0) & (col("total_amount") > 0)) \
        .withColumn("order_status", trim(col("order_status"))) \
        .withColumn("_processed_at", current_timestamp())
    
    target_path = "s3a://silver/orders"
    df_silver.write.format("delta").mode("overwrite").save(target_path)
    print(f"✔ [SILVER] Table 'orders' sauvegardée -> '{target_path}'")
    df_silver.show(5, truncate=False)

def main():
    spark = build_spark_session()
    try:
        process_users_silver(spark)
        process_products_silver(spark)
        process_orders_silver(spark)
        print("\n🎉 [SILVER] Transformation de la couche Silver terminée avec succès !")
    except Exception as e:
        print(f"❌ [SILVER] ERREUR CRITIQUE lors de la transformation : {str(e)}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()