"""
Chiffre d'affaires total par pays, avec PySpark sur Amazon EMR.

Usage :
    spark-submit spark.py <chemin_entree_csv> <chemin_sortie_parquet>
"""
import sys

from pyspark.sql import SparkSession, functions as F

# Noms des colonnes dans le CSV. A modifier ici si le fichier change.
COUNTRY_COL = "country"
QUANTITY_COL = "quantity"
PRICE_COL = "unit_price"


def main(input_path, output_path):
    # SparkSession : point d'entree de toute application Spark.
    spark = SparkSession.builder.appName("RevenueByCountry").getOrCreate()
    try:
        # 1. Lecture : la 1re ligne contient les noms de colonnes,
        #    et Spark devine le type de chaque colonne.
        df = (spark.read
              .option("header", "true")
              .option("inferSchema", "true")
              .csv(input_path))
        df.printSchema()

        # 2. Controle : on s'arrete tout de suite si une colonne manque.
        required = {COUNTRY_COL, QUANTITY_COL, PRICE_COL}
        missing = required - set(df.columns)
        if missing:
            raise ValueError(
                f"Colonnes absentes : {missing} ; disponibles : {df.columns}")

        # 3. Nettoyage : types numeriques, puis lignes invalides retirees.
        clean = (df.select(
                    F.trim(F.col(COUNTRY_COL)).alias("Country"),
                    F.col(QUANTITY_COL).cast("double").alias("Quantity"),
                    F.col(PRICE_COL).cast("double").alias("UnitPrice"))
                 .dropna(subset=["Country", "Quantity", "UnitPrice"])
                 .filter(F.col("Country") != "")
                 .filter(F.col("Quantity") > 0)
                 .filter(F.col("UnitPrice") >= 0))

        # Combien de lignes le nettoyage a-t-il ecartees ?
        total, valid = df.count(), clean.count()
        print(f"Lignes lues : {total} | valides : {valid} | ecartees : {total - valid}")

        # 4. Calcul : revenu par ligne, somme par pays, tri decroissant.
        result = (clean
                  .withColumn("Revenue", F.col("Quantity") * F.col("UnitPrice"))
                  .groupBy("Country")
                  .agg(F.round(F.sum("Revenue"), 2).alias("TotalRevenue"))
                  .orderBy(F.desc("TotalRevenue"), F.asc("Country")))
        result.show(100, truncate=False)

        # 5. Ecriture en Parquet. coalesce(1) produit un seul fichier :
        #    pratique ici, a eviter sur de gros volumes.
        result.coalesce(1).write.mode("overwrite").parquet(output_path)
        print("Sortie Parquet :", output_path)
    finally:
        # Libere les ressources, meme en cas d'erreur.
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("Usage: spark-submit spark.py <input> <output>")
    main(sys.argv[1], sys.argv[2])
