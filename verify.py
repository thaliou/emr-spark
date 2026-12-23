"""
Relit le resultat Parquet et controle qu'il est correct.

Usage :
    spark-submit verify.py <chemin_parquet>
"""
import sys

from pyspark.sql import SparkSession, functions as F


def main(path):
    spark = SparkSession.builder.appName("VerifyRevenueResults").getOrCreate()
    try:
        df = spark.read.parquet(path)
        df.printSchema()

        # L'ordre n'est pas garanti a la relecture : on trie de nouveau.
        df.orderBy(F.desc("TotalRevenue"), F.asc("Country")).show(100, truncate=False)

        rows = df.count()
        countries = df.select("Country").distinct().count()
        print("Nombre de pays :", rows)
        print("Chaque pays apparait une seule fois :", rows == countries)
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: spark-submit verify.py <parquet>")
    main(sys.argv[1])
