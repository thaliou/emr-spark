# Spark sur Amazon EMR : chiffre d'affaires par pays

Un cluster Amazon EMR éphémère (1 nœud primaire, 2 nœuds Core) lit 100 000 transactions dans S3, calcule le chiffre d'affaires par pays avec PySpark, écrit le résultat en Parquet, puis est supprimé.

**Le projet étape par étape, avec les captures : https://emr.aliou-thiam.info**

## Contenu

| Fichier | Rôle |
|---|---|
| `spark.py` | contrôle les colonnes, nettoie, calcule et écrit le résultat |
| `verify.py` | relit le Parquet et vérifie que chaque pays est unique |
| `iam/` | relations de confiance et politiques des deux rôles |
| `docs/emr-schemas.drawio` | les trois schémas du site, modifiables avec draw.io |

Le fichier CSV n'est pas fourni. Colonnes attendues : `country`, `quantity`, `unit_price`. Les noms se changent en haut de `spark.py`.

## Tester en local

```bash
pip install pyspark
python spark.py transactions.csv resultat
python verify.py resultat
```

Java est nécessaire.

## Lancer sur EMR

Remplacer `<BUCKET>` et `<ACCOUNT_ID>` dans `iam/`, puis, depuis le nœud primaire :

```bash
aws s3 cp s3://<BUCKET>/Application/ . --recursive

spark-submit --master yarn --deploy-mode cluster spark.py \
  s3://<BUCKET>/Input/transactions.csv \
  s3://<BUCKET>/Output/revenue_by_country/

spark-submit --master yarn --deploy-mode client verify.py \
  s3://<BUCKET>/Output/revenue_by_country/
```

**Supprimer le cluster dès la fin** : il est facturé même sans calcul.

## Environnement

EMR 7.14.0, Spark 3.5.8, Hadoop 3.4.2, 3 × `m5.xlarge`, région `eu-north-1`.

Aliou THIAM, élève ingénieur SID, Polytech Diamniadio (UAM)
