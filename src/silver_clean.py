"""Couche silver : nettoyage des instantanés Vélib' avec PySpark.

Lit les JSON bruts (raw) sur S3, aplatit les stations, joint station_information,
mesure les problèmes de qualité (nombre de lignes touchées) et écrit :
  - table Iceberg polaris.velib_silver.station_status  (catalogue Polaris, labs 08-09)
  - table Iceberg polaris.velib_silver.quality_report
  - silver/quality_report/ : copie CSV du rapport qualité sur S3

Usage dans le pod Onyxia : bash src/run_silver.sh
Options : --bucket user-xxx (défaut : $KUBERNETES_NAMESPACE)
          --base s3a://... ou un dossier local, --no-iceberg (tests hors Onyxia)
"""
import argparse
import configparser
import os
import subprocess
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# last_reported : une station sans mouvement ne remonte rien. La nuit, ~400 stations
# en service ont un last_reported de 1 à 6 h (mesuré le 08/12 à 23 h) : ce n'est pas
# une panne. On n'exclut que les stations muettes depuis plus de 24 h (~20 par relevé).
QUIET_SECONDS = 3600        # indicateur seulement (non exclu)
STALE_SECONDS = 24 * 3600   # station considérée hors service


def s3_conf_from_profile() -> dict:
    """Identifiants du profil AWS 'default' (Onyxia > Data Storage > S3 Profile Detail).
    Les variables AWS_* du pod expirent ; le profil est la référence (cf. lab 03)."""
    cp = configparser.ConfigParser()
    cp.read(Path.home() / ".aws" / "credentials")
    creds = cp["default"]
    try:
        endpoint = subprocess.run(
            ["aws", "configure", "get", "endpoint_url", "--profile", "default"],
            capture_output=True, text=True, check=True).stdout.strip()
    except Exception:
        endpoint = ""
    endpoint = endpoint or "https://" + os.environ["AWS_S3_ENDPOINT"]
    return {
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.aws.credentials.provider":
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        "spark.hadoop.fs.s3a.access.key": creds["aws_access_key_id"],
        "spark.hadoop.fs.s3a.secret.key": creds["aws_secret_access_key"],
        "spark.hadoop.fs.s3a.session.token": creds.get("aws_session_token", ""),
    }


ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"


def polaris_conf(bucket: str) -> dict:
    """Catalogue REST Polaris, configuration du lab 09 (principal 'dev')."""
    env = {}
    for line in (Path.home() / ".polaris-credentials.env").read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            env[k.replace("export ", "").strip()] = v.strip().strip('"').strip("'")
    return {
        "spark.sql.extensions":
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.polaris": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.polaris.type": "rest",
        "spark.sql.catalog.polaris.uri":
            os.environ.get("POLARIS_URI", "http://polaris:8181") + "/api/catalog",
        "spark.sql.catalog.polaris.warehouse": os.environ.get("POLARIS_CATALOG", bucket),
        "spark.sql.catalog.polaris.credential": env["POLARIS_DEV_CREDENTIAL"],
        "spark.sql.catalog.polaris.scope": "PRINCIPAL_ROLE:ALL",
        # Pas de credential vending sur Ceph RGW : fichiers lus avec les clés S3A
        "spark.sql.catalog.polaris.io-impl": "org.apache.iceberg.hadoop.HadoopFileIO",
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint.region": os.environ.get("AWS_REGION", "us-east-1"),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default=os.environ.get("KUBERNETES_NAMESPACE"))
    ap.add_argument("--base", default=None,
                    help="racine du projet (défaut : s3a://<bucket>/bigdata_project)")
    ap.add_argument("--no-iceberg", action="store_true",
                    help="n'écrit pas dans Polaris (tests hors Onyxia)")
    args = ap.parse_args()
    use_iceberg = not args.no_iceberg
    base = args.base or f"s3a://{args.bucket}/bigdata_project"
    raw, silver = f"{base}/raw/velib", f"{base}/silver"

    builder = (SparkSession.builder.appName("velib-silver")
               .config("spark.sql.session.timeZone", "Europe/Paris"))
    if base.startswith("s3a://"):
        for k, v in s3_conf_from_profile().items():
            builder = builder.config(k, v)
    if use_iceberg:
        for k, v in polaris_conf(args.bucket).items():
            builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    print(f"=== velib-silver | {time.strftime('%Y-%m-%d %H:%M:%S %Z')} | "
          f"namespace: {os.environ.get('KUBERNETES_NAMESPACE', '?')} | "
          f"master: {spark.sparkContext.master} | app: {spark.sparkContext.applicationId}")
    print(f"Entrée : {raw}\nSortie : {silver}")

    # ---------- 1. Lecture et aplatissement de station_status ----------
    # pathGlobFilter plutôt qu'un joker dans le chemin : évite une fausse alerte
    # FileNotFoundException de Spark sur s3a (recherche de métadonnées)
    status_raw = (spark.read.option("multiLine", True)
                  .option("pathGlobFilter", "station_status_*.json")
                  .json(raw)
                  .withColumn("source_file", F.input_file_name()))
    status = (status_raw
              .select("source_file", F.explode("data.stations").alias("s"))
              .select("source_file", "s.*"))

    ts_str = F.regexp_extract("source_file", r"station_status_(\d{8}_\d{6})\.json", 1)
    status = (status
              .withColumn("snapshot_ts", F.to_timestamp(ts_str, "yyyyMMdd_HHmmss"))
              .withColumn("snapshot_id", ts_str))

    # Vélis mécaniques / électriques : tableau [{mechanical: n}, {ebike: m}]
    types = "num_bikes_available_types"
    status = (status
              .withColumn("mechanical", F.expr(
                  f"aggregate({types}, 0L, (acc, x) -> acc + coalesce(x.mechanical, 0))"))
              .withColumn("ebike", F.expr(
                  f"aggregate({types}, 0L, (acc, x) -> acc + coalesce(x.ebike, 0))")))

    n_files = status_raw.count()
    n_rows = status.count()

    # ---------- 2. station_information (référentiel) ----------
    info = (spark.read.option("multiLine", True)
            .json(f"{raw}/station_information.json")
            .select(F.explode("data.stations").alias("s"))
            .select(F.col("s.station_id").alias("station_id"),
                    F.col("s.name").alias("name"),
                    F.col("s.lat").alias("lat"),
                    F.col("s.lon").alias("lon"),
                    F.col("s.capacity").alias("capacity")))
    n_info = info.count()

    # ---------- 3. Contrôles qualité ----------
    status = status.withColumn(
        "age_last_reported_s",
        F.unix_timestamp("snapshot_ts") - F.col("last_reported").cast("long"))
    joined = status.join(info, "station_id", "left")

    checks = {
        "doublon_colonnes_velos_incoherent":
            F.col("num_bikes_available") != F.col("numBikesAvailable"),
        "doublon_colonnes_bornes_incoherent":
            F.col("num_docks_available") != F.col("numDocksAvailable"),
        "station_non_installee": F.col("is_installed") != 1,
        "location_impossible": F.col("is_renting") != 1,
        "retour_impossible": F.col("is_returning") != 1,
        "last_reported_plus_1h_info": F.col("age_last_reported_s") > QUIET_SECONDS,
        "last_reported_plus_24h": F.col("age_last_reported_s") > STALE_SECONDS,
        "valeur_negative": (F.col("num_bikes_available") < 0) | (F.col("num_docks_available") < 0),
        "meca_plus_elec_different_du_total":
            (F.col("mechanical") + F.col("ebike")) != F.col("num_bikes_available"),
        "absente_de_station_information": F.col("capacity").isNull(),
        "capacite_nulle": F.col("capacity") == 0,
        "velos_plus_bornes_superieur_capacite":
            (F.col("num_bikes_available") + F.col("num_docks_available")) > F.col("capacity"),
    }
    for name, cond in checks.items():
        joined = joined.withColumn(f"q_{name}", F.coalesce(cond, F.lit(False)))

    dup_keys = (joined.groupBy("snapshot_id", "station_id").count()
                .filter("count > 1").agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)))
                .first()[0])

    # Ligne exploitable pour l'analyse : station en service, qui remonte des infos,
    # présente dans le référentiel, et chiffres cohérents.
    exclude = ["station_non_installee", "location_impossible", "last_reported_plus_24h",
               "absente_de_station_information", "capacite_nulle", "valeur_negative"]
    joined = joined.withColumn(
        "is_valid", ~F.greatest(*[F.col(f"q_{c}") for c in exclude]))

    agg = joined.agg(*[F.sum(F.col(f"q_{c}").cast("int")).alias(c) for c in checks],
                     F.sum((~F.col("is_valid")).cast("int")).alias("total_lignes_exclues"))
    report = agg.first().asDict()
    report = {"lignes_lues": n_rows, "doublons_snapshot_station": dup_keys, **report}

    # ---------- 4. Déduplication et écriture ----------
    silver_df = (joined.dropDuplicates(["snapshot_id", "station_id"])
                 .select("snapshot_id", "snapshot_ts", "station_id",
                         F.col("stationCode").alias("station_code"), "name", "lat", "lon",
                         "capacity", "num_bikes_available", "mechanical", "ebike",
                         "num_docks_available", "is_installed", "is_renting", "is_returning",
                         F.col("last_reported").cast("long").alias("last_reported"),
                         "age_last_reported_s", "is_valid",
                         *[f"q_{c}" for c in checks]))
    rep_df = spark.createDataFrame(
        [(k, int(v or 0), round(100 * int(v or 0) / max(n_rows, 1), 2)) for k, v in report.items()],
        ["controle", "nb_lignes", "pct_lignes"])
    rep_df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{silver}/quality_report")

    if use_iceberg:
        # Tables Iceberg déclarées dans Polaris : lisibles ensuite par Trino (gold)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.velib_silver")
        spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.velib_gold")
        silver_df.writeTo("polaris.velib_silver.station_status").using("iceberg").createOrReplace()
        rep_df.writeTo("polaris.velib_silver.quality_report").using("iceberg").createOrReplace()
        silver_table = "polaris.velib_silver.station_status"
    else:
        silver_df.write.mode("overwrite").parquet(f"{silver}/velib_status")
        silver_table = None

    # ---------- 5. Trace d'exécution ----------
    print(f"\nInstantanés lus : {n_files} | lignes station_status : {n_rows} | "
          f"stations dans station_information : {n_info}")
    print("\n--- Rapport qualité (lignes concernées) ---")
    rep_df.show(truncate=False)
    print("--- Lignes par instantané (silver) ---")
    written = (spark.table(silver_table) if silver_table
               else spark.read.parquet(f"{silver}/velib_status"))
    if silver_table:
        print(f"Table Iceberg : {silver_table}")
        spark.sql(f"SELECT snapshot_id, operation, committed_at "
                  f"FROM {silver_table}.snapshots").show(truncate=False)
    (written
     .groupBy("snapshot_id").agg(F.count("*").alias("lignes"),
                                 F.sum(F.col("is_valid").cast("int")).alias("valides"))
     .orderBy("snapshot_id").show(truncate=False))
    print(f"Durée totale : {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
