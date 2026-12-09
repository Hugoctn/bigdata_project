#!/usr/bin/env bash
# Couche silver : Spark en mode local, sortie en tables Iceberg dans Polaris.
# Mode local : le quota Onyxia (4 CPU / 4 Gi, déjà pris par Trino + Polaris)
# empêche de lancer des exécuteurs Kubernetes. Le pod VSCode est limité à 2 Go
# (~1 Go pris par VSCode) : driver réduit, jar Iceberg téléchargé une seule fois.
set -euo pipefail
cd "$(dirname "$0")/.."
JAR_DIR="$HOME/work/jars"
JAR="$JAR_DIR/iceberg-spark-runtime-4.1_2.13-1.11.0.jar"
if [ ! -f "$JAR" ]; then
  mkdir -p "$JAR_DIR"
  curl -fL -o "$JAR" "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.11.0/iceberg-spark-runtime-4.1_2.13-1.11.0.jar"
fi
spark-submit --master "local[2]" \
  --driver-memory 512m \
  --jars "$JAR" \
  --conf "spark.driver.extraJavaOptions=-XX:+UseSerialGC -XX:MaxMetaspaceSize=256m" \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.ui.enabled=false \
  src/silver_clean.py "$@" 2> spark.log
