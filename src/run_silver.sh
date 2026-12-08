#!/usr/bin/env bash
# Couche silver : Spark en mode local, sortie en tables Iceberg dans Polaris.
# Mode local : le quota Onyxia (4 CPU / 4 Gi, déjà pris par Trino + Polaris)
# empêche de lancer des exécuteurs Kubernetes, et le pod VSCode est limité à
# 2 Go (~1 Go pris par VSCode), d'où 512 Mo pour le driver.
set -euo pipefail
cd "$(dirname "$0")/.."
spark-submit --master "local[2]" \
  --driver-memory 512m \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.ui.enabled=false \
  src/silver_clean.py "$@" 2> spark.log
