#!/usr/bin/env bash
# Envoie data/raw/ vers le S3 d'Onyxia (couche raw/bronze) avec le client mc,
# préconfiguré dans les services Onyxia (alias "s3").
# Usage : bash src/upload_raw_to_s3.sh <bucket>   (bucket = ton identifiant Onyxia)
set -euo pipefail

BUCKET="${1:?Usage: bash src/upload_raw_to_s3.sh <bucket>}"
DEST="s3/${BUCKET}/bigdata_project/raw/velib"
SRC="$(cd "$(dirname "$0")/.." && pwd)/data/raw"

echo "=== $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace: ${KUBERNETES_NAMESPACE:-?} ==="
du -ch "$SRC"/*.json | tail -1
mc cp --recursive "$SRC/" "$DEST/"
echo "--- Contenu de ${DEST} ---"
mc ls --recursive "$DEST/"
mc du "$DEST/"
