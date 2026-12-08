#!/usr/bin/env bash
# Envoie data/raw/ vers le bucket S3 personnel Onyxia (couche raw/bronze).
# Utilise le profil AWS "default" (Onyxia > Data Storage > S3 Profile Detail).
# Usage : bash src/upload_raw_to_s3.sh   (bucket = $KUBERNETES_NAMESPACE par défaut)
set -euo pipefail

BUCKET="${1:-$KUBERNETES_NAMESPACE}"
DEST="s3://${BUCKET}/bigdata_project/raw/velib/"
SRC="$(cd "$(dirname "$0")/.." && pwd)/data/raw"

echo "=== $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace: ${KUBERNETES_NAMESPACE:-?} ==="
du -ch "$SRC"/*.json | tail -1
aws s3 --profile default sync "$SRC/" "$DEST"
echo "--- Contenu de ${DEST} ---"
aws s3 --profile default ls --recursive --human-readable --summarize "$DEST"
