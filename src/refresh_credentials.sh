#!/usr/bin/env bash
# Rafraîchit les identifiants après expiration des clés S3 ou recréation du pod.
# Prérequis : profil AWS "default" à jour (Onyxia > Data Storage > ⚙ > AWS CLI).
# Aucun secret n'est écrit dans le dépôt.
set -euo pipefail
if ! aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/" > /dev/null; then
  echo "ERREUR : profil AWS expiré. Recopie-le depuis Onyxia > Data Storage > ⚙ > AWS CLI." >&2
  exit 1
fi
echo "S3 : profil OK"
eval "$(aws configure export-credentials --profile default --format env)"

# Polaris : identifiant du principal dev, conservé dans le secret Kubernetes de Trino
echo "POLARIS_DEV_CREDENTIAL=\"$(kubectl get secret trino-polaris-oauth \
  -o jsonpath='{.data.POLARIS_DEV_CREDENTIAL}' | base64 -d)\"" > ~/.polaris-credentials.env
chmod 600 ~/.polaris-credentials.env
echo "Polaris : identifiant dev restauré"

# Clés S3 utilisées par les pods Polaris et Trino, puis redémarrage (0 puis 1 réplica :
# le quota du namespace ne permet pas d'avoir l'ancien et le nouveau pod en même temps)
kubectl create secret generic polaris-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -
DEPLOYS=$(kubectl get deploy -o name | grep -E "polaris|trino")
for d in $DEPLOYS; do kubectl scale "$d" --replicas=0; done
for d in $DEPLOYS; do kubectl scale "$d" --replicas=1; kubectl rollout status "$d" --timeout=300s; done
curl -s -o /dev/null -w "Trino : %{http_code}\n" http://trino:8080/v1/info
