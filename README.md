# Framework Big Data : disponibilité des stations Vélib' selon le créneau horaire

## Auteurs
- POMMIER Léane
- COUTANT Hugo

## Prérequis
- Un compte Onyxia avec un service **vscode-pyspark** (Spark 4.1, Python 3.13), et **Polaris** et **Trino** déployés dans le même namespace (labs 09 et 10 du cours).
- Le profil AWS du bucket personnel : Onyxia > Data Storage > ⚙ > « AWS CLI / shared profile », à copier dans le terminal.
- Les paquets Python `trino` et `pandas` : `pip install -r requirements.txt`.
- Le dossier `k8s/` est vide : le projet n'a pas de manifeste propre, il réutilise les déploiements Polaris et Trino des labs.

## Jeu de données
- **Nom** : Vélib' Métropole, disponibilité temps réel (flux GBFS `station_status.json` et `station_information.json`).
- **URL** : https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/
- **Licence** : Open Data Commons Open Database License (ODbL).
- **Téléchargement** : 8 décembre 2026 à 14 h 39 et 23 h 11, 9 décembre 2026 à 8 h 41 et 17 h 56 (heure de Paris).
- **Taille** : 5 fichiers JSON, 2,1 Mio (1 525 stations par relevé).

## Problématique
Une station vide empêche de louer un vélo, une station pleine empêche de le rendre. Nous mesurons, sur quatre relevés pris à des créneaux différents (journée, nuit, pointe du matin, pointe du soir), la part des stations vides et pleines. Nous identifions aussi les stations le plus souvent concernées.

## Chemins S3 (bucket `user-l-pommier-ece`)
| Couche | Chemin |
|---|---|
| Brute (JSON) | `s3://user-l-pommier-ece/bigdata_project/raw/velib/` |
| Rapport qualité (CSV) | `s3://user-l-pommier-ece/bigdata_project/silver/quality_report/` |
| Silver (Iceberg, Polaris) | `s3://user-l-pommier-ece/warehouse/velib_silver/` : tables `velib_silver.station_status`, `velib_silver.quality_report` |
| Gold (Iceberg, Polaris) | `s3://user-l-pommier-ece/warehouse/velib_gold/` : tables `velib_gold.resume_creneau`, `velib_gold.stations_extremes` |

## Reproduction
Depuis un terminal du service vscode-pyspark :
```bash
git clone https://github.com/Hugoctn/bigdata_project.git && cd bigdata_project
pip install -r requirements.txt
# 1. Coller le profil AWS (Data Storage > ⚙ > AWS CLI), puis rafraîchir les identifiants
#    du pod, de Polaris et de Trino (à refaire après chaque expiration ou recréation du pod)
bash src/refresh_credentials.sh
# 2. Collecte d'un relevé, puis envoi dans la couche brute
python src/collect_snapshot.py && bash src/upload_raw_to_s3.sh
# 3. Silver : Spark local, tables Iceberg dans Polaris (environ 1 min)
bash src/run_silver.sh
# 4. Gold : tables créées par Trino (environ 30 s)
python src/gold_trino.py
# 5. Vérification indépendante : pandas sur les JSON bruts, comparé à la table gold
python src/verify_pandas.py
```
**Pour reproduire avec nos données**, au lieu de l'étape 2, copier nos relevés dans `data/raw/` : `aws s3 --profile default sync s3://user-l-pommier-ece/bigdata_project/raw/velib/ data/raw/`. Ce bucket est privé : utiliser des URL présignées (`aws s3 presign`), ou déposer les fichiers dans votre propre bucket et passer `--bucket <votre_bucket>` à `run_silver.sh`.

Les données brutes utilisées sont aussi dans le dépôt (`data/raw/`) : `verify_pandas.py` peut les relire directement, et `bash src/upload_raw_to_s3.sh` les dépose dans votre propre bucket.

**Relance** : toutes les étapes sont rejouables. La collecte ajoute un relevé horodaté, et silver et gold remplacent leurs tables (`createOrReplace` et `CREATE OR REPLACE TABLE`), Iceberg gardant l'historique des snapshots. En cas d'erreur `ExpiredToken`, `InvalidAccessKeyId` ou `Killed`, voir `refresh_credentials.sh` et les limites décrites dans le rapport (pod limité à 2 Go, Spark en mode local).

Preuves d'exécution : dossier `evidence/` (captures 01 à 06).
