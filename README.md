# Framework Big Data : disponibilité des stations Vélib' selon le créneau horaire

## Auteurs
POMMIER Léane, COUTANT Hugo

## Prérequis
- Un compte Onyxia avec un service **vscode-pyspark** (Spark 4.1, Python 3.13), plus **Polaris** et **Trino** dans le même namespace (labs 09 et 10 du cours).
- Le profil AWS du bucket personnel : Onyxia > Data Storage > ⚙ > « AWS CLI / shared profile », collé dans le terminal.
- `pip install -r requirements.txt` (trino, pandas, duckdb). Le dossier `k8s/` est vide : Polaris et Trino sont ceux des labs.

## Jeu de données
- **Nom** : Vélib' Métropole, disponibilité temps réel (flux GBFS `station_status.json` et `station_information.json`)
- **URL** : https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/
- **Licence** : Open Data Commons Open Database License (ODbL)
- **Téléchargement** : 8 décembre 2026 (14 h 39 et 23 h 11) et 9 décembre 2026 (8 h 41 et 17 h 56), heure de Paris
- **Taille** : 5 fichiers JSON, 2,1 Mio (1 525 stations par relevé), copiés dans `data/raw/`

## Problématique
Une station vide empêche de louer un vélo, une station pleine empêche de le rendre. Nous mesurons, sur quatre relevés pris à des créneaux différents (journée, nuit, pointe du matin, pointe du soir), la part des stations vides et pleines. Nous identifions aussi les stations le plus souvent concernées.

## Chemins S3 (bucket `user-l-pommier-ece`)
- Brut (JSON) : `s3://user-l-pommier-ece/bigdata_project/raw/velib/`
- Rapport qualité (CSV) : `s3://user-l-pommier-ece/bigdata_project/silver/quality_report/`
- Silver (Iceberg, Polaris) : `s3://user-l-pommier-ece/warehouse/velib_silver/` (tables `station_status`, `quality_report`)
- Gold (Iceberg, Polaris) : `s3://user-l-pommier-ece/warehouse/velib_gold/` (tables `resume_creneau`, `stations_extremes`)

## Reproduction
```bash
git clone https://github.com/Hugoctn/bigdata_project.git && cd bigdata_project
pip install -r requirements.txt
bash src/refresh_credentials.sh   # après avoir collé le profil AWS ; à refaire si le pod est recréé ou les clés expirent
python src/collect_snapshot.py    # facultatif : nos 4 relevés sont déjà dans data/raw/
bash src/upload_raw_to_s3.sh      # envoie data/raw/ dans votre bucket
bash src/run_silver.sh            # silver : Spark local vers Polaris (~1 min) ; option --bucket <votre_bucket>
python src/gold_trino.py          # gold : tables créées par Trino (~30 s)
python src/verify_pandas.py       # vérification indépendante : pandas sur les JSON, comparé au gold
python src/benchmark_duckdb_pandas.py   # chronométrage DuckDB contre pandas
```
Toutes les étapes sont rejouables (silver et gold remplacent leurs tables). En cas d'erreur `ExpiredToken`, `InvalidAccessKeyId` ou `Killed`, relancer `refresh_credentials.sh` (pod limité à 2 Go, Spark en mode local : voir le rapport).

Preuves d'exécution : dossier `evidence/` (captures 01 à 07).