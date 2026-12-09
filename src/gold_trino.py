"""Couche gold avec Trino (lab 10) : CREATE TABLE AS SELECT sur les tables Iceberg
déclarées dans Polaris par silver_clean.py.

Question : quelles stations Vélib' sont vides (0 vélo) ou pleines (0 borne libre),
et comment cela varie-t-il selon le créneau horaire ?

Tables créées (catalogue Trino "lakehouse", namespace Polaris "velib_gold") :
  - lakehouse.velib_gold.resume_creneau   : 1 ligne par instantané (créneau)
  - lakehouse.velib_gold.stations_extremes : 1 ligne par station, fréquence vide/pleine

Usage : python src/gold_trino.py
"""
import os
import time

import pandas as pd
import trino

CATALOG = os.environ.get("TRINO_CATALOG", "lakehouse")
SILVER = f"{CATALOG}.velib_silver.station_status"
GOLD = f"{CATALOG}.velib_gold"

conn = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    # Kubernetes injecte TRINO_PORT=tcp://<ip>:8080 (service "trino") : on garde le n° final
    port=int(os.environ.get("TRINO_PORT", "8080").rsplit(":", 1)[-1]),
    user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "onyxia")),
    http_scheme="http",
    catalog=CATALOG,
)


def sql(statement: str) -> pd.DataFrame:
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()  # la requête n'est terminée qu'une fois les résultats lus
    cols = [c[0] for c in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=cols)


def timed(label: str, statement: str) -> pd.DataFrame:
    t = time.perf_counter()
    df = sql(statement)
    print(f"  {label:<40} {time.perf_counter() - t:6.2f} s")
    return df


# Créneau d'après l'heure de Paris de l'instantané
CRENEAU = """
    CASE
      WHEN hour(snapshot_ts AT TIME ZONE 'Europe/Paris') BETWEEN 7 AND 9   THEN '1_pointe_matin'
      WHEN hour(snapshot_ts AT TIME ZONE 'Europe/Paris') BETWEEN 10 AND 15 THEN '2_journee'
      WHEN hour(snapshot_ts AT TIME ZONE 'Europe/Paris') BETWEEN 16 AND 19 THEN '3_pointe_soir'
      ELSE '4_nuit'
    END"""

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)
t0 = time.perf_counter()
print(f"=== velib-gold (Trino) | {time.strftime('%Y-%m-%d %H:%M:%S %Z')} | "
      f"namespace: {os.environ.get('KUBERNETES_NAMESPACE', '?')} | "
      f"{sql('SELECT version() AS v').v[0]}")
print(f"Source : {SILVER}")
print(sql(f"SELECT count(*) AS lignes_silver, count_if(is_valid) AS valides, "
          f"count(DISTINCT snapshot_id) AS instantanes FROM {SILVER}").to_string(index=False))

print("\nConstruction des tables gold :")
timed("DROP resume_creneau", f"DROP TABLE IF EXISTS {GOLD}.resume_creneau")
timed("CTAS resume_creneau", f"""
CREATE TABLE {GOLD}.resume_creneau AS
SELECT
  snapshot_id,
  snapshot_ts,
  {CRENEAU} AS creneau,
  count(*)                                         AS stations_valides,
  count_if(num_bikes_available = 0)                AS stations_vides,
  count_if(num_docks_available = 0)                AS stations_pleines,
  round(CAST(100.0 * count_if(num_bikes_available = 0) AS double) / count(*), 2) AS pct_vides,
  round(CAST(100.0 * count_if(num_docks_available = 0) AS double) / count(*), 2) AS pct_pleines,
  sum(num_bikes_available)                         AS velos_dispo,
  sum(mechanical)                                  AS velos_mecaniques,
  sum(ebike)                                       AS velos_electriques
FROM {SILVER}
WHERE is_valid
GROUP BY snapshot_id, snapshot_ts""")

timed("DROP stations_extremes", f"DROP TABLE IF EXISTS {GOLD}.stations_extremes")
timed("CTAS stations_extremes", f"""
CREATE TABLE {GOLD}.stations_extremes AS
SELECT
  station_id,
  station_code,
  name,
  lat,
  lon,
  capacity,
  count(*)                                    AS nb_instantanes,
  count_if(num_bikes_available = 0)           AS nb_fois_vide,
  count_if(num_docks_available = 0)           AS nb_fois_pleine,
  round(CAST(100.0 * count_if(num_bikes_available = 0) AS double) / count(*), 1) AS pct_vide,
  round(CAST(100.0 * count_if(num_docks_available = 0) AS double) / count(*), 1) AS pct_pleine,
  round(avg(num_bikes_available), 1)          AS velos_moyens
FROM {SILVER}
WHERE is_valid
GROUP BY station_id, station_code, name, lat, lon, capacity""")

print("\n--- Résumé par créneau (lakehouse.velib_gold.resume_creneau) ---")
print(sql(f"SELECT * FROM {GOLD}.resume_creneau ORDER BY snapshot_ts").to_string(index=False))

print("\n--- 10 stations le plus souvent vides ---")
print(sql(f"""SELECT station_code, name, capacity, nb_instantanes, nb_fois_vide, pct_vide
              FROM {GOLD}.stations_extremes
              ORDER BY nb_fois_vide DESC, velos_moyens ASC, station_code
              LIMIT 10""").to_string(index=False))

print("\n--- 10 stations le plus souvent pleines ---")
print(sql(f"""SELECT station_code, name, capacity, nb_instantanes, nb_fois_pleine, pct_pleine
              FROM {GOLD}.stations_extremes
              ORDER BY nb_fois_pleine DESC, velos_moyens DESC, station_code
              LIMIT 10""").to_string(index=False))

print("\n--- Snapshots Iceberg de la table gold ---")
print(sql(f'SELECT snapshot_id, committed_at, operation '
          f'FROM {GOLD}."resume_creneau$snapshots"').to_string(index=False))
print(f"\nDurée totale : {time.perf_counter() - t0:.1f} s")
