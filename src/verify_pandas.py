"""Vérification indépendante : recalcule, avec pandas seul (sans Spark ni Trino),
le nombre de stations vides et pleines de chaque relevé à partir des JSON bruts,
puis compare avec la table gold lakehouse.velib_gold.resume_creneau (Trino).

Règles de validité identiques à silver_clean.py : station installée, location
possible, dernière remontée de moins de 24 h, présente dans le référentiel,
capacité non nulle, valeurs non négatives.

Usage : python src/verify_pandas.py   (lit data/raw/, ou --raw <dossier>)
"""
import argparse
import json
import os
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--raw", default=str(Path(__file__).resolve().parent.parent / "data" / "raw"))
ap.add_argument("--no-trino", action="store_true", help="ne compare pas avec Trino")
args = ap.parse_args()
raw = Path(args.raw)

t0 = time.perf_counter()
print(f"=== verification pandas | {time.strftime('%Y-%m-%d %H:%M:%S %Z')} | "
      f"namespace: {os.environ.get('KUBERNETES_NAMESPACE', '?')} | pandas {pd.__version__}")
print(f"Source : {raw}")

info = pd.json_normalize(json.loads((raw / "station_information.json").read_text())["data"]["stations"])
info = info[["station_id", "capacity"]]

rows = []
for f in sorted(raw.glob("station_status_*.json")):
    snap = f.stem.replace("station_status_", "")
    ts = datetime.strptime(snap, "%Y%m%d_%H%M%S").replace(tzinfo=ZoneInfo("Europe/Paris"))
    st = pd.json_normalize(json.loads(f.read_text())["data"]["stations"])
    st = st.merge(info, on="station_id", how="left")
    age = ts.timestamp() - st["last_reported"].astype("int64")
    valid = ((st["is_installed"] == 1) & (st["is_renting"] == 1) & (age <= 24 * 3600)
             & st["capacity"].notna() & (st["capacity"] > 0)
             & (st["num_bikes_available"] >= 0) & (st["num_docks_available"] >= 0))
    v = st[valid]
    rows.append({"snapshot_id": snap, "stations_valides": len(v),
                 "stations_vides": int((v["num_bikes_available"] == 0).sum()),
                 "stations_pleines": int((v["num_docks_available"] == 0).sum()),
                 "velos_dispo": int(v["num_bikes_available"].sum())})
pdf = pd.DataFrame(rows)
t_pandas = time.perf_counter() - t0
print(f"\n--- Recalcul pandas depuis les JSON bruts ({t_pandas:.2f} s) ---")
print(pdf.to_string(index=False))

if not args.no_trino:
    import trino
    conn = trino.dbapi.connect(
        host="trino", port=int(os.environ.get("TRINO_PORT", "8080").rsplit(":", 1)[-1]),
        user=os.environ.get("KUBERNETES_NAMESPACE", "onyxia"), http_scheme="http",
        catalog="lakehouse")
    cur = conn.cursor()
    cur.execute("SELECT snapshot_id, stations_valides, stations_vides, stations_pleines, "
                "velos_dispo FROM velib_gold.resume_creneau ORDER BY snapshot_id")
    gold = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
    m = pdf.merge(gold, on="snapshot_id", suffixes=("_pandas", "_trino"), how="outer")
    cols = ["stations_valides", "stations_vides", "stations_pleines", "velos_dispo"]
    m["identique"] = m.apply(
        lambda r: all(r[f"{c}_pandas"] == r[f"{c}_trino"] for c in cols), axis=1)
    print("\n--- Comparaison avec lakehouse.velib_gold.resume_creneau (Trino) ---")
    print(m[["snapshot_id"] + [f"{c}_{s}" for c in cols for s in ("pandas", "trino")]
            + ["identique"]].to_string(index=False))
    print("\nRÉSULTAT :", "TOUT CONCORDE" if m["identique"].all() else "ÉCARTS DÉTECTÉS")
print(f"Durée totale : {time.perf_counter() - t0:.1f} s")
