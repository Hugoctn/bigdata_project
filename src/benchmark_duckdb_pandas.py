"""Benchmark DuckDB vs pandas : memes regles de validite que verify_pandas.py.
Usage : python src/benchmark_duckdb_pandas.py [--raw data/raw] [--runs 5]
"""
import argparse, json, platform, statistics, time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--raw", default=str(Path(__file__).resolve().parent.parent / "data" / "raw"))
ap.add_argument("--runs", type=int, default=5)
args = ap.parse_args()
raw = Path(args.raw)
COLS = ["stations_valides", "stations_vides", "stations_pleines", "velos_dispo"]


def fichiers():
    for f in sorted(raw.glob("station_status_*.json")):
        snap = f.stem.replace("station_status_", "")
        ts = datetime.strptime(snap, "%Y%m%d_%H%M%S").replace(tzinfo=ZoneInfo("Europe/Paris"))
        yield f, snap, ts.timestamp()


def run_pandas():
    info = pd.json_normalize(json.loads((raw / "station_information.json").read_text())["data"]["stations"])
    info = info[["station_id", "capacity"]]
    rows = []
    for f, snap, ts in fichiers():
        st = pd.json_normalize(json.loads(f.read_text())["data"]["stations"])
        st = st.merge(info, on="station_id", how="left")
        age = ts - st["last_reported"].astype("int64")
        valid = ((st["is_installed"] == 1) & (st["is_renting"] == 1) & (age <= 24 * 3600)
                 & st["capacity"].notna() & (st["capacity"] > 0)
                 & (st["num_bikes_available"] >= 0) & (st["num_docks_available"] >= 0))
        v = st[valid]
        rows.append({"snapshot_id": snap, "stations_valides": len(v),
                     "stations_vides": int((v["num_bikes_available"] == 0).sum()),
                     "stations_pleines": int((v["num_docks_available"] == 0).sum()),
                     "velos_dispo": int(v["num_bikes_available"].sum())})
    return pd.DataFrame(rows)


def run_duckdb():
    con = duckdb.connect()
    info = (raw / "station_information.json").as_posix()
    con.execute(f"""CREATE TEMP TABLE info AS
        SELECT s.station_id AS station_id, s.capacity AS capacity
        FROM (SELECT unnest(data.stations) AS s FROM read_json('{info}'))""")
    rows = []
    for f, snap, ts in fichiers():
        q = f"""
        SELECT '{snap}' AS snapshot_id,
               count(*) AS stations_valides,
               coalesce(sum(CASE WHEN st.num_bikes_available = 0 THEN 1 ELSE 0 END), 0) AS stations_vides,
               coalesce(sum(CASE WHEN st.num_docks_available = 0 THEN 1 ELSE 0 END), 0) AS stations_pleines,
               coalesce(sum(st.num_bikes_available), 0) AS velos_dispo
        FROM (SELECT s.station_id AS station_id, s.is_installed AS is_installed,
                     s.is_renting AS is_renting, s.last_reported AS last_reported,
                     s.num_bikes_available AS num_bikes_available,
                     s.num_docks_available AS num_docks_available
              FROM (SELECT unnest(data.stations) AS s FROM read_json('{f.as_posix()}'))) st
        JOIN info i ON st.station_id = i.station_id
        WHERE st.is_installed = 1 AND st.is_renting = 1
          AND {ts} - st.last_reported <= 86400
          AND i.capacity IS NOT NULL AND i.capacity > 0
          AND st.num_bikes_available >= 0 AND st.num_docks_available >= 0"""
        rows.append(con.execute(q).df())
    con.close()
    out = pd.concat(rows, ignore_index=True)
    for c in COLS:
        out[c] = out[c].astype("int64")
    return out


def chrono(fn):
    temps, res = [], None
    for _ in range(args.runs):
        t = time.perf_counter()
        res = fn()
        temps.append(time.perf_counter() - t)
    return res, temps


print(f"=== benchmark DuckDB vs pandas | {time.strftime('%Y-%m-%d %H:%M:%S')} | "
      f"{platform.system()} {platform.machine()} | python {platform.python_version()} | "
      f"pandas {pd.__version__} | duckdb {duckdb.__version__}")
n = len(list(raw.glob("station_status_*.json")))
mo = sum(p.stat().st_size for p in raw.glob("*.json")) / 1024 / 1024
print(f"Source : {raw} | {n} releves | {mo:.2f} Mio | {args.runs} executions chacun")

rp, tp = chrono(run_pandas)
rd, td = chrono(run_duckdb)
print(f"\npandas : mediane {statistics.median(tp):.3f} s | min {min(tp):.3f} s | 1re exec {tp[0]:.3f} s")
print(f"duckdb : mediane {statistics.median(td):.3f} s | min {min(td):.3f} s | 1re exec {td[0]:.3f} s")

a = rp.sort_values("snapshot_id").reset_index(drop=True)
b = rd.sort_values("snapshot_id").reset_index(drop=True)
same = list(a["snapshot_id"]) == list(b["snapshot_id"]) and all((a[c] == b[c]).all() for c in COLS)
print("\n--- Resultats pandas ---")
print(a.to_string(index=False))
print("\nCOHERENCE pandas / duckdb :", "IDENTIQUES" if same else "ECARTS")
print("\nReference (README, cluster Onyxia) : silver Spark ~1 min, gold Trino ~30 s")
