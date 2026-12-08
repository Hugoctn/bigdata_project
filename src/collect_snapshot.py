"""Collecte un instantané Vélib' (GBFS) depuis un pod Onyxia (Linux).

Équivalent Python de src/collect_snapshot.ps1 : même URL, même nommage
(station_status_AAAAMMJJ_HHMMSS.json, heure de Paris), même dossier data/raw.
Bibliothèque standard uniquement, aucune dépendance à installer.

Usage : python src/collect_snapshot.py
"""
import json
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

BASE = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
UA = "Mozilla/5.0 (X11; Linux x86_64) bigdata_project-ECE"
OUT = Path(__file__).resolve().parent.parent / "data" / "raw"


def download(name: str, dest: Path) -> None:
    # User-Agent explicite : le serveur Vélib' renvoie 403 à "Python-urllib"
    req = urllib.request.Request(f"{BASE}/{name}", headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=30) as resp:
        body = resp.read()
    json.loads(body)  # échoue si la réponse n'est pas du JSON valide
    dest.write_bytes(body)
    print(f"{dest.name}: {len(body) / 1e6:.2f} Mo")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(ZoneInfo("Europe/Paris")).strftime("%Y%m%d_%H%M%S")
    download("station_status.json", OUT / f"station_status_{ts}.json")
    info = OUT / "station_information.json"
    if not info.exists():
        download("station_information.json", info)
    total = sum(f.stat().st_size for f in OUT.glob("*.json"))
    print(f"Total data/raw : {total / 1e6:.2f} Mo (limite projet : 1 à 5 Mo)")


if __name__ == "__main__":
    main()
