from pathlib import Path
from urllib.request import urlopen

FILES = [
    ("https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet",
     Path("data/yellow_tripdata_2025-01.parquet")),
    # Table officielle des zones TLC (noms et arrondissements), petit fichier versionnable
    ("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
     Path("data/taxi_zone_lookup.csv")),
]


def download(url, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)

    if destination.exists():
        print(f"Le fichier existe déjà : {destination}")
        print("Supprime-le manuellement si tu souhaites le télécharger à nouveau.")
        return

    print(f"Téléchargement depuis : {url}")
    print(f"Destination : {destination}")

    with urlopen(url, timeout=60) as response, destination.open("wb") as output:
        while True:
            chunk = response.read(1024 * 1024)
            if not chunk:
                break
            output.write(chunk)

    print(f"Téléchargement terminé : {destination.stat().st_size:,} octets")


def main():
    for url, destination in FILES:
        download(url, destination)


if __name__ == "__main__":
    main()
