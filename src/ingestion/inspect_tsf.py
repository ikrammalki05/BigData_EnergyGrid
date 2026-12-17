
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

DATASET = ROOT / "data/raw/london_smart_meters_dataset_without_missing_values.tsf"

print("FICHIER :", DATASET.name)
print("TAILLE :", round(DATASET.stat().st_size / (1024**2), 2), "MB")

with open(DATASET, "r", encoding="utf-8-sig") as f:

    print("\n===== METADONNEES =====")

    data_found = False
    data_count = 0

    for line_number, line in enumerate(f, start=1):

        line = line.strip()

        if not line:
            continue

        if line.lower() == "@data":
            data_found = True
            print("Section @data trouvée à la ligne", line_number)
            continue

        if not data_found:
            print(line[:300])
            continue

        if data_count < 3:
            print(f"\n===== SERIE {data_count + 1} =====")
            print("Longueur :", len(line))
            print("Début :", line[:300])
            print("Nombre de virgules :", line.count(","))

        data_count += 1

    print("\n===== RESULTAT =====")
    print("Nombre de lignes de données :", data_count)
    print("Section @data trouvée :", data_found)
