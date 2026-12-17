
from pathlib import Path
from datetime import datetime, timedelta

ROOT = Path(__file__).resolve().parents[2]

DATASET = (
    ROOT
    / "data"
    / "raw"
    / "london_smart_meters_dataset_without_missing_values.tsf"
)

total_series = 0
total_measurements = 0
min_measurements = float("inf")
max_measurements = 0

earliest_start = None
latest_start = None

invalid_lines = 0
series_lengths = []

print("Analyse du dataset en cours...\n")

with open(DATASET, "r", encoding="utf-8-sig") as file:

    in_data = False

    for line in file:
        line = line.strip()

        if not line:
            continue

        if line.lower() == "@data":
            in_data = True
            continue

        if not in_data:
            continue

        try:
            # Format : identifiant:date_debut:mesures
            parts = line.split(":", 2)

            if len(parts) != 3:
                invalid_lines += 1
                continue

            series_id, start_text, values_text = parts

            start_date = datetime.strptime(
                start_text,
                "%Y-%m-%d %H-%M-%S"
            )

            measurement_count = values_text.count(",") + 1

            # Vérification de quelques valeurs
            sample_values = values_text.split(",")[:5]

            for value in sample_values:
                float(value)

            total_series += 1
            total_measurements += measurement_count

            min_measurements = min(
                min_measurements,
                measurement_count
            )

            max_measurements = max(
                max_measurements,
                measurement_count
            )

            series_lengths.append(measurement_count)

            if earliest_start is None or start_date < earliest_start:
                earliest_start = start_date

            if latest_start is None or start_date > latest_start:
                latest_start = start_date

        except (ValueError, TypeError):
            invalid_lines += 1

print("=" * 50)
print("RÉSULTATS DE L'ANALYSE")
print("=" * 50)

print(f"Nombre de séries       : {total_series:,}")
print(f"Nombre de mesures     : {total_measurements:,}")
print(f"Longueur minimale     : {min_measurements:,}")
print(f"Longueur maximale     : {max_measurements:,}")

if total_series > 0:
    print(
        f"Longueur moyenne      : "
        f"{total_measurements / total_series:,.2f}"
    )

print(f"Première date de début : {earliest_start}")
print(f"Dernière date de début : {latest_start}")

print(f"Lignes invalides      : {invalid_lines}")

print("\nDurée estimée des séries :")

if total_series > 0:
    print(
        "Série la plus courte :",
        timedelta(minutes=30 * (min_measurements - 1))
    )

    print(
        "Série la plus longue :",
        timedelta(minutes=30 * (max_measurements - 1))
    )

print("\nAnalyse terminée.")
