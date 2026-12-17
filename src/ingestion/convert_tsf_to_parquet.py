
from pathlib import Path
from datetime import datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq


# ==================================================
# CONFIGURATION
# ==================================================

ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    ROOT
    / "data"
    / "raw"
    / "london_smart_meters_dataset_without_missing_values.tsf"
)

OUTPUT_FILE = (
    ROOT
    / "data"
    / "processed"
    / "london_smart_meters.parquet"
)

BATCH_SIZE = 100_000

# Schéma du fichier Parquet
SCHEMA = pa.schema([
    ("series_name", pa.string()),
    ("timestamp", pa.timestamp("s")),
    ("consumption", pa.float32()),
])


# ==================================================
# CONVERSION
# ==================================================

def convert_tsf_to_parquet():

    print("Début de la conversion TSF vers Parquet...")
    print(f"Fichier source : {INPUT_FILE}")
    print(f"Fichier cible  : {OUTPUT_FILE}")

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Fichier introuvable : {INPUT_FILE}"
        )

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    if OUTPUT_FILE.exists():
        OUTPUT_FILE.unlink()
        print("Ancien fichier Parquet supprimé.")

    writer = pq.ParquetWriter(
        OUTPUT_FILE,
        SCHEMA,
        compression="zstd"
    )

    # Données du lot courant
    series_names = []
    timestamps = []
    consumptions = []

    total_measurements = 0
    total_series = 0
    data_section_found = False

    def write_batch():
        """Écrit le lot courant dans le fichier Parquet."""

        nonlocal total_measurements

        if not consumptions:
            return

        table = pa.Table.from_arrays(
            [
                pa.array(series_names, type=pa.string()),
                pa.array(timestamps, type=pa.timestamp("s")),
                pa.array(consumptions, type=pa.float32()),
            ],
            schema=SCHEMA
        )

        writer.write_table(table)

        total_measurements += len(consumptions)

        series_names.clear()
        timestamps.clear()
        consumptions.clear()

        print(
            f"Mesures écrites : {total_measurements:,}"
        )

    try:
        with open(
            INPUT_FILE,
            "r",
            encoding="utf-8-sig"
        ) as file:

            for line_number, line in enumerate(file, start=1):

                line = line.strip()

                if not line:
                    continue

                # Ignorer les métadonnées jusqu'à @data
                if not data_section_found:

                    if line.lower() == "@data":
                        data_section_found = True
                        print("\nSection @data détectée.")
                    
                    continue

                # Une ligne représente une série temporelle
                parts = line.split(":", 2)

                if len(parts) != 3:
                    raise ValueError(
                        f"Ligne TSF invalide : {line_number}"
                    )

                series_name = parts[0]

                start_timestamp = datetime.strptime(
                    parts[1],
                    "%Y-%m-%d %H-%M-%S"
                )

                values = parts[2].split(",")

                for index, value in enumerate(values):

                    value = value.strip()

                    if not value:
                        continue

                    consumption = float(value)

                    timestamp = (
                        start_timestamp
                        + timedelta(minutes=30 * index)
                    )

                    series_names.append(series_name)
                    timestamps.append(timestamp)
                    consumptions.append(consumption)

                    if len(consumptions) >= BATCH_SIZE:
                        write_batch()

                total_series += 1

                if total_series % 100 == 0:
                    print(
                        f"Séries traitées : {total_series:,}"
                    )

        # Écrire le dernier lot
        write_batch()

    finally:
        writer.close()

    # ==================================================
    # VALIDATION
    # ==================================================

    print("\n" + "=" * 50)
    print("CONVERSION TERMINÉE")
    print("=" * 50)

    parquet_file = pq.ParquetFile(OUTPUT_FILE)

    print(f"Nombre de séries      : {total_series:,}")
    print(f"Mesures converties    : {total_measurements:,}")
    print(f"Row groups Parquet    : {parquet_file.num_row_groups}")
    print(
        f"Taille du Parquet     : "
        f"{OUTPUT_FILE.stat().st_size / (1024 ** 2):.2f} MB"
    )

    print(f"\nFichier créé : {OUTPUT_FILE}")

    return total_measurements


if __name__ == "__main__":
    convert_tsf_to_parquet()
