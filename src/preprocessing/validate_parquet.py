from pathlib import Path
import pyarrow.parquet as pq
import numpy as np


ROOT = Path(__file__).resolve().parents[2]

PARQUET_FILE = (
    ROOT / "data" / "processed" / "london_smart_meters.parquet"
)

EXPECTED_ROWS = 166_528_896
EXPECTED_SERIES = 5560


def validate_parquet():

    print("Validation optimisée du fichier Parquet...\n")

    parquet = pq.ParquetFile(PARQUET_FILE)

    total_rows = parquet.metadata.num_rows
    total_series = set()

    null_values = 0
    negative_values = 0
    non_finite_values = 0

    min_consumption = float("inf")
    max_consumption = float("-inf")

    min_timestamp = None
    max_timestamp = None

    print(f"Nombre de lignes : {total_rows:,}")
    print(f"Nombre de groupes : {parquet.num_row_groups}")

    print("\nAperçu :")

    first_batch = next(parquet.iter_batches(batch_size=5))

    for row in first_batch.to_pylist():
        print(row)

    print("\nContrôle qualité en cours...")

    for i, batch in enumerate(
        parquet.iter_batches(
            batch_size=500_000,
            columns=["series_name", "timestamp", "consumption"]
        ),
        start=1
    ):

        names = batch.column("series_name")
        timestamps = batch.column("timestamp")
        values = batch.column("consumption")

        # Identifiants distincts
        total_series.update(
            name for name in names.to_pylist()
            if name is not None
        )

        # Contrôle des valeurs nulles
        null_values += (
            names.null_count
            + timestamps.null_count
            + values.null_count
        )

        # Contrôle des consommations
        array = values.to_numpy(
            zero_copy_only=False
        )

        negative_values += int(
            np.count_nonzero(array < 0)
        )

        non_finite_values += int(
            np.count_nonzero(~np.isfinite(array))
        )

        if len(array) > 0:
            min_consumption = min(
                min_consumption,
                float(np.min(array))
            )

            max_consumption = max(
                max_consumption,
                float(np.max(array))
            )

        # Dates extrêmes
        valid_timestamps = timestamps.drop_null()

        if len(valid_timestamps) > 0:
            timestamp_values = valid_timestamps.to_numpy(
                zero_copy_only=False
            )

            batch_min = timestamp_values.min()
            batch_max = timestamp_values.max()

            if min_timestamp is None or batch_min < min_timestamp:
                min_timestamp = batch_min

            if max_timestamp is None or batch_max > max_timestamp:
                max_timestamp = batch_max

        if i % 20 == 0:
            print(f"Lots analysés : {i} | Séries trouvées : {len(total_series)}")

    # Résultats
    print("\n" + "=" * 55)
    print("RÉSULTATS DU CONTRÔLE QUALITÉ")
    print("=" * 55)

    print(f"Nombre de lignes        : {total_rows:,}")
    print(f"Séries distinctes       : {len(total_series):,}")
    print(f"Valeurs nulles          : {null_values:,}")
    print(f"Consommations négatives : {negative_values:,}")
    print(f"Valeurs non finies      : {non_finite_values:,}")

    print(f"\nConsommation minimale   : {min_consumption}")
    print(f"Consommation maximale   : {max_consumption}")

    print(f"\nPremière date           : {min_timestamp}")
    print(f"Dernière date           : {max_timestamp}")

    checks = {
        "Nombre de lignes correct": total_rows == EXPECTED_ROWS,
        "Nombre de séries correct": len(total_series) == EXPECTED_SERIES,
        "Aucune valeur nulle": null_values == 0,
        "Aucune consommation négative": negative_values == 0,
        "Aucune valeur non finie": non_finite_values == 0,
    }

    print("\n" + "=" * 55)
    print("VERDICT")
    print("=" * 55)

    for name, result in checks.items():
        print(f"[{'OK' if result else 'À VÉRIFIER'}] {name}")

    if all(checks.values()):
        print("\nVALIDATION RÉUSSIE !")
    else:
        print("\nCERTAINS CONTRÔLES NÉCESSITENT UNE VÉRIFICATION.")


if __name__ == "__main__":
    validate_parquet()