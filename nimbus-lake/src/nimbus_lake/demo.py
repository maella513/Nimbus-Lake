"""Démonstration locale du pipeline Parquet, DuckDB et Iceberg."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.expressions import And, EqualTo, Reference

from nimbus_lake.b1_pipeline import executer_pipeline
from nimbus_lake.b3_iceberg import SCHEMA_ARROW, catalogue, creer_journaliere
from nimbus_lake.b3_publication import publier
from nimbus_lake.donnees import SCHEMA_LIVRAISON, ecrire_bronze


def main() -> None:
    with TemporaryDirectory(prefix="nimbus-lake-demo-") as directory:
        root = Path(directory)
        ecrire_bronze(root / "bronze", n_jours=7)
        report = executer_pipeline(root / "bronze", root / "lake")
        print(f"Silver : {report.n_lignes_silver} observations | Gold : {report.n_lignes_gold} agrégats")
        with duckdb.connect() as connection:
            rows = (
                connection.read_parquet(str(report.fichier_gold))
                .project("date, ic_id, round(tn, 2) AS tn, round(tx, 2) AS tx, n_obs")
                .order("date, ic_id")
                .limit(3)
                .fetchall()
            )
        print("Date | Station | Min °C | Max °C | Relevés")
        for day, station, minimum, maximum, readings in rows:
            print(f"{day} | {station} | {minimum} | {maximum} | {readings}")

        gold = pq.read_table(report.fichier_gold, columns=SCHEMA_ARROW.names)
        received = datetime(2024, 1, 8, tzinfo=timezone.utc)
        delivery = gold.cast(SCHEMA_ARROW).append_column(
            SCHEMA_LIVRAISON.field("recu_a"),
            pa.array([received] * gold.num_rows, type=SCHEMA_LIVRAISON.field("recu_a").type),
        )
        table = creer_journaliere(catalogue(root / "iceberg"))
        publication = publier(table, delivery)
        snapshot = publication.snapshot_apres
        if snapshot is None:
            raise RuntimeError("La publication initiale doit créer un snapshot")

        row = next(item for item in delivery.to_pylist() if item["tx"] is not None)
        corrected = {**row, "tx": row["tx"] + 1.0, "recu_a": received + timedelta(days=1)}
        update = publier(table, pa.Table.from_pylist([corrected], schema=SCHEMA_LIVRAISON))

        key = And(
            EqualTo(term=Reference("ic_id"), value=row["ic_id"]),
            EqualTo(term=Reference("date"), value=row["date"]),
        )
        old_value = table.scan(row_filter=key, snapshot_id=snapshot).to_arrow()["tx"][0].as_py()
        new_value = table.scan(row_filter=key).to_arrow()["tx"][0].as_py()
        print(f"Iceberg : {publication.lignes_inserees} insertions, {update.lignes_mises_a_jour} correction")
        print(f"{row['ic_id']} le {row['date']} : ancien snapshot {old_value:.2f} °C, courant {new_value:.2f} °C")


if __name__ == "__main__":
    main()
