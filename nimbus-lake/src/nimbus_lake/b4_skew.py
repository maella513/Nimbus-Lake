"""Bloc 4, partie B — data skew : mesurer le déséquilibre, puis réécrire le job hérité.

Un shuffle répartit les lignes entre partitions selon le hachage d'une clé. Si quelques
valeurs de la clé portent la plupart des lignes, une tâche reçoit presque tout le travail :
l'étape dure autant que cette tâche, quel que soit le nombre de cœurs.

Exercices B1 et B2. Tests : `uv run pytest tests/test_b4_skew.py`.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


@dataclass(frozen=True, slots=True)
class Desequilibre:
    n_partitions: int
    max: int          # lignes dans la partition la plus chargée
    mediane: float    # médiane du nombre de lignes par partition (partitions vides comprises)
    ratio: float      # max / mediane (mediane ramenée à 1 si elle vaut 0)


def desequilibre(df: DataFrame, colonnes: list[str], n_partitions: int) -> Desequilibre:
    """B1. Ce que ferait un shuffle de df sur `colonnes` en `n_partitions` partitions.

    Repartitionnez (`repartition(n, *colonnes)`), comptez les lignes par partition
    (`F.spark_partition_id()`), en comptant 0 pour une partition vide.
    Seul le petit résultat (une ligne par partition) revient au driver.
    """
    parts = df.repartition(n_partitions, *colonnes).withColumn("partition", F.spark_partition_id())
    counts = {row.partition: row["count"] for row in parts.groupBy("partition").count().collect()}
    charges = [counts.get(index, 0) for index in range(n_partitions)]
    mediane = statistics.median(charges)
    maximum = max(charges)
    return Desequilibre(n_partitions, maximum, mediane, maximum / (mediane or 1))


def synthese_departements(obs: DataFrame, stations: DataFrame) -> DataFrame:
    """B2. Même résultat que b4_legacy.synthese_departements, en DataFrame de bout en bout.

    Colonnes : departement, date, n_obs, t_moy, ecart_max, n_stations ; triées par
    departement puis date. Contraintes vérifiées par les tests :
    - aucune donnée ne passe par le driver (ni collect, ni toPandas, ni UDF Python) ;
    - le référentiel est DIFFUSÉ (broadcast) aux executors, même si la diffusion automatique
      est désactivée ;
    - la moyenne du jour de chaque station ne concentre pas une station entière dans une tâche.
    """
    jour = Window.partitionBy("ic_id", "date")
    detail = (obs.withColumn("moy_jour", F.avg("t_c").over(jour))
              .withColumn("ecart", F.abs(F.col("t_c") - F.col("moy_jour")))
              .join(F.broadcast(stations.select("ic_id", "departement")), "ic_id", "left"))
    return detail.groupBy("departement", "date").agg(
        F.count("t_c").alias("n_obs"), F.avg("t_c").alias("t_moy"),
        F.max("ecart").alias("ecart_max"), F.count_distinct("ic_id").alias("n_stations"),
    ).orderBy("departement", "date")
