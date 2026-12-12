"""Bloc 4, partie C — compter les jobs, étapes et tâches ; régler le nombre de partitions de shuffle.

`spark.sql.shuffle.partitions` fixe le nombre de partitions APRÈS un shuffle (200 par défaut),
donc le nombre de tâches des étapes qui suivent. Trop peu : des tâches énormes, qui débordent ;
trop : des milliers de tâches minuscules, dont le coût fixe domine. L'Adaptive Query Execution
(AQE) regroupe à l'exécution les petites partitions de shuffle (coalescing).

Exercices C1 et C2. Tests : `uv run pytest tests/test_b4_mesures.py`.
Banc d'essai : `uv run python -m nimbus_lake.b4_mesures data/haute_frequence_200`.
"""

from __future__ import annotations

import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True, slots=True)
class Mesure:
    n_jobs: int
    n_etapes: int     # étapes de tous les jobs (une étape sautée, déjà calculée, compte quand même)
    n_taches: int     # somme des tâches de ces étapes
    duree_s: float


def mesurer(spark: SparkSession, df: DataFrame) -> Mesure:
    """C1. Exécute df en entier sans rien écrire (`df.write.format("noop").mode("overwrite").save()`)
    et compte ce que Spark a lancé.

    Méthode : `sc.setJobGroup(groupe, ...)` avec un groupe unique avant l'action, puis
    `sc.statusTracker()` : getJobIdsForGroup, getJobInfo(id).stageIds, getStageInfo(id).numTasks.
    Rétablissez le groupe ensuite (`sc.setLocalProperty("spark.jobGroup.id", None)`).
    """
    sc = spark.sparkContext
    groupe = f"mesure-{uuid.uuid4().hex}"
    keys = ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    avant = {key: sc.getLocalProperty(key) for key in keys}
    sc.setJobGroup(groupe, groupe)
    debut = time.perf_counter()
    try:
        df.write.format("noop").mode("overwrite").save()
    finally:
        for key, valeur in avant.items():
            sc.setLocalProperty(key, valeur)  # type: ignore[arg-type]
    duree = time.perf_counter() - debut
    tracker = sc.statusTracker()
    jobs = tracker.getJobIdsForGroup(groupe)
    etapes = {stage for job in jobs if (info := tracker.getJobInfo(job)) is not None
              for stage in info.stageIds}
    taches = sum(stage_info.numTasks for stage in etapes if (stage_info := tracker.getStageInfo(stage)) is not None)
    return Mesure(len(jobs), len(etapes), taches, duree)


def taches_selon_partitions(spark: SparkSession, fabrique: Callable[[], DataFrame], valeurs: list[int],
                            aqe: bool) -> dict[int, int]:
    """C2. Pour chaque valeur de `spark.sql.shuffle.partitions`, le nombre de tâches lancées par
    `mesurer(spark, fabrique())`, AQE activée ou non. Rétablit les deux réglages à la fin.

    `fabrique` construit le DataFrame APRÈS le réglage : le nombre de partitions est figé
    quand le plan est construit.
    """
    partitions = "spark.sql.shuffle.partitions"
    adaptive = "spark.sql.adaptive.enabled"
    avant = {key: spark.conf.get(key) for key in (partitions, adaptive)}
    try:
        spark.conf.set(adaptive, str(aqe).lower())
        resultats = {}
        for valeur in valeurs:
            spark.conf.set(partitions, str(valeur))
            resultats[valeur] = mesurer(spark, fabrique()).n_taches
        return resultats
    finally:
        for key, ancien in avant.items():
            if ancien is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, ancien)


def main() -> None:  # pragma: no cover - coquille impérative
    """Fourni. Banc d'essai sur data/haute_frequence_N (voir `donnees --haute-frequence`)."""
    from pathlib import Path

    from nimbus_lake import b4_legacy
    from nimbus_lake.b4_skew import desequilibre, synthese_departements
    from nimbus_lake.b4_spark import lire, session

    racine = Path(sys.argv[1] if len(sys.argv) > 1 else "data/haute_frequence_200")
    spark = session(coeurs=4, partitions_shuffle=8)
    obs, stations = lire(spark, racine / "obs.parquet"), lire(spark, racine / "stations.parquet")
    def n(x: float) -> str:
        return f"{x:,.0f}".replace(",", " ")

    print(f"{n(obs.count())} observations, {stations.count()} stations")
    for cols in (["ic_id"], ["ic_id", "date"]):
        d = desequilibre(obs, cols, 8)
        print(f"shuffle sur {' + '.join(cols):<13}: max {n(d.max):>9} lignes, médiane {n(d.mediane):>9}, "
              f"ratio {d.ratio:.1f}")
    mesurer(spark, synthese_departements(obs, stations))            # échauffement de la JVM, non compté
    m = mesurer(spark, synthese_departements(obs, stations))
    print(f"nouveau : {m.duree_s:6.1f} s ({m.n_jobs} jobs, {m.n_etapes} étapes, {m.n_taches} tâches)")
    debut = time.perf_counter()
    mesurer(spark, b4_legacy.synthese_departements(spark, obs, stations))  # type: ignore[no-untyped-call]
    print(f"legacy  : {time.perf_counter() - debut:6.1f} s (collect et calcul Python sur le driver compris)")

    def fabrique() -> DataFrame:
        return synthese_departements(obs, stations)

    valeurs = [8, 200, 2000]
    for aqe in (False, True):
        for v, nt in taches_selon_partitions(spark, fabrique, valeurs, aqe).items():
            spark.conf.set("spark.sql.shuffle.partitions", str(v))
            spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
            duree = mesurer(spark, fabrique()).duree_s
            print(f"AQE {'oui' if aqe else 'non'}, shuffle.partitions = {v:>4} : {nt:>5} tâches, {duree:5.1f} s")
    spark.stop()


if __name__ == "__main__":  # pragma: no cover
    main()
