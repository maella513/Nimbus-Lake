"""Bloc 4, partie C : jobs, étapes, tâches, partitions de shuffle et AQE."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from nimbus_lake.b4_mesures import mesurer, taches_selon_partitions


def journalier(obs: DataFrame) -> DataFrame:
    """Un agrégat à un shuffle, indépendant de votre partie A."""
    return obs.groupBy("ic_id", "date").agg(F.min("t_c").alias("tn"))


def test_c1_mesurer(reglages_spark, obs) -> None:  # type: ignore[no-untyped-def]
    reglages_spark.conf.set("spark.sql.adaptive.enabled", "false")
    reglages_spark.conf.set("spark.sql.shuffle.partitions", "6")
    m = mesurer(reglages_spark, journalier(obs))
    assert m.n_jobs >= 1
    assert m.n_etapes >= 2, "un shuffle sépare au moins deux étapes"
    assert m.n_taches >= 6 + 1, "l'étape après le shuffle a une tâche par partition de shuffle"
    assert m.duree_s > 0
    assert reglages_spark.sparkContext.getLocalProperty("spark.jobGroup.id") is None


def test_c2_une_tache_par_partition_de_shuffle(reglages_spark, obs) -> None:  # type: ignore[no-untyped-def]
    reglages_spark.conf.set("spark.sql.shuffle.partitions", "3")
    sans_aqe = taches_selon_partitions(reglages_spark, lambda: journalier(obs), [4, 40], aqe=False)
    assert sans_aqe[40] - sans_aqe[4] >= 36
    assert reglages_spark.conf.get("spark.sql.shuffle.partitions") == "3"      # réglage rétabli


def test_c2_aqe_regroupe_les_petites_partitions(reglages_spark, obs) -> None:  # type: ignore[no-untyped-def]
    sans = taches_selon_partitions(reglages_spark, lambda: journalier(obs), [200], aqe=False)
    avec = taches_selon_partitions(reglages_spark, lambda: journalier(obs), [200], aqe=True)
    assert avec[200] < sans[200]
