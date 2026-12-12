"""Bloc 4, partie A — anatomie d'un job Spark : session, paresse, plan physique, shuffle.

Spark tourne ici en mode local : le driver et les executors sont des threads d'une même JVM,
`local[4]` = 4 cœurs. Le modèle d'exécution est pourtant celui d'un cluster :
- un DataFrame est un plan, rien n'est calculé avant une ACTION (count, write, collect...) ;
- une action lance un JOB, découpé en ÉTAPES (stages) aux frontières de SHUFFLE (Exchange) ;
- une étape = une TÂCHE par partition, exécutées en parallèle sur les cœurs.

Exercices A1 à A4. Tests : `uv run pytest tests/test_b4_spark.py`.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def session(coeurs: int = 4, partitions_shuffle: int = 8, aqe: bool = True) -> SparkSession:
    """A1. Session locale nommée "nimbus" sur `coeurs` cœurs (`local[n]`).

    Réglages : `spark.sql.shuffle.partitions` = partitions_shuffle, `spark.sql.adaptive.enabled`
    = aqe ("true"/"false"), `spark.sql.session.timeZone` = "UTC", `spark.ui.showConsoleProgress`
    = "false". Utilisez getOrCreate :
    si une session existe déjà, les réglages SQL lui sont appliqués.
    """
    return (SparkSession.builder.master(f"local[{coeurs}]").appName("nimbus")
            .config("spark.sql.shuffle.partitions", str(partitions_shuffle))
            .config("spark.sql.adaptive.enabled", str(aqe).lower())
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def lire(spark: SparkSession, chemin: str | Path) -> DataFrame:
    """Fourni. Lit un fichier ou un dossier Parquet (partitioning hive compris)."""
    return spark.read.parquet(str(chemin))


def plan_physique(df: DataFrame) -> str:
    """Fourni. Le plan physique de df, tel que Spark l'exécuterait (sans rien exécuter)."""
    return str(df._jdf.queryExecution().executedPlan().toString())


def jobs_lances(spark: SparkSession, action: Callable[[], object]) -> int:
    """Fourni. Nombre de jobs Spark lancés pendant `action()`."""
    groupe = f"mesure-{uuid.uuid4().hex}"
    sc = spark.sparkContext
    sc.setJobGroup(groupe, groupe)
    try:
        action()
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)  # type: ignore[arg-type]
    return len(sc.statusTracker().getJobIdsForGroup(groupe))


def journalier(obs: DataFrame) -> DataFrame:
    """A2. Agrégat journalier des observations (SCHEMA_OBS : ic_id, ts, date, t_c).

    Une ligne par (ic_id, date) : tn = min(t_c), tx = max(t_c), n_obs = nombre de t_c non nuls.
    Colonnes dans cet ordre : ic_id, date, tn, tx, n_obs. Aucune action : cette fonction ne
    doit lancer aucun job (le test le vérifie avec `jobs_lances`).
    """
    return obs.groupBy("ic_id", "date").agg(
        F.min("t_c").alias("tn"), F.max("t_c").alias("tx"), F.count("t_c").alias("n_obs"))


def nb_echanges(df: DataFrame) -> int:
    """A3. Nombre de shuffles du plan physique : les nœuds « Exchange », hors « BroadcastExchange »
    (une diffusion n'est pas un shuffle). Indice : plan_physique et une expression régulière."""
    return len(re.findall(r"\bExchange\b", plan_physique(df)))


def gold_mensuel(journalier: DataFrame) -> DataFrame:
    """A4. Le contrat gold_mensuel du bloc 2 (b2_duckdb.gold_mensuel), en DataFrame Spark.

    Entrée : SCHEMA_JOURNALIER (ic_id, date, tn, tx, rr). Sortie, triée par mois puis ic_id :
    ic_id, mois (premier jour du mois), tnm, txm, tmm, rr, tnn, tnn_date, txx, txx_date,
    nb_jours_gel, n_jours. Mêmes règles qu'au bloc 2 : nulls ignorés, tmm sur les jours où tn
    et tx existent, rr null si aucune valeur, égalités départagées par la date la PLUS ANCIENNE.

    Piège : `min_by` ne départage pas les égalités. Indice : le min d'un struct compare ses
    champs dans l'ordre, et ignore les structs nuls.
    """
    date = F.col("date")
    tn = F.col("tn")
    tx = F.col("tx")
    min_jour = F.min(F.when(tn.isNotNull(), F.struct(tn, date)))
    max_jour = F.min(F.when(tx.isNotNull(), F.struct((-tx).alias("neg_tx"), date)))
    return (journalier.withColumn("mois", F.trunc(date, "month")).groupBy("ic_id", "mois").agg(
        F.avg(tn).alias("tnm"), F.avg(tx).alias("txm"), F.avg((tn + tx) / 2).alias("tmm"),
        F.sum("rr").alias("rr"), F.min(tn).alias("tnn"), min_jour["date"].alias("tnn_date"),
        F.max(tx).alias("txx"), max_jour["date"].alias("txx_date"),
        F.count(F.when(tn < 0, 1)).alias("nb_jours_gel"), F.count(F.lit(1)).alias("n_jours"),
    ).orderBy("mois", "ic_id"))
