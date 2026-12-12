"""Bloc 4, partie A : session, paresse, shuffles, gold_mensuel en Spark."""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F

from nimbus_lake.b4_spark import gold_mensuel, jobs_lances, journalier, nb_echanges, session


def test_a1_session(reglages_spark) -> None:  # type: ignore[no-untyped-def]
    s = session(coeurs=2, partitions_shuffle=5, aqe=False)
    assert s.conf.get("spark.sql.shuffle.partitions") == "5"
    assert s.conf.get("spark.sql.adaptive.enabled") == "false"
    assert s.conf.get("spark.sql.session.timeZone") == "UTC"
    assert s.sparkContext.master.startswith("local")


def test_a2_journalier_paresseux_et_juste(spark, obs, hf_parquet: Path) -> None:  # type: ignore[no-untyped-def]
    assert jobs_lances(spark, lambda: journalier(obs)) == 0, "journalier ne doit lancer aucun job"
    res = journalier(obs)
    assert res.columns == ["ic_id", "date", "tn", "tx", "n_obs"]
    obtenu = {(r["ic_id"], r["date"]): (r["tn"], r["tx"], r["n_obs"]) for r in res.collect()}
    t = pq.read_table(hf_parquet / "obs.parquet")
    ref = t.group_by(["ic_id", "date"]).aggregate([("t_c", "min"), ("t_c", "max"), ("t_c", "count")])
    attendu = {(r["ic_id"], r["date"]): (r["t_c_min"], r["t_c_max"], r["t_c_count"]) for r in ref.to_pylist()}
    assert obtenu == attendu
    assert jobs_lances(spark, lambda: res.count()) >= 1


def test_a3_nombre_de_shuffles(obs, stations) -> None:  # type: ignore[no-untyped-def]
    assert nb_echanges(obs.filter(F.col("t_c") > 30)) == 0
    assert nb_echanges(journalier(obs)) == 1
    assert nb_echanges(journalier(obs).groupBy("ic_id").count()) == 2
    assert nb_echanges(obs.join(F.broadcast(stations), "ic_id")) == 0      # une diffusion n'est pas un shuffle


def _reference_mensuelle(lignes: list[dict[str, Any]]) -> dict[tuple[str, date], dict[str, Any]]:
    """Référence naïve du contrat gold_mensuel, en Python pur."""
    groupes: dict[tuple[str, date], list[dict[str, Any]]] = defaultdict(list)
    for r in lignes:
        groupes[(r["ic_id"], r["date"].replace(day=1))].append(r)

    def moy(v: list[float]) -> float | None:
        return sum(v) / len(v) if v else None

    sortie = {}
    for cle, rs in groupes.items():
        tns = [(r["tn"], r["date"]) for r in rs if r["tn"] is not None]
        txs = [(-r["tx"], r["date"]) for r in rs if r["tx"] is not None]
        rrs = [r["rr"] for r in rs if r["rr"] is not None]
        f, c = min(tns, default=None), min(txs, default=None)
        sortie[cle] = {
            "tnm": moy([r["tn"] for r in rs if r["tn"] is not None]),
            "txm": moy([r["tx"] for r in rs if r["tx"] is not None]),
            "tmm": moy([(r["tn"] + r["tx"]) / 2 for r in rs if r["tn"] is not None and r["tx"] is not None]),
            "rr": sum(rrs) if rrs else None,
            "tnn": None if f is None else f[0], "tnn_date": None if f is None else f[1],
            "txx": None if c is None else -c[0], "txx_date": None if c is None else c[1],
            "nb_jours_gel": sum(1 for r in rs if r["tn"] is not None and r["tn"] < 0),
            "n_jours": len(rs),
        }
    return sortie


def test_a4_gold_mensuel_respecte_le_contrat(spark, tmp_path: Path) -> None:  # type: ignore[no-untyped-def]
    from nimbus_lake.donnees import journalier_synthetique

    t = journalier_synthetique(graine=3, n_stations=6, n_annees=2, taux_trous=0.03)
    # des égalités et des mois sans tx, pour vérifier le départage et les nulls
    t = t.set_column(3, "tx", pc.if_else(pc.equal(t["ic_id"], "ST0002"), None, t["tx"]))
    pq.write_table(t, tmp_path / "j.parquet")
    res = gold_mensuel(spark.read.parquet(str(tmp_path / "j.parquet")))
    assert res.columns == ["ic_id", "mois", "tnm", "txm", "tmm", "rr", "tnn", "tnn_date", "txx", "txx_date",
                           "nb_jours_gel", "n_jours"]
    lignes = res.collect()
    assert [(r["mois"], r["ic_id"]) for r in lignes] == sorted((r["mois"], r["ic_id"]) for r in lignes)
    attendu = _reference_mensuelle(t.to_pylist())
    assert len(lignes) == len(attendu)
    for r in lignes:
        a = attendu[(r["ic_id"], r["mois"])]
        for k, v in a.items():
            if isinstance(v, float):
                assert r[k] == pytest.approx(v), (r["ic_id"], r["mois"], k)
            else:
                assert r[k] == v, (r["ic_id"], r["mois"], k)
