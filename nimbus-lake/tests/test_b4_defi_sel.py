"""Bloc 4, défi : jointure salée."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from nimbus_lake.b4_defi_sel import jointure_salee, repliquer_petit, saler_grand
from nimbus_lake.b4_skew import desequilibre
from nimbus_lake.b4_spark import plan_physique


@pytest.fixture()
def etalonnages(stations):  # type: ignore[no-untyped-def]
    """Un « grand » côté : un coefficient d'étalonnage par station (on fait comme s'il ne tenait pas en mémoire)."""
    return stations.select("ic_id", (F.col("altitude") / 1000).alias("coef"))


@pytest.fixture(autouse=True)
def _defi_commence(obs) -> None:  # type: ignore[no-untyped-def]
    try:
        saler_grand(obs, 2)
    except NotImplementedError:
        pytest.skip("défi non commencé")


def test_d1_sel_dans_l_intervalle_et_deterministe(obs) -> None:  # type: ignore[no-untyped-def]
    sale = saler_grand(obs, 16)
    bornes = sale.agg(F.min("sel"), F.max("sel")).first()
    assert bornes is not None and bornes[0] == 0 and bornes[1] == 15
    a = sorted(r["sel"] for r in saler_grand(obs, 16).limit(50).collect())
    b = sorted(r["sel"] for r in saler_grand(obs, 16).limit(50).collect())
    assert a == b


def test_d2_replication(etalonnages) -> None:  # type: ignore[no-untyped-def]
    r = repliquer_petit(etalonnages, 8)
    assert r.count() == 8 * etalonnages.count()
    assert {x["sel"] for x in r.select("sel").distinct().collect()} == set(range(8))


def test_d3_meme_resultat_et_mieux_reparti(reglages_spark, obs, etalonnages) -> None:  # type: ignore[no-untyped-def]
    reglages_spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    simple = obs.join(etalonnages, "ic_id")
    salee = jointure_salee(obs, etalonnages, "ic_id", 16)
    assert sorted(salee.columns) == sorted(simple.columns)
    assert "BroadcastHashJoin" not in plan_physique(salee)
    assert salee.exceptAll(simple).count() == 0 and simple.exceptAll(salee).count() == 0
    avant = desequilibre(obs, ["ic_id"], 8)
    apres = desequilibre(saler_grand(obs, 16), ["ic_id", "sel"], 8)
    assert apres.max < avant.max / 2
