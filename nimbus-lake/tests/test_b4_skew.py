"""Bloc 4, partie B : mesurer le skew, réécrire le job hérité."""

from __future__ import annotations

import ast
import inspect
import re

from nimbus_lake import b4_legacy, b4_skew
from nimbus_lake.b4_skew import desequilibre, synthese_departements
from nimbus_lake.b4_spark import plan_physique


def test_b1_desequilibre(obs) -> None:  # type: ignore[no-untyped-def]
    par_station = desequilibre(obs, ["ic_id"], 8)
    assert par_station.n_partitions == 8
    assert par_station.ratio > 5, "deux stations portent 90 % des lignes : une partition doit être énorme"
    par_jour = desequilibre(obs, ["ic_id", "date"], 8)
    assert par_jour.ratio < 3
    assert par_jour.ratio < par_station.ratio / 2


def test_b2_meme_resultat_que_le_legacy(spark, obs, stations) -> None:  # type: ignore[no-untyped-def]
    def lignes(df):  # type: ignore[no-untyped-def]
        return [(r["departement"], r["date"], r["n_obs"],
                 None if r["t_moy"] is None else round(r["t_moy"], 9),
                 None if r["ecart_max"] is None else round(r["ecart_max"], 9), r["n_stations"])
                for r in df.collect()]

    res = synthese_departements(obs, stations)
    assert res.columns == ["departement", "date", "n_obs", "t_moy", "ecart_max", "n_stations"]
    assert lignes(res) == lignes(b4_legacy.synthese_departements(spark, obs, stations))


def test_b2_rien_ne_passe_par_le_driver() -> None:
    interdits = {"collect", "toPandas", "toLocalIterator", "udf", "pandas_udf", "rdd", "take", "head"}
    texte = inspect.getsource(b4_skew.synthese_departements)
    assert "NotImplementedError" not in texte, "B2 pas encore écrit"
    arbre = ast.parse(texte)
    utilises = {n.attr for n in ast.walk(arbre) if isinstance(n, ast.Attribute)} | \
               {n.id for n in ast.walk(arbre) if isinstance(n, ast.Name)}
    assert not (utilises & interdits), f"interdit dans synthese_departements : {utilises & interdits}"


def test_b2_referentiel_diffuse_meme_sans_diffusion_automatique(reglages_spark, obs, stations) -> None:  # type: ignore[no-untyped-def]
    reglages_spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    plan = plan_physique(synthese_departements(obs, stations))
    assert "BroadcastHashJoin" in plan
    assert "SortMergeJoin" not in plan


def test_b2_la_fenetre_ne_regroupe_pas_une_station_entiere(obs, stations) -> None:  # type: ignore[no-untyped-def]
    plan = plan_physique(synthese_departements(obs, stations))
    assert not re.search(r"Exchange hashpartitioning\(ic_id#\d+, \d+\)", plan), (
        "un shuffle sur ic_id seul envoie toute une station rapide dans une seule tâche")

