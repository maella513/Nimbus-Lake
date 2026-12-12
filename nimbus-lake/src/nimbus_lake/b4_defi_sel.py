"""Bloc 4, défi ★★★ — saler une jointure déséquilibrée (salting).

Situation : joindre les observations (très déséquilibrées sur ic_id) à une table trop
grosse pour être diffusée, sur la clé ic_id. Le shuffle des deux côtés envoie toutes les
lignes d'une station rapide dans la même tâche.

Technique : ajouter un « sel » à la clé.
- côté grand (déséquilibré) : sel = un entier dans [0, n_sel), réparti sur les lignes
  (déterministe : dérivé d'un hachage des colonnes, pas d'un tirage aléatoire) ;
- côté petit : chaque ligne est répliquée n_sel fois, une par valeur du sel ;
- jointure sur (cle, sel), puis on retire la colonne sel.
Le résultat est identique à la jointure simple ; une station rapide est répartie sur n_sel tâches.

Tests : `uv run pytest tests/test_b4_defi_sel.py` (sautés tant que le défi n'est pas commencé).
Pas de F.broadcast ici : l'hypothèse est que le petit côté ne tient pas en mémoire.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def saler_grand(grand: DataFrame, n_sel: int) -> DataFrame:
    """D1. Ajoute la colonne entière `sel` dans [0, n_sel), dérivée d'un hachage de toutes les colonnes."""
    return grand.withColumn("sel", F.pmod(F.hash(*grand.columns), F.lit(n_sel)))


def repliquer_petit(petit: DataFrame, n_sel: int) -> DataFrame:
    """D2. Chaque ligne de `petit`, n_sel fois, avec la colonne `sel` de 0 à n_sel - 1."""
    return petit.withColumn("sel", F.explode(F.sequence(F.lit(0), F.lit(n_sel - 1))))


def jointure_salee(grand: DataFrame, petit: DataFrame, cle: str, n_sel: int) -> DataFrame:
    """D3. `grand.join(petit, cle)` (jointure interne), salée ; mêmes colonnes que la jointure simple."""
    if n_sel < 1:
        raise ValueError("n_sel doit être positif")
    return saler_grand(grand, n_sel).join(repliquer_petit(petit, n_sel), [cle, "sel"]).drop("sel")
