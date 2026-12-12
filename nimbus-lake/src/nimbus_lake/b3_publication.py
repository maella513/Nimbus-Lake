"""Bloc 3, partie B — publier le Gold sur une table Iceberg, atomiquement.

Spécification :
- une livraison (SCHEMA_LIVRAISON) peut contenir plusieurs versions d'une même ligne
  (même ic_id et même date) : celle de plus grand `recu_a` fait foi ;
- la publication insère les lignes nouvelles et remplace les lignes existantes (upsert sur
  la clé (ic_id, date)) ;
- elle est ATOMIQUE : soit toute la livraison est visible, soit rien. Le paramètre `panne`
  simule une coupure : appelez-le après avoir préparé l'écriture et AVANT de la valider ;
  s'il lève une exception, la table doit rester exactement dans son état précédent ;
- publier deux fois la même livraison ne change pas les données (idempotence) ;
- on peut annuler une publication erronée en revenant au snapshot précédent.

Critères de réussite (tests/test_b3_publication.py) : contenu final identique à une
référence naïve après 30 livraisons ; table inchangée après une panne ; le legacy, lui,
perd des mois avec la même panne.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass

import duckdb
import pyarrow as pa
from pyiceberg.table import Table

from nimbus_lake.b3_iceberg import SCHEMA_ARROW


def _rien() -> None:
    return None


def dedoublonner(livraison: pa.Table) -> pa.Table:
    """B1. Une ligne par (ic_id, date) : la version de plus grand `recu_a`.

    Résultat au SCHEMA_ARROW (sans `recu_a`), trié par (ic_id, date). DuckDB et QUALIFY
    conviennent bien (la table Arrow se lit directement par son nom de variable).
    """
    with duckdb.connect() as con:
        con.register("livraison", livraison)
        return con.sql("""
            SELECT ic_id, date, tn, tx, rr FROM livraison
            QUALIFY row_number() OVER (PARTITION BY ic_id, date ORDER BY recu_a DESC) = 1
            ORDER BY ic_id, date
        """).to_arrow_table().cast(SCHEMA_ARROW)


@dataclass(frozen=True, slots=True)
class Publication:
    snapshot_avant: int | None
    snapshot_apres: int | None
    lignes_inserees: int
    lignes_mises_a_jour: int


def publier(table: Table, livraison: pa.Table, panne: Callable[[], None] = _rien) -> Publication:
    """B2. Upsert de la livraison dédoublonnée sur la clé (ic_id, date), dans UNE transaction.

    Ouvrez `table.transaction()`, faites l'upsert dedans, appelez `panne()`, puis laissez la
    transaction se valider en sortie du bloc `with`.
    """
    avant = table.current_snapshot()
    with table.transaction() as transaction:
        result = transaction.upsert(dedoublonner(livraison), join_cols=["ic_id", "date"])
        panne()
    apres = table.current_snapshot()
    return Publication(avant.snapshot_id if avant else None, apres.snapshot_id if apres else None,
                       result.rows_inserted, result.rows_updated)


def publier_tout(table: Table, lots: Iterable[pa.Table]) -> list[Publication]:
    """Fourni. Publie les livraisons dans l'ordre."""
    return [publier(table, lot) for lot in lots]


def annuler(table: Table, snapshot_id: int) -> None:
    """B3. Revenir à `snapshot_id` (rollback) : le snapshot courant de la branche main redevient
    `snapshot_id`. Les snapshots plus récents restent dans l'historique."""
    table.manage_snapshots().rollback_to_snapshot(snapshot_id).commit()


def publier_avec_audit(table: Table, livraison: pa.Table, controle: Callable[[pa.Table], bool]) -> bool:
    """Bonus. Write-Audit-Publish avec une branche.

    1. créer la branche "audit" sur le snapshot courant ;
    2. y publier la livraison (upsert sur la branche, `main` ne bouge pas) ;
    3. lire la branche et appliquer `controle` à son contenu ;
    4. si le contrôle passe, faire pointer `main` sur le snapshot de la branche ; sinon `main`
       reste inchangé ;
    5. supprimer la branche dans les deux cas. Renvoie le résultat du contrôle.
    Suppose une table qui a déjà au moins un snapshot.
    """
    from uuid import uuid4

    courant = table.current_snapshot()
    if courant is None:
        raise ValueError("La table doit avoir un snapshot initial")
    branche = f"audit-{uuid4().hex}"
    table.manage_snapshots().create_branch(courant.snapshot_id, branche).commit()
    try:
        table.upsert(dedoublonner(livraison), join_cols=["ic_id", "date"], branch=branche)
        snapshot = table.refs()[branche].snapshot_id
        valide = controle(table.scan(snapshot_id=snapshot).to_arrow())
        if valide:
            if table.current_snapshot() != courant:
                raise RuntimeError("La table a évolué pendant l’audit")
            table.manage_snapshots().set_current_snapshot(ref_name=branche).commit()
        return valide
    finally:
        table.manage_snapshots().remove_branch(branche).commit()
