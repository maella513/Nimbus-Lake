"""Bloc 1, défi ★★★ — lire le footer Parquet à la main.

Facultatif. Aucun import de pyarrow, duckdb, polars ou fastparquet dans ce module :
seulement la bibliothèque standard. Les tests le vérifient, ainsi que le nombre
d'octets lus (vous ne devez lire que la fin du fichier).

Structure d'un fichier Parquet :

    "PAR1" | données des row groups ... | footer (FileMetaData) | longueur du footer (4 octets LE) | "PAR1"

Le footer est une structure Thrift sérialisée en « compact protocol » :
- en-tête de champ : un octet. 4 bits de poids fort = écart avec l'identifiant de
  champ précédent (si 0, l'identifiant suit en varint zigzag sur 16 bits), 4 bits de
  poids faible = type ;
- types : 0 STOP, 1 TRUE, 2 FALSE, 3 i8, 4 i16, 5 i32, 6 i64, 7 double, 8 binary,
  9 list, 10 set, 11 map, 12 struct ;
- entiers : varint (7 bits par octet, bit 8 = « suite ») puis zigzag ((n >> 1) ^ -(n & 1)) ;
- binary : longueur en varint puis les octets ;
- list/set : un octet, taille sur 4 bits de poids fort (15 = la taille suit en varint),
  type des éléments sur 4 bits de poids faible ; dans une liste, un booléen tient sur un octet ;
- map : taille en varint ; si elle est non nulle, un octet (type clé << 4 | type valeur) ;
- double : 8 octets little-endian.

Champs utiles (parquet.thrift) :
- FileMetaData : 2 schema (list<SchemaElement>), 3 num_rows (i64), 4 row_groups (list<RowGroup>)
- SchemaElement : 4 name (string), 5 num_children (i32)
- RowGroup : 1 columns (list<ColumnChunk>), 3 num_rows (i64)
- ColumnChunk : 3 meta_data (ColumnMetaData)
- ColumnMetaData : 3 path_in_schema (list<string>), 12 statistics (Statistics)
- Statistics : 3 null_count (i64), 5 max_value (binary), 6 min_value (binary)

Un int64 ou un timestamp est stocké en min_value/max_value sur 8 octets little-endian signés.

Référence : https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from collections.abc import Iterator
from typing import BinaryIO, cast

Valeur = int | float | bool | bytes | list["Valeur"] | dict[int, "Valeur"]


@dataclass(frozen=True, slots=True)
class StatsColonne:
    min_value: bytes | None
    max_value: bytes | None
    null_count: int | None


@dataclass(frozen=True, slots=True)
class RowGroupMeta:
    num_rows: int
    colonnes: dict[str, StatsColonne]


@dataclass(frozen=True, slots=True)
class MetaParquet:
    num_rows: int
    colonnes: tuple[str, ...]        # colonnes feuilles, sans la racine du schéma
    row_groups: tuple[RowGroupMeta, ...]


def lire_octets_footer(f: BinaryIO) -> bytes:
    """D1. Renvoie les octets du footer (FileMetaData), sans lire le reste du fichier.

    Vérifier la signature « PAR1 » finale ; lever ValueError sinon.
    """
    f.seek(-8, 2)
    fin = f.tell()
    longueur, signature = struct.unpack("<I4s", f.read(8))
    if signature != b"PAR1" or longueur > fin:
        raise ValueError("Footer Parquet invalide")
    f.seek(fin - longueur)
    return f.read(longueur)


class LecteurCompact:
    """D2. Décodeur générique du Thrift compact protocol.

    `lire_struct()` renvoie un dict {identifiant de champ: valeur} ; les sous-structures
    sont des dict, les listes des list. Les champs inconnus sont décodés aussi (on ne
    peut pas sauter un champ sans le décoder).
    """

    def __init__(self, octets: bytes) -> None:
        self.octets = octets
        self.pos = 0

    def _lire(self, taille: int) -> bytes:
        fin = self.pos + taille
        if taille < 0 or fin > len(self.octets):
            raise ValueError("Valeur Thrift tronquée")
        resultat = self.octets[self.pos:fin]
        self.pos = fin
        return resultat

    def _varint(self) -> int:
        valeur = 0
        for decalage in range(0, 70, 7):
            octet = self._lire(1)[0]
            valeur |= (octet & 127) << decalage
            if octet < 128:
                return valeur
        raise ValueError("Varint Thrift trop long")

    def _entier(self) -> int:
        valeur = self._varint()
        return (valeur >> 1) ^ -(valeur & 1)

    def _valeur(self, genre: int, collection: bool = False) -> Valeur:
        match genre:
            case 1 | 2:
                return self._lire(1)[0] == 1 if collection else genre == 1
            case 3:
                return int.from_bytes(self._lire(1), signed=True)
            case 4 | 5 | 6:
                return self._entier()
            case 7:
                return float(struct.unpack("<d", self._lire(8))[0])
            case 8:
                return self._lire(self._varint())
            case 9 | 10:
                entete = self._lire(1)[0]
                taille = entete >> 4
                if taille == 15:
                    taille = self._varint()
                return [self._valeur(entete & 15, collection=True) for _ in range(taille)]
            case 11:
                taille = self._varint()
                if not taille:
                    return []
                entete = self._lire(1)[0]
                return [[self._valeur(entete >> 4, True), self._valeur(entete & 15, True)]
                        for _ in range(taille)]
            case 12:
                return self.lire_struct()
            case _:
                raise ValueError(f"Type Thrift inconnu : {genre}")

    def lire_struct(self) -> dict[int, Valeur]:
        champs: dict[int, Valeur] = {}
        champ = 0
        while entete := self._lire(1)[0]:
            delta, genre = entete >> 4, entete & 15
            champ = champ + delta if delta else self._entier()
            champs[champ] = self._valeur(genre)
        return champs


def lire_footer(f: BinaryIO) -> MetaParquet:
    """D3. Footer -> MetaParquet. Les colonnes sont nommées par leur path_in_schema joint par « . »."""
    champs = LecteurCompact(lire_octets_footer(f)).lire_struct()
    groupes: list[RowGroupMeta] = []
    for groupe in cast(list[dict[int, Valeur]], champs[4]):
        colonnes: dict[str, StatsColonne] = {}
        for colonne in cast(list[dict[int, Valeur]], groupe[1]):
            meta = cast(dict[int, Valeur] | None, colonne.get(3))
            if meta is None:
                continue
            nom = ".".join(partie.decode("utf-8") for partie in cast(list[bytes], meta[3]))
            stats = cast(dict[int, Valeur], meta.get(12, {}))
            colonnes[nom] = StatsColonne(
            cast(bytes | None, stats.get(6, stats.get(2))),
            cast(bytes | None, stats.get(5, stats.get(1))),
            cast(int | None, stats.get(3)),
        )
        groupes.append(RowGroupMeta(cast(int, groupe[3]), colonnes))

    schema = iter(cast(list[dict[int, Valeur]], champs[2]))

    def feuilles(element: dict[int, Valeur], prefixe: tuple[str, ...] = ()) -> Iterator[str]:
        nom = cast(bytes, element[4]).decode("utf-8")
        chemin = (*prefixe, nom)
        if not element.get(5):
            yield ".".join(chemin)
        else:
            for _ in range(cast(int, element[5])):
                yield from feuilles(next(schema), chemin)

    racine = next(schema)
    noms = tuple(nom for _ in range(cast(int, racine.get(5, 0))) for nom in feuilles(next(schema)))
    return MetaParquet(cast(int, champs[3]), noms, tuple(groupes))


def row_groups_a_lire(meta: MetaParquet, colonne: str, bas: int, haut: int) -> list[int]:
    """D4. Row groups qui peuvent contenir une valeur int64 dans [bas, haut].

    Un row group sans statistiques doit être lu (on ne peut pas l'exclure).
    """
    resultat = []
    for index, groupe in enumerate(meta.row_groups):
        stats = groupe.colonnes.get(colonne)
        if stats is None or stats.min_value is None or stats.max_value is None:
            resultat.append(index)
            continue
        minimum = int.from_bytes(stats.min_value, "little", signed=True)
        maximum = int.from_bytes(stats.max_value, "little", signed=True)
        if minimum <= haut and maximum >= bas:
            resultat.append(index)
    return resultat
