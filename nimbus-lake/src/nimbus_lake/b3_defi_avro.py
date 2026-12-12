"""Bloc 3, défi ★★★ — le time travel à la main : de metadata.json aux fichiers de données.

Facultatif. Seulement la bibliothèque standard (json, zlib, struct...) : pas de pyiceberg,
fastavro, avro ni pyarrow dans ce module. Les tests le vérifient.

Chemin à suivre pour un snapshot :
1. metadata.json (JSON) : la liste "snapshots", chacun avec "snapshot-id" et "manifest-list" ;
   "current-snapshot-id" donne le snapshot courant ;
2. la manifest list (fichier Avro) : un enregistrement par manifest, champ "manifest_path" ;
3. chaque manifest (fichier Avro) : un enregistrement par fichier de données, avec "status"
   (0 EXISTING, 1 ADDED, 2 DELETED) et "data_file" -> "file_path".
Les fichiers du snapshot = ceux dont le status n'est pas DELETED.

Format Avro « object container file » :
- "Obj\\x01", puis une map de métadonnées (bytes) : "avro.schema" (JSON) et "avro.codec"
  ("null" ou "deflate"), puis 16 octets de synchronisation ;
- puis des blocs : nombre d'objets (long), taille en octets (long), données (compressées en
  deflate brut si codec = deflate : zlib.decompress(données, -15)), 16 octets de synchro ;
- long et int : varint zigzag ; string et bytes : longueur (long) puis octets ;
  boolean : un octet ; float/double : 4/8 octets little-endian ; fixed : taille du schéma ;
- record : ses champs dans l'ordre ; union : index (long) de la branche, puis la valeur ;
- array et map : des blocs « nombre (long), éléments », terminés par un nombre 0 ; un nombre
  négatif est suivi de la taille du bloc en octets (à lire puis ignorer) ; map : clés string.

Référence : https://avro.apache.org/docs/1.11.1/specification/
"""

from __future__ import annotations

import json
import struct
import zlib
from pathlib import Path
from typing import Any


def _chemin(uri: str) -> Path:
    return Path(uri.removeprefix("file://"))


class LecteurAvro:
    """D1. Décodeur Avro minimal sur un tampon d'octets."""

    def __init__(self, octets: bytes) -> None:
        self.octets = octets
        self.pos = 0

    def lire(self, taille: int) -> bytes:
        fin = self.pos + taille
        if taille < 0 or fin > len(self.octets):
            raise ValueError("Valeur Avro tronquée")
        octets = self.octets[self.pos:fin]
        self.pos = fin
        return octets

    def entier(self) -> int:
        valeur = 0
        for decalage in range(0, 70, 7):
            octet = self.lire(1)[0]
            valeur |= (octet & 127) << decalage
            if octet < 128:
                return (valeur >> 1) ^ -(valeur & 1)
        raise ValueError("Varint Avro trop long")

    def decoder(self, schema: Any, noms: dict[str, Any] | None = None) -> Any:
        if noms is None:
            noms = {}
        if isinstance(schema, list):
            branche = self.entier()
            if not 0 <= branche < len(schema):
                raise ValueError("Branche Avro invalide")
            return self.decoder(schema[branche], noms)
        genre = schema["type"] if isinstance(schema, dict) else schema
        match genre:
            case "record":
                noms[schema["name"]] = schema
                return {champ["name"]: self.decoder(champ["type"], noms) for champ in schema["fields"]}
            case "enum":
                noms[schema["name"]] = schema
                return schema["symbols"][self.entier()]
            case "fixed":
                noms[schema["name"]] = schema
                return self.lire(schema["size"])
            case "array" | "map":
                valeurs: list[Any] = []
                while n := self.entier():
                    if n < 0:
                        self.entier()
                        n = -n
                    if genre == "array":
                        valeurs.extend(self.decoder(schema["items"], noms) for _ in range(n))
                    else:
                        valeurs.extend((self.decoder("string", noms), self.decoder(schema["values"], noms))
                                       for _ in range(n))
                return valeurs if genre == "array" else dict(valeurs)
            case "null":
                return None
            case "boolean":
                return self.lire(1)[0] != 0
            case "int" | "long":
                return self.entier()
            case "float":
                return struct.unpack("<f", self.lire(4))[0]
            case "double":
                return struct.unpack("<d", self.lire(8))[0]
            case "string" | "bytes":
                valeur = self.lire(self.entier())
                return valeur.decode("utf-8") if genre == "string" else valeur
            case _:
                if isinstance(genre, str) and genre in noms:
                    return self.decoder(noms[genre], noms)
                if isinstance(genre, (dict, list)):
                    return self.decoder(genre, noms)
                raise ValueError(f"Type Avro inconnu : {genre}")


def lire_conteneur(chemin: Path) -> list[dict[str, Any]]:
    """D2. Tous les enregistrements d'un fichier conteneur Avro (codecs null et deflate)."""
    lecteur = LecteurAvro(chemin.read_bytes())
    if lecteur.lire(4) != b"Obj\x01":
        raise ValueError("Signature Avro incorrecte")
    meta = lecteur.decoder({"type": "map", "values": "bytes"})
    schema = json.loads(meta["avro.schema"])
    codec = meta.get("avro.codec", b"null")
    if codec not in (b"null", b"deflate"):
        raise ValueError(f"Codec Avro non pris en charge : {codec!r}")
    synchro = lecteur.lire(16)
    resultat: list[dict[str, Any]] = []
    while lecteur.pos < len(lecteur.octets):
        n = lecteur.entier()
        bloc = lecteur.lire(lecteur.entier())
        if codec == b"deflate":
            bloc = zlib.decompress(bloc, -15)
        valeurs = LecteurAvro(bloc)
        resultat.extend(valeurs.decoder(schema) for _ in range(n))
        if lecteur.lire(16) != synchro:
            raise ValueError("Marqueur Avro incorrect")
    return resultat


def fichiers_du_snapshot(metadata_json: Path, snapshot_id: int | None = None) -> list[str]:
    """D3. Chemins (tels qu'écrits dans les manifests) des fichiers de données du snapshot
    `snapshot_id` (le courant si None), triés. Lève KeyError si le snapshot n'existe pas."""
    metadata = json.loads(metadata_json.read_text(encoding="utf-8"))
    if snapshot_id is None:
        snapshot_id = metadata.get("current-snapshot-id")
    snapshots = {snapshot["snapshot-id"]: snapshot for snapshot in metadata["snapshots"]}
    manifests = lire_conteneur(_chemin(snapshots[snapshot_id]["manifest-list"]))
    return sorted(entry["data_file"]["file_path"]
                  for manifest in manifests for entry in lire_conteneur(_chemin(manifest["manifest_path"]))
                  if entry["status"] != 2)
