# mypy: ignore-errors
"""Bloc 4, partie B — job HÉRITÉ de synthèse départementale. NE PAS MODIFIER.

Chaque nuit, il produit, pour chaque département et chaque jour :
- n_obs : nombre de mesures de température ;
- t_moy : température moyenne ;
- ecart_max : le plus grand écart, en valeur absolue, entre une mesure et la moyenne du jour
  de SA station (repère les capteurs qui s'emballent) ;
- n_stations : nombre de stations ayant au moins une ligne ce jour-là.

Il marchait avec les stations synoptiques (8 mesures par jour). Depuis l'arrivée de stations
automatiques à une mesure par minute, il est très lent, et le driver manque de mémoire.

Réécrivez-le dans `b4_skew.py` (synthese_departements), sans changer le résultat.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F


def synthese_departements(spark, obs, stations):
    # 1. le référentiel passe par le driver, puis par une UDF Python
    departement_de = {r["ic_id"]: r["departement"] for r in stations.collect()}
    trouver = F.udf(lambda ic_id: departement_de.get(ic_id), "string", useArrow=False)

    # 2. moyenne du jour de chaque station : fenêtre par station, plage sur la date
    jour = Window.partitionBy("ic_id").orderBy("date").rangeBetween(0, 0)
    detail = (obs
              .withColumn("departement", trouver("ic_id"))
              .withColumn("moy_jour", F.avg("t_c").over(jour))
              .withColumn("ecart", F.abs(F.col("t_c") - F.col("moy_jour"))))

    # 3. agrégation finale en Python, sur le driver
    cumul = {}
    for r in detail.select("departement", "date", "ic_id", "t_c", "ecart").collect():
        c = cumul.setdefault((r["departement"], r["date"]), {"n": 0, "s": 0.0, "e": None, "st": set()})
        c["st"].add(r["ic_id"])
        if r["t_c"] is not None:
            c["n"] += 1
            c["s"] += r["t_c"]
            c["e"] = r["ecart"] if c["e"] is None else max(c["e"], r["ecart"])
    lignes = [(d, j, c["n"], c["s"] / c["n"] if c["n"] else None, c["e"], len(c["st"]))
              for (d, j), c in sorted(cumul.items())]
    return spark.createDataFrame(
        lignes, "departement string, date date, n_obs long, t_moy double, ecart_max double, n_stations long")
