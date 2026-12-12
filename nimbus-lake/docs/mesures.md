# Mesures locales — Nimbus Lake

Mesures relevées dans l’environnement de vérification Linux avec Python 3.12,
DuckDB 1.5.6, PySpark 4.3.0 et Java 21. Les jeux de données sont synthétiques.
Les durées varient selon le matériel et la charge de la machine.

## Bloc 1 — partitionnement Parquet

Le banc `uv run --locked python -m nimbus_lake.b1_echelle 200` écrit dix ans
de données pour 200 stations. Deux lectures supplémentaires utilisent
`ouvrir(...).to_table(columns=["t_c"], filter=...)`. La première sélectionne
ST0042 et la seconde sélectionne mars 2020. Les fichiers candidats sont
comptés après filtrage des partitions, avant lecture des groupes de lignes.

| Partition | Taille totale (Mo) | Fichiers totaux | Station sur 10 ans (ms / fichiers) | Toutes stations sur un mois (ms / fichiers) |
| --- | ---: | ---: | ---: | ---: |
| Aucune | 66,0 | 1 | 19,5 / 1 | 62,6 / 1 |
| Année | 68,8 | 10 | 25,4 / 10 | 26,3 / 1 |
| Année + mois | 104,7 | 120 | 323,8 / 120 | 14,8 / 1 |
| Station | 66,2 | 200 | 4,5 / 1 | 123,2 / 200 |
| Station + année | 70,0 | 2 000 | 7,8 / 10 | 57,8 / 200 |

La partition par station est la plus rapide pour l’historique d’une station.
La partition par année et mois est la plus rapide pour consulter toutes les
stations sur un mois. La partition annuelle offre un compromis si les deux
lectures sont fréquentes et que le volume de fichiers doit rester faible.

## Bloc 2 — mémoire et débordement DuckDB

Agrégation journalière sur 29 224 000 lignes, avec deux threads. La commande
est `uv run --locked python -m nimbus_lake.b2_hors_memoire data/silver_massif_1000`
après génération du jeu de données.

| Limite configurée | Durée (s) | Pic mémoire (Mio) | Débordement disque (Mio) |
| --- | ---: | ---: | ---: |
| 4 Go | 6,0 | 1 445 | 0 |
| 512 Mo | 5,6 | 854 | 0 |
| 128 Mo | 5,5 | 213 | 179 |
| 64 Mo | 6,1 | 107 | 204 |

À 64 Mo, l’agrégation aboutit avec des écritures intermédiaires sur disque.
Le pic mesuré peut dépasser le réglage `memory_limit`, qui ne borne pas
toutes les allocations du processus. Le tri complet doit ordonner les lignes
détaillées et peut demander davantage de mémoire et d’espace temporaire.

Le tri a été mesuré séparément sur le même jeu de données.

| Limite configurée | Durée (s) | Pic mémoire (Mio) | Débordement disque (Mio) |
| --- | ---: | ---: | ---: |
| 512 Mo | 8,94 | 862 | 1 117 |
| 128 Mo | 9,85 | 244 | 1 290 |
| 64 Mo | Échec mémoire | — | — |

## Bloc 3 — maintenance Iceberg

Exécution de `uv run --locked python -m nimbus_lake.b3_maintenance 10 12`.
Les 12 livraisons prennent 1,9 s. Après publication, la table contient
120 lignes réparties dans 20 fichiers, avec 28 snapshots. La compaction prend
0,1 s et produit un seul fichier. L’expiration retire 29 snapshots sur
les 30 présents après la compaction. Les 120 lignes restent visibles.

Une livraison peut remplacer des fichiers existants puis ajouter les lignes
à écrire. PyIceberg peut produire plusieurs snapshots intermédiaires dans
la même transaction, dont le catalogue publie le résultat atomiquement.
L’expiration retire les références de la version courante. Sur cette
exécution, la taille du répertoire des métadonnées reste de 0,4 Mo à
l’arrondi près, car la suppression physique des anciens fichiers n’est pas
effectuée par le banc.

## Bloc 4 — skew et AQE dans Spark

Comparatif sur 44 576 observations, 40 stations, 14 jours, deux stations
rapides et deux cœurs locaux. Le jeu est généré par
`ecrire_haute_frequence(..., n_stations=40, n_jours=14, n_rapides=2)`.
Le rapport charge maximale / médiane baisse de **47,25** pour `ic_id`
à **2,22** pour `ic_id, date`, avec huit partitions.

| Traitement | Durée (s) |
| --- | ---: |
| DataFrame Spark après échauffement | 0,71 |
| Traitement hérité, calcul Python sur le driver compris | 3,76 |

| Partitions de shuffle configurées | Tâches sans AQE | Tâches avec AQE |
| --- | ---: | ---: |
| 8 | 43 | 14 |
| 32 | 163 | 14 |
| 128 | 643 | 14 |

Le traitement hérité collecte les lignes et agrège dans le processus Python
du driver. La nouvelle version diffuse le référentiel et réalise les
agrégations dans Spark. Sur cet échantillon, l’AQE regroupe les petites
partitions et réduit le nombre de tâches. Sur le jeu de 2 152 040
observations, la nouvelle version a terminé en 1,7 s. La JVM s’est arrêtée
pendant le passage de la version héritée, donc aucun temps comparatif
complet n’est disponible à ce volume.
