# Nimbus-Lake : fil rouge du module Big Data

ESEO, cycle ingénieur, 5e année, spécialité IA & Data. Module E5eV-S09-DAIA-DATA2-BIG, 8 blocs de 3 h 30.

On construit un lakehouse climatologique de bout en bout, du fichier brut livré par une source jusqu'à une API de données. Le modèle réel est le lakehouse d'Infoclimat (<https://portail.chom.engineering>) : 39 milliards de mesures, des tables Iceberg sur S3, un catalogue REST, une API JSON paginée. Ici, les données sont synthétiques et générées en local par une fonction pure à graine fixe. Elles reprennent la forme et les défauts des vraies données. Les TP ne téléchargent rien et tournent sans GPU sur un laptop de 8 Go.

## Installation (10 minutes)

1. Installer uv (il installe aussi Python 3.12 si besoin) :
   - macOS / Linux : `curl -LsSf https://astral.sh/uv/install.sh | sh`
   - Windows (PowerShell) : `powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"`
2. Dans ce dossier :
   ```bash
   uv sync
   uv run pytest          # au départ, les tests échouent par NotImplementedError : c'est normal
   uv run mypy            # doit passer
   ```
3. Générer le Bronze du bloc 1 (environ 30 Mo, quelques secondes) :
   ```bash
   uv run python -m nimbus_lake.donnees data/bronze
   ```

Docker n'est pas utile au bloc 1. Il servira au bloc 5 (Kafka / Redpanda).

## Organisation

| Bloc | Thème | Modules |
|---|---|---|
| 1 | Data lake, lakehouse, medallion. Parquet, compression, partitioning | `b1_parquet.py`, `b1_pipeline.py`, `b1_echelle.py`, `b1_defi_footer.py` |
| 2 | Moteur analytique local : DuckDB, plans d'exécution, out-of-core | `b2_duckdb.py`, `b2_canicule.py`, `b2_hors_memoire.py`, `b2_defi_agregation.py` |
| 3 | Tables transactionnelles : Iceberg, snapshots, time travel, schema et partition evolution | `b3_iceberg.py`, `b3_publication.py`, `b3_maintenance.py`, `b3_defi_avro.py` |
| 4 | Spark en profondeur : jobs, étapes, tâches, shuffle, data skew, broadcast join, AQE | `b4_spark.py`, `b4_skew.py`, `b4_mesures.py`, `b4_defi_sel.py` |
| 5 | Kafka au niveau système : partitions, consumer groups, offsets, exactly-once | à venir |
| 6 | Orchestration et data contracts : Dagster, ODCS, tests de données | à venir |
| 7 | Sécurité, gouvernance, coûts | à venir |
| 8 | Serving, exploitation, soutenance du projet | à venir |

## Les données

`nimbus_lake.donnees` (fourni) écrit trois sources Bronze :

| Dossier | Format | Particularités |
|---|---|---|
| `bronze/ref/stations.csv` | CSV « , » | trois identifiants : `ic_id` (canonique), `mfid` (NUM_POSTE Météo-France), libellé brut. Les libellés « TEST MF CSV… » désignent de vraies stations. Une date d'ouverture inconnue s'écrit `0000-00-00 00:00:00`. |
| `bronze/mf/AAAAMM.csv` | CSV « ; », format Météo-France d'origine | NUM_POSTE à 8 chiffres avec zéro initial, horodatage `AAAAMMJJHH` en UTC, °C. Stations principales horaires, secondaires à 3 relevés par jour sans pluviomètre. `AAAAMM_r1.csv` = fichier de rattrapage qui relivre des lignes déjà livrées. |
| `bronze/static/AAAAMM.jsonl` | JSON Lines, unités SI | réseau participatif : température en kelvin, relevé toutes les 15 minutes, `precip_1h` = cumul glissant sur 60 minutes, horodatage `…Z` ou `…+00:00`. |

## Bloc 1 : déroulé du TP (2 h 30)

| Partie | Durée | Fichier | Contenu |
|---|---|---|---|
| A | 35 min | `b1_parquet.py` | lire le Bronze avec un schéma explicite ; écrire en Parquet ; lire le footer ; statistiques min/max par row group ; CSV vs Parquet, snappy vs zstd ; effet du tri sur le pruning |
| B | 70 min | `b1_pipeline.py` | reprendre `b1_legacy.py` (à ne pas modifier) en pipeline Bronze → Silver → Gold, mois par mois |
| C | 35 min | `b1_echelle.py` | 200 puis 1 000 stations × 10 ans : choisir une clé de partitioning, mesurer, compacter les petits fichiers |
| Bonus | | `b1_echelle.py` | la même agrégation avec DuckDB, lecture d'un `EXPLAIN ANALYZE` |
| Défi ★★★ | | `b1_defi_footer.py` | décoder le footer Parquet à la main (Thrift compact protocol), sans bibliothèque Parquet |

```bash
uv run pytest tests/test_b1_parquet.py      # partie A
uv run pytest tests/test_b1_pipeline.py     # partie B
uv run pytest tests/test_b1_echelle.py      # partie C et bonus
uv run pytest tests/test_b1_defi_footer.py  # défi (sauté tant qu'il n'est pas commencé)
uv run python -m nimbus_lake.b1_echelle 200 # banc d'essai de la partie C
```

Partie B, critère de réussite. Le script hérité est juste sur tn et tx, mais faux sur rr et n_obs. Votre Gold doit :
- reproduire ses tn et tx à 1e-9 près ;
- respecter la spécification écrite en tête de `b1_pipeline.py`. Les tests contiennent une implémentation de référence naïve en Python pur ;
- ne jamais lire plus d'un mois de Bronze à la fois. Un test espionne les lectures de fichiers.

Pour les agrégations, l'outil est libre : `pyarrow.compute` ou DuckDB (`duckdb.sql("SELECT … FROM silver").to_arrow_table()` lit directement une table Arrow nommée `silver`).

Partie C, à rendre dans votre compte rendu : le tableau du banc d'essai pour les cinq clés, avec votre choix de clé argumenté pour deux requêtes types. La première demande une station sur 10 ans, la seconde toutes les stations sur un mois.

## Bloc 2 : déroulé du TP (2 h 30)

Mettre le dépôt à jour, puis préparer le Silver massif (environ 15 s, 300 Mo, indépendant de votre partie C du bloc 1) :

```bash
git pull
uv sync
uv run python -m nimbus_lake.donnees --silver-massif 1000
```

| Partie | Durée | Fichier | Contenu |
|---|---|---|---|
| A | 35 min | `b2_duckdb.py` | connexion et réglages, premier plan d'exécution, lecture du profil `EXPLAIN ANALYZE` en JSON, climatologie mensuelle au contrat de `gold_v2.mensuelle` (égalités, nulls) |
| B | 70 min | `b2_canicule.py` | reprendre `b2_legacy.py` (à ne pas modifier) en une requête SQL : indicateurs de chaleur, épisodes de jours consécutifs (gaps and islands) |
| C | 35 min | `b2_hors_memoire.py` | 29 millions de lignes avec 64 Mo : agrégation et tri sous `memory_limit`, débordement sur disque, plus petite mémoire suffisante |
| Bonus | | `b2_canicule.py` | les plus longs épisodes toutes stations confondues, avec `QUALIFY` |
| Défi ★★★ | | `b2_defi_agregation.py` | écrire à la main une agrégation par hachage hybride qui respecte un budget mémoire et déborde sur disque |

```bash
uv run pytest tests/test_b2_duckdb.py            # partie A
uv run pytest tests/test_b2_canicule.py          # partie B
uv run pytest tests/test_b2_hors_memoire.py      # partie C
uv run pytest tests/test_b2_defi_agregation.py   # défi (sauté tant qu'il n'est pas commencé)
uv run python -m nimbus_lake.b2_canicule 1000    # banc d'essai B : legacy contre DuckDB
uv run python -m nimbus_lake.b2_hors_memoire data/silver_massif_1000   # banc d'essai C
```

Partie B, critère de réussite : le script hérité est lent, et il fusionne deux épisodes séparés par un jour manquant. Votre requête doit :
- respecter la spécification en tête de `b2_canicule.py` (implémentation de référence naïve dans les tests) ;
- donner le même résultat que le legacy sur les stations sans jour manquant ;
- tenir en une requête, avec une window function.

Partie C, à rendre dans le rapport de performance : le tableau du banc d'essai sur votre machine, et votre explication de deux constats : pourquoi l'agrégation passe à 64 Mo, pourquoi le tri complet échoue.

## Bloc 3 : déroulé du TP (2 h 30)

Mettre le dépôt à jour (`pyiceberg` arrive dans les dépendances) :

```bash
git pull
uv sync
```

La table Iceberg vit dans un dossier local, et son catalogue dans un fichier SQLite. Rien n'est téléchargé, aucun serveur n'est nécessaire.

| Partie | Durée | Fichier | Contenu |
|---|---|---|---|
| A | 35 min | `b3_iceberg.py` | catalogue SQLite, table partitionnée par mois (partitioning caché), état lu dans les métadonnées, time travel, schema evolution sans réécriture |
| B | 70 min | `b3_publication.py` | reprendre `b3_legacy.py` (à ne pas modifier) : publier les livraisons quotidiennes par upsert, atomiquement, de façon idempotente, avec retour arrière |
| C | 35 min | `b3_maintenance.py` | des semaines de publications : compaction, expiration des snapshots, partition evolution |
| Bonus | | `b3_publication.py` | Write-Audit-Publish avec une branche |
| Défi ★★★ | | `b3_defi_avro.py` | lister les fichiers d'un snapshot à la main, de metadata.json aux manifests Avro, sans bibliothèque Iceberg ni Avro |

```bash
uv run pytest tests/test_b3_iceberg.py        # partie A
uv run pytest tests/test_b3_publication.py    # partie B
uv run pytest tests/test_b3_maintenance.py    # partie C
uv run pytest tests/test_b3_defi_avro.py      # défi (sauté tant qu'il n'est pas commencé)
uv run python -m nimbus_lake.b3_maintenance 50 60   # banc d'essai : 60 publications (50 stations) puis maintenance, 2 à 3 min
```

Partie B, critère de réussite. Le script hérité supprime le dossier Gold puis le réécrit. Pendant la réécriture, les lecteurs voient des mois manquants, et une coupure fait perdre des données. Votre publication doit :
- donner le même contenu qu'une référence naïve après 30 livraisons (corrections et doublons compris) ;
- laisser la table strictement inchangée quand une panne survient avant la validation ;
- être idempotente : republier une livraison ne change rien ;
- permettre de revenir au snapshot d'avant une livraison erronée.

Partie C, à rendre dans le rapport de performance : la sortie du banc d'essai sur votre machine, et votre explication de deux constats : pourquoi une publication crée plusieurs snapshots, pourquoi le dossier `metadata/` ne rétrécit pas après l'expiration.

Les tests des parties C et du défi publient leurs données avec pyiceberg seul. Ils ne dépendent donc pas de votre partie B, mais ils utilisent A1 et A2.

## Bloc 4 : déroulé du TP (2 h 30)

PySpark a besoin d'une machine Java (JDK ou JRE 17 ou 21). À installer avant de commencer :

| Système | Commande |
|---|---|
| macOS | `brew install --cask temurin@21` |
| Ubuntu / Debian | `sudo apt install openjdk-21-jre-headless` |
| Windows | travaillez dans WSL2 (Ubuntu), puis la commande Ubuntu |

Vérifiez avec `java -version` (17 ou plus). Puis mettez le dépôt à jour. `uv sync` télécharge PySpark, environ 400 Mo :

```bash
git pull
uv sync
uv run python -m nimbus_lake.donnees --haute-frequence 200   # 2,2 M lignes, 12 Mo, quelques secondes
```

Spark tourne en mode local : driver et executors partagent une JVM sur votre machine, mais le découpage en jobs, étapes et tâches est celui d'un cluster. Pendant qu'un job tourne, l'interface Spark est sur http://localhost:4040.

| Partie | Durée | Fichier | Contenu |
|---|---|---|---|
| A | 40 min | `b4_spark.py` | session, évaluation paresseuse, nombre de shuffles dans le plan physique, le contrat gold_mensuel du bloc 2 en DataFrame |
| B | 65 min | `b4_skew.py` | mesurer le déséquilibre d'un shuffle, puis réécrire `b4_legacy.py` (à ne pas modifier) : même résultat, sans passer par le driver |
| C | 35 min | `b4_mesures.py` | compter jobs, étapes et tâches ; effet de `spark.sql.shuffle.partitions` et de l'AQE ; banc d'essai |
| Défi ★★★ | | `b4_defi_sel.py` | saler une jointure déséquilibrée trop grosse pour être diffusée |

```bash
uv run pytest tests/test_b4_spark.py       # partie A
uv run pytest tests/test_b4_skew.py        # partie B
uv run pytest tests/test_b4_mesures.py     # partie C
uv run pytest tests/test_b4_defi_sel.py    # défi (sauté tant qu'il n'est pas commencé)
uv run python -m nimbus_lake.b4_mesures data/haute_frequence_200   # banc d'essai
```

Les tests partagent une session Spark construite sans votre A1 : les parties B et C ne dépendent pas de la partie A.

Partie B, le script hérité. Depuis l'arrivée de stations à une mesure par minute, `b4_legacy.py` est très lent et le driver manque de mémoire. Votre `synthese_departements` doit :
- donner exactement le même résultat ;
- ne faire passer aucune donnée par le driver (ni `collect`, ni `toPandas`, ni UDF Python) ;
- diffuser le référentiel des stations, même quand la diffusion automatique est désactivée ;
- ne pas envoyer une station entière dans une seule tâche.

Partie C, à rendre dans le rapport de performance : la sortie du banc d'essai sur votre machine, et votre explication de deux constats : pourquoi le legacy est plus lent, et ce que l'AQE change au nombre de tâches.

## Règles du jeu

- Ne modifiez pas les tests fournis, ni `donnees.py`, ni `b1_legacy.py`. Ajoutez vos propres tests dans `tests/`.
- `uv run mypy` doit rester propre.
- Le dossier `data/` n'est pas versionné.
