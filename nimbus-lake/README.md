# Nimbus Lake — Lakehouse pour des données météo

Projet académique réalisé par Maëlla Makoulo dans le cadre du cycle ingénieur,
spécialité IA & Data, à l’ESEO.

Nimbus Lake transforme des fichiers CSV et JSON Lines synthétiques en données
climatologiques agrégées. Le projet couvre l’écriture en Parquet, le pipeline Bronze → Silver → Gold,
l’analyse locale avec DuckDB, les publications Iceberg et les traitements Spark.

## Du relevé brut à la table publiée

```mermaid
flowchart TD
    CSV["CSV et JSON Lines"] --> Bronze["Bronze"]
    Bronze --> Silver["Silver Parquet normalisé"]
    Silver --> Gold["Gold Parquet par station et par jour"]
    Gold --> DuckDB["Analyse DuckDB"]
    Gold --> Iceberg["Publication Iceberg"]
```

## Démo en une commande

Prérequis Python 3.12 et [uv](https://docs.astral.sh/uv/).

```bash
uv run --locked python -m nimbus_lake.demo
```

Sur sept jours de données synthétiques, la démo produit **2 687 observations Silver**
et **70 agrégats Gold**. Voici trois lignes du Gold lues par DuckDB.

| Jour | Station | Min. °C | Max. °C | Relevés |
| --- | --- | ---: | ---: | ---: |
| 01/01/2024 | `00007` | −1,84 | 8,36 | 94 |
| 01/01/2024 | `05784007` | −0,70 | 5,60 | 3 |
| 01/01/2024 | `07383` | −2,70 | 6,20 | 22 |

Iceberg publie les 70 agrégats, puis applique une correction à la station
`00007`. Le snapshot initial affiche **8,36 °C** et le snapshot courant
**9,36 °C**. Des fichiers temporaires sont utilisés pour cette démo.

Sur le plus grand jeu d’essai, DuckDB agrège **29,2 millions de lignes** sous
une limite configurée de 64 Mo, avec **204 Mio de débordement sur disque**.
[Mesures et protocole](docs/mesures.md)

| Étape | Traitement |
| --- | --- |
| Bronze | Génération d’un référentiel de stations et de fichiers météo bruts |
| Silver | Canonisation des identifiants, normalisation des mesures et dédoublonnage par mois |
| Gold | Agrégats journaliers par station, dont températures min/max, pluie cumulée et nombre de relevés |
| Analyse | Requêtes DuckDB, profilage et comparaison du tri et de l’agrégation sous plusieurs limites mémoire |
| Publication | Upsert transactionnel sur Iceberg, audit sur une branche, lecture historique et maintenance des snapshots |
| Traitements Spark | Agrégats DataFrame, jointure broadcast, mesure du déséquilibre et salage des jointures |

## Conserver les fichiers du pipeline

```bash
uv sync --locked
uv run --locked python -m nimbus_lake.donnees data/bronze
uv run --locked python -c "from pathlib import Path; from nimbus_lake.b1_pipeline import executer_pipeline; print(executer_pipeline(Path('data/bronze'), Path('data/lake')))"
```

Les données générées localement sont ignorées par Git.

## Reproduire le banc d’essai DuckDB

```bash
uv run --locked python -m nimbus_lake.donnees --silver-massif 200
uv run --locked python -m nimbus_lake.b2_hors_memoire data/silver_massif_200
```

Le banc affiche la durée, le pic de mémoire et le volume débordé sur disque.
Remplacer `200` par `1000` dans les deux commandes pour utiliser le jeu plus volumineux.

## Reproduire les démonstrations Iceberg et Spark

Spark utilise Java 17 ou 21. Sous Windows, le support de cours décrit
l’exécution dans WSL2.

```bash
uv run --locked python -m nimbus_lake.b3_maintenance 50 60
uv run --locked python -m nimbus_lake.donnees --haute-frequence 200
uv run --locked python -m nimbus_lake.b4_mesures data/haute_frequence_200
```

## Vérifier les quatre blocs

```bash
uv run --locked pytest
uv run --locked mypy
```

Le [support pédagogique](docs/support-de-cours.md) décrit les objectifs des
blocs. Les données des démonstrations sont synthétiques.

Les [mesures de performance](docs/mesures.md) détaillent le partitionnement, le débordement DuckDB et l’effet de l’AQE.

## Ma contribution

Le support ESEO fournit les énoncés, les schémas, le générateur synthétique,
les scripts de référence et les tests. La base du rendu porte sur le pipeline
Parquet et les analyses DuckDB des blocs 1 et 2. La version portfolio a été
complétée avec l’aide de ChatGPT pour la publication et la maintenance Iceberg,
les traitements Spark, les défis et les démos. Le workflow
[Tests](.github/workflows/tests.yml) configure Pytest et mypy.
