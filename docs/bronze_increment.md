# S5 — Télémétrie quotidienne avec Airflow

Nous utilisons [04_bronze_increment](../notebooks/01_bronze/04_bronze_increment.py) après le chargement historique. La table Delta existante reste `workspace.bronze.telemetrie`. Silver y lit les octets JSONL décompressés dans `raw_payload`. Aucun alias ni table supplémentaire.

## Paramètres du job Databricks

Importer le fichier Python comme notebook source. Dans la tâche notebook du job, transmettre les paramètres suivants depuis Airflow si la date logique correspond au jour de dépôt.

```json
{
  "ingest_date": "{{ ds }}",
  "landing_root": "/Volumes/workspace/raw/voltanord_sources/"
}
```

La date désigne le dossier de dépôt, indépendamment de la date des mesures. Attendre la fin du dépôt avant le lancement. Limiter le DAG et le job à une exécution active et éviter tout autre écrivain. Le compte du job doit pouvoir lire le volume et lire et modifier la table. Le notebook renvoie un JSON agrégé via dbutils.notebook.exit. Une exception fait échouer la tâche.

## Rejeu et arrivées tardives

Nous lisons les fichiers *.jsonl.gz du dossier telemetrie/ingest_date=AAAA-MM-JJ/. Pour chaque chemin connu, nous contrôlons le SHA-256 et les occurrences dans les deux sens avec exceptAll. Un changement de contenu bloque le lot. Un fichier absent du dépôt ne supprime aucune ligne historique. Les fichiers doivent rester immuables pendant toute l’exécution.

Seuls les chemins nouveaux passent au MERGE Delta en insertion seule sur le chemin et le numéro de ligne. Deux lignes identiques à deux positions distinctes sont conservées. Un fichier renommé compte comme une nouvelle source. Nous vérifions ensuite le contenu relu. Si la vérification échoue après écriture, examiner la transaction avant de relancer. Un JSON illisible est conservé avec INVALID_JSON. Un dossier manquant, un gzip vide ou corrompu bloque la tâche. Un dépôt partiel peut passer si au moins un fichier valide est disponible.

## Recette Databricks à effectuer

1. Vérifier le nombre de lignes et la dernière version Delta avant le test.
2. Exécuter deux fois avec ingest_date égal à 2026-01-02 sur le lot historique complet. Attendre deux fichiers, status replay, inserted_rows égal à zéro et aucune nouvelle version.
3. Dans un environnement isolé, adapter les chemins autorisés et la cible à une copie de test. Vérifier une première insertion, son rejeu, puis un fichier supplémentaire pour la même date. Seul ce fichier doit augmenter le volume. Remplacer un fichier connu doit bloquer avant écriture.
4. Déclencher Silver après succès. Les notebooks historiques 04 à 08 et 09 imposent des totaux fixes et ne conviennent plus au contrôle quotidien après croissance du lot.

Les [tests Python](../tests/test_bronze_increment.py) couvrent le décodage, les dates et la décision de rejeu. Ils ne valident pas Spark, Delta ou la connexion Airflow.
