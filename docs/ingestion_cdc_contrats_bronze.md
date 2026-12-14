# 02 — Ingestion Bronze du CDC des contrats

Le notebook `notebooks/01_bronze/02_ingestion_cdc_contrats.py` charge le lot initial dans la table Delta gérée `workspace.bronze.cdc_contracts`. Il laisse `bronze.contracts` intacte. L’application des changements et l’historisation SCD2 sont réservées à Silver.

## Déploiement manuel dans Databricks Free Edition

1. Dans Catalog Explorer, ouvrir le volume Unity Catalog existant `workspace.raw.voltanord_sources`.
2. Créer le sous-dossier `cdc_contrats` au même niveau que `relationnel`. Téléverser directement les **86 fichiers** `cdc_contracts_AAAAMMJJ.jsonl` depuis le dossier local suivant, sans sous-dossier supplémentaire ni conversion des fins de ligne.

   ```text
   %USERPROFILE%\PyCharmMiscProject\voltanord_data\landing\cdc_contrats\
   ```

   Chemin du dossier CDC dans Unity Catalog

   ```text
   /Volumes/workspace/raw/voltanord_sources/cdc_contrats/
   ```

3. Vérifier les droits du compte technique. Prévoir `USE CATALOG`, `USE SCHEMA`, `READ VOLUME` et, pour le téléversement, `WRITE VOLUME`. Côté cible, prévoir la création du schéma si nécessaire, `CREATE TABLE`, puis `SELECT` et `MODIFY` selon les objets existants. Restreindre le volume et la table aux rôles habilités. Le texte brut et les images de contrats sont sensibles.
4. Importer le fichier Python comme notebook source Databricks dans Workspace. Sélectionner Python et Serverless Compute. Exécuter la première cellule pour afficher les widgets.
5. Garder `target_catalog = workspace`. Régler `source_directory` sur le chemin réel du dossier CDC dans le volume. Exécuter toutes les cellules dans l’ordre, avec un seul chargement à la fois.
6. Vérifier les agrégats ci-dessous. Relancer toutes les cellules avec les mêmes paramètres et fichiers. Le message « Rejeu identique vérifié, aucune écriture » et les mêmes 162 lignes sont attendus. La version Delta et les horodatages doivent rester inchangés.

## Conservation et rejeu

Le pilote Python lit les fichiers UTF-8 depuis le volume, calcule le SHA-256 des octets de chaque fichier et numérote les lignes à partir de 1. La clé physique est le couple `(source_file, source_line)`. Deux lignes identiques restent distinctes, même dans un seul fichier. La date du nom de fichier est conservée dans `source_file_date`.

`raw_payload` contient le texte sans séparateur LF ou CRLF. Le schéma PySpark explicite conserve `op`, `ts_ms`, `source`, `before` et `after`, avec les dates métier sous forme entière. Les suppressions gardent leur image antérieure. Une ligne vide, un JSON invalide, une clé répétée ou un schéma incompatible donnent `parse_status = ERROR`, un code dans `parse_error` et des champs événementiels nuls. Le texte et la provenance restent disponibles. Les erreurs ne sont jamais affichées avec leur contenu.

Pour une cible absente ou vide, Spark ajoute `ingestion_timestamp` et écrit le lot en une opération Delta en mode `append`. Le notebook relit la table et compare toutes les colonnes avec leurs multiplicités, sauf l’horodatage technique dont il vérifie la présence. La même comparaison précède tout rejeu. Une différence de contenu, de chemin, d’empreinte ou de nombre d’occurrences dans une cible non vide bloque le chargement. Aucun dédoublonnage par LSN ou contrat n’est effectué.

## Validation dans Databricks Free Edition le 14 décembre 2026

Les deux exécutions complètes ont réussi avec `target_catalog = workspace` et `source_directory = /Volumes/workspace/raw/voltanord_sources/cdc_contrats/`. Les mesures observées correspondent aux contrôles de référence du notebook.

| Mesure | Résultat observé |
|---|---:|
| Fichiers JSONL | 86 |
| Lignes au premier passage et au rejeu | 162 |
| Erreurs de parsing | 0 |
| Occurrences supplémentaires de l’événement complet | 5 |
| LSN distincts | 157 |
| Images avant / après renseignées | 94 / 157 |
| Créations / modifications / suppressions | 68 / 89 / 5 |

Après la deuxième exécution, les deux contrôles SQL suivants ont confirmé le rejeu idempotent.

```sql
SELECT COUNT(*) FROM workspace.bronze.cdc_contracts;
DESCRIBE HISTORY workspace.bronze.cdc_contracts;
```

Le comptage a retourné **162 lignes**. L’historique Delta contenait une seule transaction, la version **0**, avec l’opération `CREATE TABLE AS SELECT` et `numOutputRows = 162`. Cette transaction correspond à la création initiale de la table. Le rejeu n’a produit aucune nouvelle écriture Delta.

Le contrôle des occurrences supplémentaires compare les cinq champs de l’événement décodé, indépendamment de la provenance. Les statistiques sont vérifiées après écriture afin de conserver les rejets. Un échec de ce contrôle laisse le lot en place. Examiner les agrégats et les codes d’erreur avant toute correction. Un rejeu divergent ne remplace jamais la table.

## Limites et suivi qualité

- Traitement dédié à ce lot fixe d’environ 72 Ko. Lecture et comparaison en mémoire sur le pilote. Aucun ajout incrémental, aucune protection contre deux lancements simultanés.
- Un inventaire différent de 86 fichiers JSONL, un nom ou une date invalide, un fichier vide, illisible ou non UTF-8 bloquent la préparation avant écriture. Les fichiers doivent rester immuables. La référence statistique ne certifie pas l’identité des fichiers lors du premier téléversement.
- Les contrôles de parsing portent sur la structure et les types. La cohérence métier des versions relève de Silver.
- Le registre local `Rendu/QUALITE.md` décrit les cinq occurrences supplémentaires conservées en Bronze (Q-007) et les onze inversions de LSN relevées lors de l’audit local (Q-008). Leur traitement est prévu en Silver.
