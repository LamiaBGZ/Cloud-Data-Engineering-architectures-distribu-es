# VoltaNord — Étapes Bronze 04 à 09

## Exécution

Dans Databricks Free Edition, le notebook consolidé `VoltaNord/VoltaNord_Bronze_03_09` regroupe les trois notebooks sources et une cellule finale de rejeu des sept tables des étapes 03 à 08. Pour le reconstruire, choisir un fichier de sortie inexistant hors du dépôt et exécuter depuis la racine du projet sous PowerShell.

```powershell
python -B src/assembler_bronze.py "$env:TEMP\VoltaNord_Bronze_03_09.py"
```

Le notebook consolidé ne contient pas les données. Il peut être importé et exécuté avec **Run all** après préparation des sources ci-dessous. Les étapes 01 et 02 doivent déjà être validées. La dernière cellule compare les versions des 13 tables avant et après le rejeu. Les instructions suivantes permettent aussi une exécution séparée.

Le volume restreint `/Volumes/workspace/raw/voltanord_sources/` héberge les originaux. Ne pas donner accès aux analystes aux tickets, paiements et autres données brutes. Vérifier les permissions Unity Catalog avant toute ouverture des accès.

1. Exécuter les notebooks 01 à 03 avec leurs sources respectives. Conserver les chemins existants.
2. Dans le volume, placer les cinq dossiers de `landing/` listés ci-dessous en conservant les partitions. Pour le déploiement initial, le fichier `voltanord_04_08.zip` contient ces 265 objets avec leurs chemins relatifs. Si présent, son empreinte SHA-256 est contrôlée par le notebook. Une archive recompressée peut avoir une autre empreinte. Sans archive, les dossiers suffisent.
3. Importer [04_08_ingestion_landing.py](../notebooks/01_bronze/04_08_ingestion_landing.py) en Python sur Serverless. Lancer toutes les cellules une à la fois dans leur ordre avec le widget `landing_root` par défaut. Les cinq étapes partagent les mêmes fonctions de contrôle. L’extraction vérifie les fichiers existants et refuse toute divergence. Le compte technique doit pouvoir lire le volume et écrire les fichiers manquants, lire les tables et créer les nouvelles tables Delta dans `workspace.bronze`.
4. Exécuter [09_controles_bronze.py](../notebooks/01_bronze/09_controles_bronze.py) en lecture seule. Relever les versions, rejouer les ingestions et comparer les versions après le contrôle. Une version modifiée impose de vérifier l’historique avant de valider.
5. Pour les tests locaux, lancer `python -B tests/test_bronze_landing.py` depuis la racine. Le test du lot réel nécessite les fichiers bruts ignorés par Git. Ces tests exercent les lecteurs Python indépendamment de Spark.

## Contrat du lot initial

Chaque dossier donne son nom à la table sous `workspace.bronze`. Les occurrences rejetées sont comprises dans les totaux.

| Étape et dossier | Fichiers | Occurrences | Rejets attendus | Granularité |
|---|---:|---:|---:|---|
| 04 `meteo` | 4 | 1 440 | 0 | Ligne journalière par station |
| 05 `paiements` | 5 | 1 850 | 0 | Ligne bancaire |
| 06 `factures` | 4 | 1 895 | 0 | Objet du tableau JSON |
| 07 `crm_tickets` | 2 | 324 | 0 | Élément ticket XML |
| 08 `telemetrie` | 250 | 1 390 157 | 410 | Ligne JSONL décompressée |

- **Météo.** Lecture Windows-1252, séparateur point-virgule. Les colonnes changent d’ordre en mars et `INSOLH` apparaît. Les 708 lignes de janvier et février ont une valeur nulle pour ce champ absent. Le dernier champ sans nom est conservé dans `trailing_field`. Les valeurs restent textuelles.
- **Paiements.** CSV UTF-8 à virgule, sept champs texte. Les cinq mois de février à juin sont conservés sans filtrage des statuts ni rapprochement.
- **Factures.** Conservation du document source dans le volume. Une ligne par facture avec les valeurs imbriquées encodées en JSON, notamment `lines`. Aucun éclatement ni recalcul de prix.
- **CRM.** Les 251 tickets v1 du premier trimestre et les 73 tickets v2 d’avril conservent leurs espaces de noms, `customerRef` ou `customer` et leurs événements. Le texte libre est sensible.
- **Télémétrie.** Lecture Spark `binaryFile` récursive des 125 partitions du 2 janvier au 6 mai. Une fonction Python décompresse chaque fichier sur les exécutants, numérote les lignes et conserve les deux représentations sans convertir les unités. Le contrôle local distingue 939 496 lignes avec `index_kwh`, 450 251 avec `readings` et 410 rejets `INVALID_JSON`. Le marqueur `firmware_layout` décrit la structure observée. La validation métier des mesures viendra en Silver.

## Contrôle Databricks Free Edition du 14 décembre 2026

L’exécution Serverless a vérifié les 265 fichiers de l’archive. Les contrôles de contenu et les volumes du tableau ci-dessus sont conformes. L’étape 09 a confirmé 13 tables et 1 397 809 occurrences, dont 1 389 747 relevés de télémétrie lisibles et 410 rejets. Toutes les tables étaient en version Delta 0 avant le rejeu. Le total agrège plusieurs granularités et sert uniquement au contrôle technique.

La cellule finale a rejoué les sept tables des étapes 03 à 08. Les comparaisons de contenu ont réussi et les treize versions Delta sont restées à 0. Le notebook a affiché `VALIDATION BRONZE OK - 13 versions stables`. Les ingestions 01 et 02 n’ont pas été relancées.

## Observations à inscrire au registre qualité

| Source | Mesure locale | Conservation Bronze et suite Silver |
|---|---|---|
| Météo | 57 lignes avec au moins une mesure vide parmi les champs présents. RR et FFM concernent chacune 18 lignes, TX et TM chacune 17, TN 14 et INSOLH 9. | `csv_records` conserve les champs vides. En Silver, distinguer les valeurs manquantes de l’absence structurelle de la colonne INSOLH. Ne pas remplacer une mesure absente par zéro. |
| Paiements | 162 champs facture vides, dont 153 opérations OK et 9 rejetées | `csv_records` conserve les lignes et les libellés. En Silver, rapprocher uniquement sur preuve suffisante et isoler les rapprochements ambigus. |
| Télémétrie | 410 lignes JSON illisibles sur 1 390 157 | `unpack` conserve les octets et le motif. En Silver, mettre les rejets en quarantaine avec leur provenance avant tout calcul. |

Comptages locaux sur les fichiers livrés, sans filtrage des lignes. Les mesures météo manquantes peuvent se cumuler sur une même ligne. Aucun doublon de référence bancaire, d’identifiant de facture ou de couple station et jour n’a été observé. Ces constats portent sur les clés présentes et ne valident pas encore la cohérence métier.

## Provenance et intégrité

`source_file` et `source_row` identifient chaque occurrence, y compris les doublons. Numérotation à partir de 1, ou 2 pour les CSV avec en-tête. `file_sha256` porte sur le fichier original, compressé pour la télémétrie. `raw_payload` contient les octets de la ligne CSV ou JSONL. Pour les documents JSON et XML, il s’agit d’une sérialisation de l’objet ou du sous-arbre, dont la présentation peut différer. Le fichier du volume reste la référence exacte. Les erreurs sont repérables par `parse_status` et `parse_error`. Un document JSON ou XML illisible est conservé entier comme rejet. Une archive corrompue, un en-tête incompatible ou une erreur d’accès arrêtent le traitement.

L’écriture Delta en mode append ne concerne que les cibles absentes ou vides. À la relecture et au rejeu, la comparaison du nombre de lignes et de la différence multiensemble `exceptAll` conserve les multiplicités. Toutes les colonnes participent sauf `ingestion_timestamp`, contrôlé séparément. Les contrôles portent sur chaque table indépendamment. Ne pas lancer deux chargements concurrents. Un lot différent nécessite une procédure de versionnement. Le notebook ne remplace jamais une table non vide.

L’étape 09 contrôle les 13 tables, leurs volumes, provenances et horodatages, puis les clés physiques et les rejets des huit tables non relationnelles. Les six tables des étapes 01 et 02 sont uniquement consultées pendant les étapes suivantes. Aucune correction Silver, historisation ou suppression de doublons n’est effectuée.
