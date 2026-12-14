# 03 — Ingestion Bronze des référentiels CSV

Le notebook [03_ingestion_referentiels.py](../notebooks/01_bronze/03_ingestion_referentiels.py) prépare deux tables Delta gérées dans le schéma Unity Catalog existant `workspace.bronze`. Le jalon S2 du [cahier des charges](../README.md) impose la conservation des rejets. Les futures analyses régionales nécessitent une station par région. Les jointures et les conversions métier restent en Silver.

## Sources et schémas

Les deux fichiers locaux sont en UTF-8 sans BOM, avec un en-tête, une virgule comme séparateur, des fins de ligne CRLF et un enregistrement par ligne physique.

```text
%USERPROFILE%\PyCharmMiscProject\voltanord_data\reference\ref_departements_regions.csv
%USERPROFILE%\PyCharmMiscProject\voltanord_data\reference\ref_stations_meteo.csv
```

| Fichier | Cible Delta | Lignes hors en-tête |
|---|---|---:|
| `ref_departements_regions.csv` | `workspace.bronze.ref_departements_regions` | 50 |
| `ref_stations_meteo.csv` | `workspace.bronze.ref_stations_meteo` | 12 |

| Référentiel | Colonnes dans l’ordre du CSV | Formats observés |
|---|---|---|
| Départements | `code_departement`, `code_region`, `nom_region` | Deux codes à deux chiffres, puis un libellé UTF-8 |
| Stations | `num_poste`, `nom_usuel`, `code_region`, `lat`, `lon` | Identifiant à huit chiffres, libellé, code à deux chiffres, deux décimaux avec point et signe éventuel |

Toutes les colonnes CSV sont explicitement de type Spark `STRING`. Cinq codes département commencent par zéro. Les coordonnées sont contrôlées numériquement sans remplacer leur représentation textuelle. Aucun champ n’est nettoyé, complété ou dédoublonné.

## Contrôles et conservation

Le pilote Python lit les deux petits fichiers sur le volume. Une erreur de lecture, un fichier sans données ou un en-tête incompatible interrompt la préparation avant toute écriture. Le message indique le fichier et la catégorie d’erreur sans afficher son contenu. Les fichiers d’origine doivent rester dans le volume.

| Métadonnée | Type | Rôle |
|---|---|---|
| `source_file` | STRING | Chemin complet dans le volume |
| `source_line` | BIGINT | Numéro de ligne physique à partir de 2 après l’en-tête |
| `file_sha256` | STRING | Empreinte du fichier entier, en-tête inclus |
| `raw_line` | BINARY | Octets de la ligne, terminateur compris si présent |
| `parse_status`, `parse_error` | STRING | Statut OK ou ERROR et motif éventuel |
| `ingestion_timestamp` | TIMESTAMP | Instant Spark de l’écriture initiale |

Une ligne vide ou de largeur inattendue reçoit `COLUMN_COUNT`. Les autres motifs sont `INVALID_UTF8` et `INVALID_CSV`. Les valeurs métier d’une ligne rejetée sont nulles et ses octets restent accessibles. Les champs vides d’une ligne CSV valide restent des chaînes vides. Les champs multilignes sortent du contrat de ces fichiers. Chaque ligne physique reste conservée séparément.

Les contrôles agrégés portent sur les volumes, les rejets, les doublons complets, les clés répétées, les champs vides, les espaces périphériques et les formats des codes du lot. Ils vérifient aussi les associations code et nom de région, les bornes de latitude et longitude, la présence des mêmes 12 régions et l’unicité de la station par région. Un écart qualité est signalé par un échec **après conservation et relecture** des données. Examiner les compteurs avant toute intervention.

## Idempotence du lot initial

Chaque occurrence se distingue par le couple `(source_file, source_line)`. Le notebook vérifie les deux cibles avant de charger une table absente ou vide. Pour chaque cible existante, il contrôle le format Delta, le schéma et la présence des horodatages. Il compare le contenu complet avec les multiplicités, en excluant uniquement la valeur de l’horodatage. L’ordre physique des lignes dans Delta est sans importance.

Un lot identique ne déclenche aucune écriture. Une cible non vide divergente bloque le chargement, même si seul le chemin ou le format des fins de ligne a changé. Spark écrit chaque cible à charger en mode `append`, puis relit et compare son contenu. Les six tables Bronze existantes sont hors du périmètre du notebook.

Exécuter un seul chargement à la fois. Les transactions sont indépendantes par table. Après un échec partiel, relancer avec les mêmes fichiers pour compléter la table manquante. Ce traitement en mémoire est réservé aux petits référentiels figés. Une évolution du lot nécessitera une stratégie de versionnement.

## Tests locaux et suivi qualité

- **CSV réels** — 50 départements distincts, 12 stations distinctes, mêmes 12 régions, une station par région. Aucun rejet, doublon, champ vide, espace périphérique, code ou couple de coordonnées invalide détecté. Les octets des lignes restituent exactement les données hors en-tête. Les identifiants des stations correspondent aussi à ceux des quatre CSV météo lors du contrôle local indépendant.
- **Cas synthétiques en Python** — conservation de doublons et de lignes invalides, virgule entre guillemets, erreur UTF-8, largeur incorrecte, fichier absent, en-tête incorrect et fichier vide.
- **Simulation des appels Spark et Delta** — chargement initial, rejeu identique sans écriture, refus d’un contenu divergent de même volume et reprise d’une cible manquante. PySpark est absent de l’environnement local. Les résultats Delta réels restent à valider dans Databricks.
- **Registre qualité** — aucune nouvelle anomalie constatée sur ces contrôles. Consigner les cinq codes avec zéro initial comme point de vigilance pour Silver. Le contrôle des codes à deux chiffres est spécifique au lot fourni.

## Validation dans Databricks Free Edition le 14 décembre 2026

Le notebook consolidé `VoltaNord_Bronze_03_09` a exécuté les cellules du notebook 03 sur Serverless. Les contrôles ont confirmé 50 départements et 12 stations, sans rejet. Les deux tables étaient en version Delta 0 au contrôle global. Voir le [bilan Bronze](bronze_04_09.md).

## Déploiement dans Databricks Free Edition

1. Dans Catalog Explorer, ouvrir `workspace.raw.voltanord_sources`. Créer le sous-dossier `referentiels` et y téléverser les deux fichiers originaux directement, sans conversion. Vérifier les droits de lecture du volume, d’écriture pour le téléversement et de création, lecture et modification des tables dans le schéma Bronze.
2. Importer le notebook Python dans Workspace, sélectionner Serverless Compute et exécuter la première cellule. Vérifier les deux widgets préremplis.

   | Widget | Valeur |
   |---|---|
   | `target_catalog` | `workspace` |
   | `source_directory` | `/Volumes/workspace/raw/voltanord_sources/referentiels/` |

3. Exécuter toutes les cellules. Vérifier les volumes 50 et 12, les 12 régions par table et les compteurs d’écart à zéro. Exécuter les requêtes suivantes et relever la dernière version de chaque table. Les commandes d’historique sont à consulter dans un espace habilité, sans diffuser les métadonnées utilisateur.

```sql
SELECT COUNT(*) AS lignes, COUNT(DISTINCT code_departement) AS departements,
       COUNT(DISTINCT code_region) AS regions, COUNT_IF(parse_status = 'ERROR') AS rejets
FROM workspace.bronze.ref_departements_regions;

SELECT COUNT(*) AS lignes, COUNT(DISTINCT num_poste) AS stations,
       COUNT(DISTINCT code_region) AS regions, COUNT_IF(parse_status = 'ERROR') AS rejets
FROM workspace.bronze.ref_stations_meteo;

DESCRIBE HISTORY workspace.bronze.ref_departements_regions LIMIT 1;
DESCRIBE HISTORY workspace.bronze.ref_stations_meteo LIMIT 1;
```

4. Relancer le notebook complet sans changer les fichiers ni les widgets. Vérifier les deux messages de rejeu identique puis répéter les contrôles SQL. Les nombres de lignes et les versions Delta doivent rester inchangés.
