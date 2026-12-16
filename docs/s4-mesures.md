# S4 · Preuves et reproduction des mesures

Support de cours « Apache Iceberg et ADR », diapositives 32 à 49. Exécution du 16 décembre 2026 dans le dossier VoltaNord, Databricks Free Edition, Serverless, UTC. Code Silver issu de `2450540`.

## Protocole et résultats

1. Exécuter [04_iceberg](../notebooks/04_iceberg.py) en mode `complet`. Le notebook lit une version fixe de `workspace.silver.telemetrie` au démarrage. Pour reproduire strictement le lot mesuré, vérifier que la version est 5 ou fixer `version = 5` avant la lecture si cet historique reste disponible. Les 1 368 170 mesures sont recopiées cinq fois avec des suffixes de compteur distincts. La vue temporaire contient meter_id, ts_utc, index_kwh et power_w.
2. Chaque création utilise une nouvelle cible dans `workspace.perf`, avec clustering sur meter_id et ts_utc. Le premier exemplaire sert aux opérations suivantes. Les deux autres restent dans perf. Les relances créent des noms suffixés et augmentent le stockage. Réserver les accès aux membres habilités, car les identifiants restent présents.
3. Chaque essai mesure avec perf_counter le temps côté client jusqu’à collect(). Lectures du premier compteur par ordre lexical, du 5 mars UTC et de la table entière. Chaque cycle ajoute les 57 305 lignes du 5 mars décalées de 150 jours, fusionne le 5 mars sur compteur et instant, puis supprime exclusivement le 2 août synthétique. Le contrôle vérifie que cette date est initialement vide et que la taille initiale est retrouvée après chaque cycle.
4. Le premier notebook Databricks `04_iceberg` a enregistré Delta et UniForm. Iceberg a refusé les trois créations avec le code `MANAGED_ICEBERG_ATTEMPTED_TO_ENABLE_CLUSTERING_WITHOUT_DISABLING_DVS_OR_ROW_TRACKING`. La reprise `04_iceberg_managed` correspond au mode `iceberg` du script local corrigé. Les propriétés `delta.enableDeletionVectors=false` et `delta.enableRowTracking=false` sont limitées aux nouvelles tables Iceberg. Voir les [conditions d’erreur Databricks](https://docs.databricks.com/aws/en/error-messages/error-classes#managed_iceberg_attempted_to_enable_clustering_without_disabling_dvs_or_row_tracking). Les échecs ne sont pas chronométrés comme des succès.

### Vérifier les 45 chronométrages et les 15 médianes

```sql
SELECT format, operation, count(*) AS essais, count(DISTINCT essai) AS essais_distincts,
       round(percentile(secondes, 0.5), 4) AS mediane_s,
       array_sort(collect_list(named_struct('essai', essai, 'secondes', secondes))) AS details
FROM workspace.perf.mesures
WHERE silver_version = 5 AND
  ((run_id = 'bc8945a6e6af' AND format IN ('delta','uniform'))
   OR (run_id = 'dc67277b82d7' AND format = 'iceberg'))
GROUP BY format, operation ORDER BY format, operation;
```

Pour une nouvelle campagne, remplacer les identifiants par celui du mode complet. [Médianes observées et arbitrage](adr/0001-format-de-table.md).

### Inspection des tables après les essais

Les quatre commandes ont fonctionné sur les trois tables. Exécuter également ces commandes avec `tele_delta` et `tele_uniform`.

```sql
DESCRIBE DETAIL workspace.perf.tele_iceberg;
DESCRIBE EXTENDED workspace.perf.tele_iceberg;
DESCRIBE HISTORY workspace.perf.tele_iceberg;
SHOW TBLPROPERTIES workspace.perf.tele_iceberg;
```

| Table | Fichiers actifs | Octets selon DETAIL | Entrées HISTORY |
|---|---:|---:|---:|
| tele_delta | 2 | 58 810 098 | 10 |
| tele_iceberg | 2 | 58 277 675 | 10 |
| tele_uniform | 1 | 58 369 058 | 1 |

Iceberg utilise Zstandard pour Parquet et gzip pour les métadonnées. UniForm reste une table Delta avec column mapping par nom, deletion vectors désactivés, `delta.enableIcebergCompatV2=true` et `delta.universalFormat.enabledFormats=iceberg`. La lecture depuis un moteur tiers reste à tester. EXTENDED indiquait 7 012 765 lignes pour Delta et Iceberg après les ajouts. Le COUNT réel vérifié après suppression vaut 6 840 850. Ne pas utiliser cette statistique de catalogue comme comptage logique.

## Laboratoire indépendant PyIceberg

Exécuter [04_iceberg_partitions](../notebooks/04_iceberg_partitions.py) séparément. Le catalogue SQLite vit dans la session. Le volume contient l’entrepôt `/Volumes/workspace/perf/iceberg/entrepot/9c1cb2488a37`. La source Silver v5 est filtrée sur les compteurs finissant par 7. Le filtre de lecture porte uniquement sur ts_utc.

| Spécification | Période | Fichiers | Lignes | Scan du 15 du premier mois |
|---|---|---:|---:|---|
| 1 · mois | janvier et février | 2 | 70 685 | 1 fichier, 36 248 lignes candidates |
| 2 · jour | mars et avril | 61 | 81 959 | 1 fichier, 1 319 lignes candidates |

Les deux chemins mensuels existent encore après le changement de partition. Le scan du 15 janvier conserve le même résultat de planification. Les lignes candidates correspondent aux fichiers sélectionnés avant filtrage fin. Le premier snapshot `3266858899899895077` relit 70 685 lignes, le second `8626145952287939586` en relit 152 644. Cinq fichiers metadata.json, deux listes de manifestes et deux manifestes Avro ont été observés. La spécification 0 initiale est vide.
