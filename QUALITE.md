# Registre Qualité des Données — VoltaNord Énergie

Ce fichier recense les anomalies détectées sur les sources brutes, leur volume exact, les règles de traitement appliquées en couche **Silver** ainsi que les fichiers de code correspondants.  
*Conformément aux règles de gouvernance et de confidentialité du projet, aucun exemple identifiant (client, contrat, compteur, IBAN) n'est inclus dans ce registre.*

---

## Tableau de suivi des anomalies et décisions de traitement

| ID | Source (`workspace.bronze.*`) | Symptôme observé | Volume concerné | Règle appliquée en Silver | Fichier de code concerné |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Q-01** | `cdc_contracts` (Flux Debezium) | Événements CDC reçus en double sur la clé naturelle `(lsn, op, contract_id)`. | **5** lignes (sur 162) | **Quarantaine & Dédoublonnage :** Conservation d'une seule occurrence par `(lsn, op, contract_id)` et isolation des 5 doublons dans `workspace.silver.quarantine_contracts_cdc_doublons` avec traçabilité (`source_file`, `source_row`). | `notebooks/02_silver/01_silver_contrats_scd2.py` |
| **Q-02** | `cdc_contracts` (Flux Debezium) | Désordre chronologique d'arrivée des événements dans les fichiers journaliers (inversions de séquence `source.lsn`). | **11** inversions brutes (**10** après dédoublonnage) | **Correction (Tri strict) :** Tri systématique de l'ensemble du flux par `source.lsn` croissant avant reconstruction de l'historique SCD Type 2. | `notebooks/02_silver/01_silver_contrats_scd2.py` |
| **Q-03** | `cdc_contracts` (Flux Debezium) | Événements de suppression (`op = 'd'`) sur des contrats existants et dates encodées au format entier Debezium (jours depuis Epoch). | **5** contrats supprimés (sur **507** clés historisées $\rightarrow$ **502** clés actives/présentes) | **Historisation SCD Type 2 :** Décodage des dates Debezium et conservation des suppressions logiques dans `workspace.silver.contrats_historique` (`status = 'SUPPRIME'`, `is_deleted = True`) sans perte d'historique ni chevauchement d'intervalles. | `notebooks/02_silver/01_silver_contrats_scd2.py` |
| **Q-04** | `telemetrie` (JSONL gzip) | Lignes JSON corrompues ou illisibles lors de la décompression (`parse_status = 'ERROR'`). | **410** lignes (sur 1 390 157) | **Quarantaine immédiate :** Isolation dans `workspace.silver.quarantine_telemetrie_rejets` avec traçabilité (`source_file`, `source_row`, `raw_payload`, `parse_error`) avant tout parsing. | `notebooks/02_silver/02_silver_telemetrie.py` |
| **Q-05** | `telemetrie` & `meters` (Firmware v1/v2 & CSV) | Hétérogénéité de schéma et d'unités entre `v1` (`meterId`, `ts` local Europe/Paris, `index_kwh`) et `v2` (`meter_id`, `timestamp` ISO UTC, `readings.index_wh` en Wh), et troncature des zéros initiaux sur les PRM numériques (10 à 13 chiffres au lieu de 14). | **450 251** lignes `v2` converties (Wh $\rightarrow$ kWh) ; **268 494** PRM `< 14` chiffres réparés en Silver | **Harmonisation & Réparation :** Conversion `Wh / 1000` pour `v2`, normalisation horaire en UTC (`hour_utc`) et heure légale `Europe/Paris` (grille HC 22h–06h / HP), et re-padding à gauche (`lpad(..., 14, '0')`) sur `telemetrie` et `meters` (`512` compteurs). | `notebooks/02_silver/02_silver_telemetrie.py`<br>`notebooks/02_silver/03_silver_facturation_crm.py` |
| **Q-06** | `telemetrie` (Relevés horaires) | Relevés en erreur avec index absent (`status = 'ERR'`, `index_kwh IS NULL`) et doublons horaires sur un même couple `(meter_id, hour_utc)`. | **951** rejets techniques sans index ; **20 626** doublons horaires | **Quarantaine & Dédoublonnage avant index :** Isolation des `951` relevés sans index (`quarantine_telemetrie_rejets_tech`) et dédoublonnage strict par `(meter_id, hour_utc)` (`20 626` doublons isolés dans `quarantine_telemetrie_doublons`) avant calcul des écarts d'index. | `notebooks/02_silver/02_silver_telemetrie.py` |
| **Q-07** | `telemetrie` (Séquences d'index) | Remises à zéro / remplacements de compteur (`delta < 0`), trous horaires (`> 1h`) et relevés dégradés (`device_status = 'ERR'`). | **3** resets (`< 0`) ; **1 364** ruptures (`> 1h`) ; **159** relevés `ERR` | **Signalement explicite (Flags) :** Conservation des relevés dans `workspace.silver.telemetrie` avec indicateurs booléens (`is_reset`, `is_gap`, `is_device_err`) et mise à `NULL` de `conso_kwh` sur les intervalles discontinus ou inversés. | `notebooks/02_silver/02_silver_telemetrie.py` |
| **Q-08** | `paiements` (CSV bancaires) | Champ numéro de facture vide (`153` opérations avec statut `OK` et `9` avec statut `REJETE`) et dates mixtes (`yyyy-MM-dd` et `dd/MM/yyyy`). | **162** lignes (sur 1 850) | **Rapprochement formel & Typage multi-formats :** Extraction par expression régulière (`FAC-\d{4}-\d{6}`) depuis le libellé bancaire et contrôle d'intégrité référentielle contre `workspace.silver.factures` (`1 688` liens directs + `162` extraits du libellé = **100 %** rapprochés, `0` orphelin) ; normalisation des montants et dates françaises. | `notebooks/02_silver/03_silver_facturation_crm.py` |
| **Q-09** | `meteo` (CSV quotidiens) | Présence de mesures vides parmi les champs attendus (`113` lignes avec au moins une mesure de base manquante parmi `RR, TN, TX, TM, FFM` et `16` lignes avec `INSOLH` vide en mars–avril) et absence structurelle de la colonne `INSOLH` en janvier–février (`708` lignes). | **121** lignes incomplètes (sur 1 440) | **Conservation `NULL` & Distinction structurelle :** Aucune imputation par `0` ; flag `has_insolh_schema` isolant l'absence normale du champ en janvier–février (`708` lignes) et flag `is_incomplete_record` traçant les `121` relevés incomplets (`35` en janv., `23` en févr., `37` en mars, `26` en avril) dans `workspace.silver.meteo`. | `notebooks/02_silver/04_silver_meteo_geo.py` |

---

## Contrôles de non-régression validés

* **Lot 1 — Contrats SCD Type 2 (`workspace.silver.contrats_historique`) :**
  * **600** versions historisées (`443` contrats initiaux au 01/01/2026 + `157` événements CDC distincts).
  * **507** clés `contract_id` distinctes au total (`502` clés encore présentes non supprimées + `5` contrats supprimés).
  * **0** chevauchement d'intervalles (`valid_from` / `valid_to`) et **0** contrat avec plus d'une version courante (`is_current = True`).
  * Rejeu idempotent validé sur deux exécutions consécutives.
* **Lot 2 — Télémétrie horaire (`workspace.silver.telemetrie`) :**
  * **1 390 157** lignes Bronze intégralement comptabilisées (`1 368 170` lignes Silver uniques + `410` rejets JSON + `951` rejets techniques sans index + `20 626` doublons horaires).
  * Unicité stricte garantie sur `(meter_id, hour_utc)` (**0** doublon résiduel).
  * Rejeu idempotent validé sur deux exécutions consécutives.
* **Lot 3 — Référentiels, Facturation, Paiements & CRM :**
  * Référentiels nettoyés et dédoublonnés : **456** clients (`customers`), **502** sites (`sites`), **512** compteurs (`meters` 100 % sur 14 chiffres), **6** grilles tarifaires (`tariffs`).
  * **1 895** factures (`factures`) et **324** tickets CRM (`crm_tickets`) intégrés avec **0** rejet.
  * **1 850** paiements (`paiements`) intégralement rapprochés (`1 688` directs + `162` extraits du libellé, **0** orphelin).
* **Lot 4 — Référentiels Géographiques & Météo :**
  * **50** départements (`ref_departements_regions`), **12** stations météo (`ref_stations_meteo`) et **1 440** relevés quotidiens uniques (`meteo`, **0** rejet).
  * Distinction explicite entre schéma sans `INSOLH` en janvier–février (**708** lignes) et relevés incomplets (**121** lignes : `35` en janvier, `23` en février, `37` en mars, `26` en avril).

---

## S1 · Ce que nous avons relevé avant l’ingestion

Nous avons contrôlé la base SQLite et les référentiels locaux avant le chargement. Nous avons revérifié les six constats ci-dessous le 16 décembre 2026 à partir des sources en lecture seule. Les identifiants S1 distinguent ces observations des règles Q-01 à Q-09 du suivi Silver. Une même ligne peut relever de plusieurs règles.

Les contrôles sont décrits dans [l’audit initial](Rendu/audit_qualite.py). Nous avons conservé les valeurs d’origine dans Bronze. La dernière colonne distingue les traitements présents dans le [notebook Silver des référentiels](notebooks/02_silver/03_silver_facturation_crm.py) des vérifications qui restent à faire.

| ID | Source et constat | Volume | Traitement et suivi |
|---|---|---:|---|
| S1-01 | `meters` · Date de retrait antérieure à la date d’installation | 1 compteur sur 512 | Silver convertit les dates. Nous devons encore isoler cette incohérence et vérifier les dates avant d’exploiter la période. |
| S1-02 | `customers` · Espaces en début ou fin d’adresse électronique | 18 lignes sur 456 | Silver retire les espaces périphériques avec `trim`. |
| S1-03 | `customers` · Présence de majuscules dans l’adresse électronique | 20 lignes sur 456 | Silver applique `lower` après `trim`. Les deux comptages peuvent se recouper. |
| S1-04 | `meters` · Périodes d’installation qui se chevauchent sur un même site | 10 paires | Nous comparons les périodes deux à deux, bornes incluses, avec une fin ouverte si le retrait est absent. Nous devons vérifier les remplacements avant toute exclusion. |
| S1-05 | `sites` · Libellé de région sans correspondance exacte après suppression des espaces périphériques et comparaison sans distinction de casse | 351 lignes sur 502 | Silver nettoie le libellé et extrait le code département. Nous devons encore valider les variantes de noms avec le référentiel. Ces écarts ne prouvent pas que 351 sites sont mal localisés. |
| S1-06 | `sites` · Code postal renseigné qui ne comporte pas exactement cinq chiffres | 17 lignes sur 502 | Silver retire les espaces et complète à gauche les codes numériques de 1 à 5 chiffres. Le nombre de codes encore invalides après traitement reste à mesurer. |

## S2 · Conservation et traçabilité dans Bronze

Nous avons conservé les occurrences physiques, y compris les doublons et les rejets. Les références Q renvoient au tableau Silver en début de registre. Les changements de format sont des points de vigilance à l’ingestion.

| Source | Observation à l’arrivée | Décision Bronze et code |
|---|---|---|
| Base relationnelle | 1 919 lignes dans cinq tables. Les 443 contrats décrivent l’état au 1er janvier 2026, les autres tables celui du 30 avril. | Nous avons distingué les valeurs SQL nulles des chaînes vides lors de [l’export](src/export_relationnel_sqlite.py), puis conservé les champs en texte, la date du lot, le fichier et l’horodatage dans [l’ingestion relationnelle](notebooks/01_bronze/01_ingestion_relationnelle.py). |
| Contrats CDC · Q-01 à Q-03 | 86 fichiers, 162 occurrences, 157 événements distincts. Les 5 répétitions concernent 4 créations et 1 modification. Nous avons relevé 11 baisses de LSN entre lignes consécutives, fichiers triés par nom, et 5 suppressions. | Le [lecteur CDC](notebooks/01_bronze/02_ingestion_cdc_contrats.py) conserve le JSON brut, les images avant et après, le fichier et le numéro de ligne. Aucune suppression ni déduplication en Bronze. Aucun rejet de parsing. |
| Référentiels | 50 départements et 12 stations couvrent les mêmes 12 régions. Cinq codes département commencent par zéro. | Le [lecteur des référentiels](notebooks/01_bronze/03_ingestion_referentiels.py) conserve les codes en texte et les octets de chaque ligne. Aucun rejet ni doublon de clé. |
| Météo · Q-09 | 121 lignes avec au moins une mesure vide attendue sur 1 440 (`113` sur les 5 mesures de base et `16` sur `INSOLH` en mars–avril). La colonne `INSOLH` est structurellement absente des 708 lignes de janvier et février. | `csv_records` lit les colonnes par nom malgré leur réorganisation en mars. Nous distinguons un champ vide d’une colonne absente, sans remplacement par zéro. |
| Paiements · Q-08 | Sur 1 850 opérations, 162 n’ont pas de numéro de facture, dont 153 acceptées et 9 rejetées par la banque. | `csv_records` conserve le champ vide, le statut et le libellé pour le rapprochement Silver. Aucun rejet de lecture CSV. |
| Factures | 1 895 factures dans quatre tableaux JSON mensuels, sans rejet de parsing. | `invoices` conserve une occurrence par facture et ses lignes imbriquées. Les originaux restent dans le volume. |
| Tickets CRM | 251 tickets XML v1 et 73 tickets v2, sans rejet de parsing. | `tickets` conserve les espaces de noms, les structures client propres aux deux versions et les historiques. Nous excluons les textes libres du registre. |
| Télémétrie · Q-04 à Q-07 | 250 fichiers gzip contenant 939 496 lignes v1, 450 251 lignes v2 et 410 lignes JSON illisibles. | `unpack` conserve les octets, la provenance et le format détecté. Les 410 lignes illisibles portent le motif `INVALID_JSON`. Les 951 rejets techniques et 20 626 doublons horaires sont identifiés ensuite en Silver. |

Les fonctions `csv_records`, `invoices`, `tickets` et `unpack` figurent dans le [notebook Bronze 04 à 08](notebooks/01_bronze/04_08_ingestion_landing.py). Les [tests locaux](tests/test_bronze_landing.py) vérifient les volumes et la conservation des rejets, notamment la restitution des octets décompressés de télémétrie.

### Contrôles de non-régression Bronze du 14 décembre 2026

Nous avons vérifié **13 tables Delta et 1 397 809 occurrences**. Le total inclut les rejets et additionne différentes granularités. Il sert au contrôle technique du lot.

| Contrôle | Résultat observé |
|---|---|
| [Rejeu CDC](docs/ingestion_cdc_contrats_bronze.md) | 162 occurrences après deux exécutions. Une seule transaction Delta, en version 0. Les cinq répétitions existaient dans les fichiers sources. |
| [Rejeu des référentiels](docs/ingestion_referentiels_bronze.md) et [des étapes 04 à 08](docs/bronze_04_09.md) | Les sept tables rejouées ont conservé leur contenu et leurs multiplicités. Les empreintes SHA-256 des fichiers et les positions physiques permettent de détecter un lot divergent. |
| [Contrôle global 09](notebooks/01_bronze/09_controles_bronze.py) | Volumes, fichiers et horodatages conformes. Les 13 versions Delta sont restées à 0. Les six tables relationnelles et CDC ont uniquement été consultées pendant ce dernier rejeu. |

### Point de suivi sur la provenance CDC

Le notebook Bronze produit `source_line`. Le [notebook Silver des contrats](notebooks/02_silver/01_silver_contrats_scd2.py) recherche `source_row` et génère un identifiant si cette colonne manque. Cet identifiant ne garantit pas la position d’origine dans le fichier. Nous devons aligner ces champs pour reproduire l’ordre physique en Silver. Les 11 inversions brutes de Q-02 ont été recomptées directement dans les fichiers sources.