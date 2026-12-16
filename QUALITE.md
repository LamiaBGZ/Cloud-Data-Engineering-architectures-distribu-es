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
| **Q-09** | `meteo` (CSV quotidiens) | Présence de mesures vides parmi les champs attendus (`RR` : 18, `FFM` : 18, `TX` : 17, `TM` : 17, `TN` : 14, `INSOLH` : 9) et absence structurelle de la colonne `INSOLH` en janvier-février (`708` lignes). | **57** lignes incomplètes (sur 1 440) | **Conservation `NULL` & Distinction structurelle :** Ne jamais imputer les mesures manquantes par `0` ; distinguer les `57` relevés incomplets de l'absence normale du champ `INSOLH` avant mars 2026. | `notebooks/02_silver/04_silver_meteo_geo.py` *(à venir)* |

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