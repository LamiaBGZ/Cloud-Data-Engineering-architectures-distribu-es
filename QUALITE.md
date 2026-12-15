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
| **Q-04** | `telemetrie` (JSONL gzip) | Lignes JSON corrompues ou illisibles lors de la décompression (`parse_status = 'INVALID_JSON'`). | **410** lignes (sur 1 390 157) | **Quarantaine :** Extraction immédiate et isolation dans une table de quarantaine dédiée avec conservation de la provenance (`source_file`, `source_row`, `raw_payload`, `parse_error`) avant tout calcul d'index. | `notebooks/02_silver/02_silver_telemetrie.py` *(à venir)* |
| **Q-05** | `paiements` (CSV bancaires) | Champ numéro de facture vide (`153` opérations avec statut `OK` et `9` avec statut `REJETE`). | **162** lignes (sur 1 850) | **Quarantaine / Rapprochement conditionnel :** Rapprochement automatique uniquement sur preuve formelle via le libellé ; isolation des rapprochements ambigus ou orphelins en quarantaine métier. | `notebooks/02_silver/03_silver_facturation_crm.py` *(à venir)* |
| **Q-06** | `meteo` (CSV quotidiens) | Présence de mesures vides parmi les champs attendus (`RR` : 18, `FFM` : 18, `TX` : 17, `TM` : 17, `TN` : 14, `INSOLH` : 9) et absence structurelle de la colonne `INSOLH` en janvier-février (`708` lignes). | **57** lignes incomplètes (sur 1 440) | **Conservation `NULL` & Distinction structurelle :** Ne jamais imputer les mesures manquantes par `0` ; distinguer les `57` relevés incomplets de l'absence normale du champ `INSOLH` avant mars 2026. | `notebooks/02_silver/04_silver_meteo_geo.py` *(à venir)* |

---

## Contrôles de non-régression validés

* **Lot 1 — Contrats SCD Type 2 (`workspace.silver.contrats_historique`) :**
  * **600** versions historisées (`443` contrats initiaux au 01/01/2026 + `157` événements CDC distincts).
  * **507** clés `contract_id` distinctes au total (`502` clés encore présentes non supprimées + `5` contrats supprimés).
  * **0** chevauchement d'intervalles (`valid_from` / `valid_to`) et **0** contrat avec plus d'une version courante (`is_current = True`).
  * Rejeu idempotent validé sur deux exécutions consécutives.