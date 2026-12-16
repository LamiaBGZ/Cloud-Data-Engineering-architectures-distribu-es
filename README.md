# VoltaNord Énergie

*Cloud Data Engineering & architectures distribuées — MSc Data, 2e année*

Nous construisons une plateforme de données pour VoltaNord Énergie, un fournisseur fictif d’électricité qui dessert environ 450 clients particuliers et professionnels dans 12 régions de France métropolitaine.

Nous avons chargé les données dans **13 tables Bronze**, normalisé les relevés horaires et reconstitué l’historique des contrats en **Silver**. Nous avons ensuite comparé Delta Lake et Apache Iceberg sur Databricks Free Edition. Notre [ADR 0001](docs/adr/0001-format-de-table.md) propose de conserver Delta Lake pour les traitements quotidiens.

## Nos objectifs

Notre analyse porte sur la période du **1er janvier au 30 avril 2026**. Nous avons aussi conservé les relevés arrivés en mai et les paiements enregistrés jusqu’en juin pour tenir compte des décalages entre consommation, facturation et règlement.

Nous voulons répondre à cinq questions métier tout en protégeant les données personnelles et en assurant la traçabilité des résultats.

- Comment la consommation varie-t-elle selon la région, le jour, le segment de clientèle et la température ?
- Les montants facturés correspondent-ils aux consommations mesurées et aux tarifs applicables ?
- Quelles factures restent impayées après prise en compte des règlements et des rejets ?
- Quels compteurs présentent un comportement inhabituel ?
- Quel était l’état d’un contrat à une date donnée ?

## Nos réalisations

| Étape | Résultats et documentation |
|---|---|
| S1 · Architecture | Nous avons défini [l’architecture cible sur Azure](Rendu/ARCHITECTURE_S1.md). Pour notre environnement Free Edition, nous avons utilisé SQLite et des exports CSV. Le déploiement SQL Azure reste à confirmer. |
| S2 · Bronze | Nous avons conservé **1 397 809 occurrences**, rejets compris. Le [contrôle global](docs/bronze_04_09.md) a confirmé que les versions des 13 tables restaient inchangées après le rejeu des étapes 03 à 08. |
| S3 · Silver | Nous avons obtenu [1 368 170 relevés horaires uniques](notebooks/02_silver/02_silver_telemetrie.py) et [600 versions de contrats](notebooks/02_silver/01_silver_contrats_scd2.py). |
| S4 · Apache Iceberg et ADR | Nous avons réalisé [45 chronométrages sur 6 840 850 lignes](docs/s4-mesures.md). Le tag `adr-0001` identifie notre rendu. |

Dans notre [comparatif Delta, Iceberg et UniForm](notebooks/04_iceberg.py), Delta a été plus rapide pour les insertions, les mises à jour par fusion et les suppressions. Iceberg a été plus rapide pour l’agrégat sur toute la table. Avec [PyIceberg](notebooks/04_iceberg_partitions.py), nous avons aussi vérifié que nous pouvions passer d’un partitionnement mensuel à un partitionnement journalier sans réécrire les fichiers existants.

## Organisation de nos données locales

Nous conservons les données brutes hors de Git. Cette arborescence décrit les sources que nous utilisons en local.

```
voltanord_data/
├── source_relationnelle/        base opérationnelle et scripts SQL
│   ├── voltanord_postgres.sql   PostgreSQL / Azure Database for PostgreSQL
│   ├── voltanord_azuresql.sql   Azure SQL Database / SQL Server
│   └── voltanord.sqlite         même contenu, pour explorer en local
├── landing/                     fichiers bruts déposés par les systèmes sources
│   ├── telemetrie/              relevés horaires des compteurs (JSON Lines gzip)
│   ├── cdc_contrats/            flux de changements de la table contracts (JSON Lines)
│   ├── factures/                exports mensuels de l'outil de facturation (JSON)
│   ├── paiements/               exports bancaires mensuels (CSV)
│   ├── meteo/                   données météo quotidiennes (CSV)
│   └── crm_tickets/             exports du CRM (XML)
└── reference/                   référentiels géographiques et météo
    ├── ref_stations_meteo.csv
    └── ref_departements_regions.csv
```

## Les sources

### 1. Base opérationnelle (relationnel)

Nous avons [exporté et chargé en Bronze](docs/ingestion_relationnelle_bronze.md) les cinq tables `customers`, `sites`, `meters`, `contracts` et `tariffs`.

- Un client possède un ou plusieurs sites de consommation. Un site peut accueillir plusieurs compteurs au fil du temps. Chaque contrat relie un client à un site.
- Nous conservons le PRM du compteur (`meter_id`) sous forme de texte pour préserver ses **14 caractères**.
- Chaque tarif possède une période de validité dont les deux bornes, `valid_from` et `valid_to`, sont incluses.
- Nous disposons d’un état au 30 avril 2026 pour les clients, les sites, les compteurs et les tarifs. Pour les contrats, nous partons de l’état au **1er janvier 2026** et suivons les changements grâce au flux CDC.

### 2. Télémétrie des compteurs (`landing/telemetrie/`)

Nous recevons les relevés horaires de deux concentrateurs, `HE-NORD` et `HE-SUD`. Les fichiers sont classés par **date d’ingestion** selon le modèle `ingest_date=AAAA-MM-JJ/HE-XXX_AAAAMMJJ.jsonl.gz`.

Nous avons identifié deux formats de relevés. Le premier utilise les champs suivants.

| Champ | Description |
|---|---|
| `meterId` | Identifiant du compteur |
| `ts` | Horodatage du relevé |
| `index_kwh` | Index cumulé du compteur, en kWh |
| `power_w` | Puissance moyenne sur l'heure, en W |
| `status` | `OK` ou `ERR` |

Depuis février, le second format utilise notamment `meter_id`, `timestamp` et `readings.index_wh`. En Silver, nous avons harmonisé les horodatages en UTC et converti les index en kWh. Nous calculons la consommation horaire par différence entre deux index successifs du même compteur, en tenant compte des lacunes et des remises à zéro.

### 3. Flux CDC des contrats (`landing/cdc_contrats/`)

Nous avons [ingéré 86 fichiers JSON Lines](docs/ingestion_cdc_contrats_bronze.md) au format de type Debezium. Chaque événement décrit une création (`c`), une modification (`u`) ou une suppression (`d`) dans le champ `op`. Il contient aussi l’horodatage `ts_ms`, l’ordre de validation `source.lsn` et les états `before` et `after`.

Nous avons conservé les 162 occurrences physiques en Bronze. Pour reconstruire l’historique en Silver, nous avons retenu les 157 événements distincts et utilisé le LSN pour les ordonner.

### 4. Factures (`landing/factures/`)

Nous avons conservé les lignes imbriquées (`lines`) de chaque facture dans les quatre exports JSON mensuels. Pour le rapprochement en Gold, nous appliquerons les règles de facturation suivantes.

- La facture couvre les jours du mois pendant lesquels le contrat était en vigueur.
- L’option tarifaire et la puissance sont celles en vigueur en fin de mois.
- Le prix du kWh est celui de `tariffs` au premier jour du mois facturé.
- Les heures creuses vont de **22 h à 6 h**, heure légale française. Les autres heures sont pleines.
- L’abonnement est calculé au prorata selon la formule `kVA × prix_kva_mois × jours facturés / jours du mois`.
- La contribution est de 0,03 € par kWh et la TVA de 20 % du total HT.

### 5. Paiements (`landing/paiements/`)

Nous avons chargé les cinq CSV mensuels en conservant les champs `reference`, `facture`, `date_operation`, `montant`, `moyen` (`PRLV`, `CB`, `VIR`, `CHQ`), `statut` (`OK`, `REJETE`) et `libelle`. Nous avons repéré 162 paiements sans numéro de facture. Leur rapprochement reste à traiter.

### 6. Météo et référentiels (`landing/meteo/` et `reference/`)

Nous avons [vérifié la correspondance](docs/ingestion_referentiels_bronze.md) entre les 12 régions et leurs 12 stations de référence. Les quatre CSV mensuels contiennent les précipitations (`RR`, mm), les températures minimale, maximale et moyenne (`TN`, `TX`, `TM`, °C) et le vent moyen (`FFM`, m/s). Nous avons tenu compte du changement d’ordre des colonnes et de l’apparition du champ `INSOLH` en mars.

### 7. Tickets CRM (`landing/crm_tickets/`)

Nous avons chargé 324 tickets issus de deux versions du format XML. Nous avons conservé la catégorie, le canal, les dates, le texte libre et l’historique des événements de chaque demande.

## Notre suivi de la qualité

Dans notre [registre qualité](QUALITE.md), nous décrivons les anomalies observées, les sources concernées et les volumes touchés. Pour chaque anomalie traitée en Silver, nous précisons la règle appliquée et le fichier de code correspondant.

Sur les 1 390 157 occurrences de télémétrie reçues en Bronze, nous avons isolé 410 lignes JSON illisibles, 951 rejets techniques et 20 626 doublons horaires. Nous retrouvons ainsi les **1 368 170 relevés uniques** de Silver.

## Nos pratiques de travail

- Nous conservons les fichiers de `landing/` intacts pour pouvoir rejouer les traitements depuis les sources.
- Nous vérifions les volumes et les versions Delta pour pouvoir reproduire les chiffres présentés en soutenance.
- Nous préparons un modèle de droits qui empêchera les analystes de lire en clair les noms, adresses électroniques, téléphones, IBAN et dates de naissance.
- Nous compléterons ce README avec la répartition des responsabilités par composant une fois celle-ci confirmée en équipe.

## Nos prochaines étapes

| Séance | Jalon | Travail prévu |
|---|---|---|
| S5 | `v0.4` | Nous orchestrerons les traitements incrémentaux avec Airflow et testerons le rejeu par date. |
| S6 | `v0.5` | Nous construirons les tables Gold et intégrerons les contrôles qualité bloquants au déploiement CI/CD. |
| S7 et S8 | Gouvernance | Nous testerons les droits Unity Catalog, la protection des données personnelles et le lignage. Nous préparerons le glossaire Purview. |
| S9 | `v1.0` | Nous réaliserons le tableau de bord et estimerons le coût mensuel de la plateforme. |
| S10 | Soutenance | Nous présenterons nos résultats et les choix d’architecture qui les rendent reproductibles. |

### Les six tables Gold que nous prévoyons

| Table | Analyse prévue |
|---|---|
| `conso_region_jour` | Consommation en kWh et température moyenne par région et par jour local |
| `thermosensibilite` | kWh supplémentaires par degré de froid, par type de chauffage et segment de clientèle |
| `reconciliation_facturation` | Comparaison des kWh facturés et mesurés ainsi que des prix appliqués et attendus par facture |
| `recouvrement` | Montants dus, payés et restant à payer par facture et par client |
| `anomalies_compteurs` | Compteurs concernés, type d’anomalie et date de début |
| `contrats_historique` | Une ligne par version de contrat, avec ses bornes de validité `valid_from` et `valid_to` |
