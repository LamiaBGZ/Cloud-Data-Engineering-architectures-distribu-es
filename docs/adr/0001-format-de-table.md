# ADR 0001 · Format de table pour VoltaNord

**Statut proposé** · 16 décembre 2026 · Équipe VoltaNord Énergie

## Contexte et critères

La télémétrie arrive en retard et exige des corrections horaires. Le flux quotidien doit pouvoir rejouer ses écritures sur Databricks Free Edition. Bronze et Silver utilisent déjà Delta. Nous privilégions, dans cet ordre, les mises à jour et l’exploitation sur Serverless, les lectures par compteur et par jour, puis la portabilité vers un second moteur. Aucun consommateur externe n’est encore identifié.

## Options et mesures

Médianes en secondes de trois essais par opération sur **6 840 850 lignes**, mesurées le 16 décembre dans `workspace.perf.mesures`. [Protocole, commandes, identifiants et résultats PyIceberg](../s4-mesures.md).

| Opération | Delta | Iceberg managé | Delta + UniForm |
|---|---:|---:|---:|
| Création CTAS | 6,3407 | 6,1937 | 7,2560 |
| Un compteur | 0,7130 | 1,1915 | — |
| Journée du 5 mars | 0,6624 | 0,6446 | — |
| Agrégat global | 0,7220 | 0,5489 | — |
| INSERT | 1,9141 | 2,5515 | — |
| MERGE | 2,7360 | 3,6584 | — |
| DELETE | 1,1947 | 2,3684 | — |

UniForm a été testé à la création uniquement. Les deux séries utilisent la même source Silver v5, mais les exécutions sont successives et le cache n’est pas maîtrisé. Le MERGE réécrit une puissance identique. Ces durées caractérisent cet atelier et ne prédisent pas un traitement de production.

## Décision proposée

**Conserver Delta pour Bronze, Silver et Gold.** Les trois écritures et la lecture d’un compteur sont plus rapides dans ce test. Delta conserve le suivi des lignes et les vecteurs de suppression avec le clustering, deux options que nous avons dû désactiver pour Iceberg managé. La continuité avec les tables existantes évite une migration.

## Conséquences et réexamen

Nous acceptons une lecture globale plus lente et une dépendance aux fonctionnalités Delta. L’équipe surveillera les petits fichiers, la rétention et le coût des réécritures. Si un moteur externe doit lire les données, tester d’abord UniForm sur les tables concernées et vérifier la fraîcheur des métadonnées. Si plusieurs moteurs doivent écrire ou si les analyses globales dominent, réévaluer Iceberg avec des essais concurrents et des corrections réelles. L’évolution des partitions démontrée dans PyIceberg reste distincte du test managé.
