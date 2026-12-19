#### 2.19.0

- les données SIRENE et COG sont stockées et récupérées en priorité depuis S3
- `scrap_appels_doffres_closed` s'exécute en prod sur une instance Scaleway éphémère **sans volume** Block Storage

##### 2.18.2

- les ressources de scrap attribution écrasent les ressources mensuelles existantes plutot que d'en créer de nouvelles
- meilleure gestion de la programmation des scraps d'appels d'offres
- renommage logique des déploiements et des flows

##### 2.18.1

- Correction d'un bug de duplication des données lié à #205
- Les marchés sans date de notification ont `ajoute_le` égal à `modification_ajoutee_le`

#### 2.18.0

- Téléchargements des données d'appels d'offres du BOAMP (XML) et du JOUE (XML) (deao-processing)
- Ajout des colonnes `ajoute_le` et `modification_ajoutee_le` afin d'horodater l'ajout de nouveaux marchés et modifications de marchés au dataset

#### 2.17.0

- Meilleure casse et accentuation des noms d'acheteurs et de titulaires issus de SIRENE (unités légales et établissements) ([#167](https://github.com/ColinMaudry/decp-processing/issues/167)).
- Passage de Prefect 3.7.0 à 3.9.1
- Invocation de serveurs éphémères pour le traitement ([#189](https://github.com/ColinMaudry/decp-processing/issues/189))
- Correction du hook d'alerte email en cas d'erreur
- Divers : migration des derniers usages de l'API polars 1 (`pl.count()`, `check_dtype`) vers polars 2, tests de jointures insensibles à l'ordre des lignes
- Ajout des données d'EDF (mais beaucoup sont caviardées) ([#195](https://github.com/ColinMaudry/decp-processing/issues/195))
- Compression de decp.csv de façon à éviter les time out lors de l'upload sur data.gouv.fr

#### 2.16.0

- Données AIFE : prise en compte du champ source quand il est rempli (ex : _aife_dume_atline_ plutot que _aife_dume_)
- Correction d'un dédoublonnage manquant : une même version de marché (même `uid`, `titulaire`, `dateNotification`) rapportée par plusieurs ressources d'un même jeu de données (ex. scrapes DUME mensuels) avec des `objet` ne différant que par du whitespace échappait au dédoublonnage
- Détection des montants anormaux ([#174](https://github.com/ColinMaudry/decp-processing/issues/174)) : les groupes de pairs du Signal A sont désormais stratifiés par nombre de titulaires , pour ne plus comparer les marchés à plusieurs titulaires.
- Rattrapage des petits fichiers publiés par l'AIFE et mis en cache ([#199](https://github.com/ColinMaudry/decp-processing/issues/199))
- Réparation du scrap marches-securises [#198](https://github.com/ColinMaudry/decp-processing/issues/198)

#### 2.15.0

- Ajout des labels des entreprises `titulaire_labels` et `acheteur_labels` — Bio, RGE, ESS, Association, Qualiopi, SIAE, Avocat, Achats responsables ([#190](https://github.com/ColinMaudry/decp-processing/issues/190)).
- Retry sur les téléchargements SIRENE du prétraitement mensuel (unités légales, établissements)
- Correction du type déclaré de `acheteur_id`, `titulaire_id` et `lieuExecution_code` dans le schéma publié (`schema.json`) : `string` au lieu de `integer`.
- Correction de l'ordre des champs dans le schéma publié

#### 2.14.0 2026-08-17

- Application du nouveau format d'`uid` afin de réduire la suppression de faux doublons (`acheteur_id` + `id` + `_` + `codeCPV`) ([#186](https://github.com/ColinMaudry/decp-processing/issues/186))

##### 2.13.1

- Ajout de naf_libelles.csv
- Ajout de logs sur les stats des colonnes (% null, nombre de valeurs uniques)
- Polars 1.36.1 => 1.43.0
- Barrière de matérialisation des données dans la combinaison des données d'un marché entre les datasets

### 2.13.0

- Ajout des données de [Medialex](https://www.data.gouv.fr/datasets/donnees-essentielles-medialex-fr)
- Signalisation des montants suspects et aberrants ([#174](https://github.com/ColinMaudry/decp-processing/issues/174))
- Ajout des codes et libellés NAF des titulaires (`titulaire_activite_code`, `titulaire_activite_libelle`)
- Ajout de la population des acheteurs (communes), merci Datactivist pour [ce précieux jeu de données](https://www.data.gouv.fr/datasets/identifiants-des-collectivites-territoriales-et-leurs-etablissements)
- Correction des probabilités NAF/CPV, qui étaient faussées dans le fichier publié `probabilites_naf_cpv.csv` ([#142](https://github.com/ColinMaudry/decp-processing/issues/142))
- Correction d'une démultiplication des lignes titulaires (et de NAF croisés entre cotraitants) pour les marchés à plusieurs titulaires de codes NAF différents
- Consolidation d'une même version de marché présente dans plusieurs jeux de données source : fusion des champs (complétude puis récence) et des titulaires, avec estampille de la source `decp_colmo` pour les lignes issues de ce mélange ([#186](https://github.com/ColinMaudry/decp-processing/issues/186))
- Ajout du code CPV à l'`uid` interne (`acheteur_id` + `id` + `_` + `codeCPV`) pour distinguer les contrats différents qui partagent le même `id` acheteur et éviter qu'ils ne s'écrasent mutuellement pendant le traitement. ⚠️ Ce changement n'est pour l'instant appliqué qu'en **interne** : l'`uid` publié conserve l'ancien format (`acheteur_id` + `id`). Le nouveau format sera publié plus tard, en **août**, pour laisser aux réutilisateurs le temps de s'adapter ([#186](https://github.com/ColinMaudry/decp-processing/issues/186))
- Réduction de l'empreinte mémoire du traitement (détection des anomalies de montant, calcul des doublons entre sources, probabilités NAF/CPV)
- Barrière de matériali189-scaleway-ephemeresation sur disque après la consolidation des marchés, pour éviter que son pic mémoire s'additionne avec celui de l'enrichissement SIRENE (OOM) ([#186](https://github.com/ColinMaudry/decp-processing/issues/186))
- Correction d'une démultiplication résiduelle des titulaires dans la détection d'anomalies : la re-jointure des titulaires s'appuie désormais sur l'identité complète de la version de marché, évitant le croisement des titulaires entre contrats distincts partageant le même (uid, modification_id) ([#186](https://github.com/ColinMaudry/decp-processing/issues/186))
- Durcissement de get_from_s3, avec `timeout` et `retry`

#### 2.12.1 2026-06-07

- Suppression des entrées sans titre du schéma de données

### 2.12.0 2026-06-05

- Ajout de nouvelles sources de données :
  - Modula :
    - <www.proxilegales.fr>
    - <www.marches-demat.com>
    - <www.laprovencemarchespublics.com>
    - <www.corsematinmarchespublics.com>
    - <www.achatspublicscorse.com>
    - <www.marchespublics.pro>
    - <www.antilles-legales.fr>
    - <www.guyane-legales.fr>
  - alsacemarchespublics.eu
  - Eurométropole de Strasbourg
  - Ville de Strasbourg
- Meilleur gestion du tampon d'ingestion XML qui ne voyait pas les petits fichiers

### 2.11.0 2026-06-02

- Utilisation du [géocodage de Géoplateforme (IGN)](https://cartes.gouv.fr/aide/fr/guides-utilisateur/utiliser-les-services-de-la-geoplateforme/geocodage/) au lieu des données SIRENE géocodées d'Etalab, qui ne sont plus publiées
- Fiabilisation du scrap de marchés-sécurisés
- Adaptation de la coroutine à python 3.14

#### 2.10.2 2026-03-19

- Ajout des valeurs valides (`enum`) dans le schéma pour chaque champ (si applicable)

#### 2.10.1 2026-03-12

- Support de plus d'acheteurs pour `acheteur_categorie`

### 2.10.0 2026-03-12

- Ajout du champ `acheteur_categorie` qui indique la catégorie d'acheteur : Commune, Comm. de communes, Département, Département outre-mer, Région, État, Établissement hospitalier.

#### 2.9.1 2026-01-02

- Normalisation des codes CPV (`codeCPV`) : les codes de moins de 8 caractères sont terminés par des "0", les codes de plus de 8 caractères sont raccourcis. Le numéro de contrôle à la fin des code était déjà supprimé.

### 2.9.0 2026-01-29

- Ajout du champ `type` qui indique le type de marché : fournitures, services ou travaux (dérivé du code CPV)
- `distance` renommé `titulaire_distance` par cohérence, cette donnée étant liée au titulaire, et un marché peut avoir plusieurs titulaires

### 2.8.0 2026-01-23

- Ajout du champ `titulaire_categorie` (PME, ETI, GE)
- Publication de statistiques sur les marchés publics ([statistiques_marches.json](https://www.data.gouv.fr/datasets/donnees-essentielles-de-la-commande-publique-consolidees-format-tabulaire?resource_id=0ccf4a75-f3aa-4b46-8b6a-18aeb63e36df))
- Publication de statistiques sur les doublons entre sources de données ([statistiques-doublons-sources.parquet](https://www.data.gouv.fr/datasets/donnees-essentielles-de-la-commande-publique-consolidees-format-tabulaire?resource_id=a545bf6c-8b24-46ed-b49f-a32bf02eaffa))
- Ignorer les petits fichiers vides (< 180 octets)

#### 2.7.1

- Gestion des datasets dépubliés par leur propriétaire (arrêt du workflow pour ne pas écraser les données de prod et pouvoir en extraire les données à présent indisponibles)

### 2.7.0

- Remplacement des guillemets simples par des apostrophes dans "objet"
- Ajout des données de l'API DUME (code source `scrap_aife_dume`) ([#144](https://github.com/ColinMaudry/decp-processing/issues/144))
- Ajout des données du profil d'acheteur Klekoon (code source `scrap_klekoon`) ([#71](https://github.com/ColinMaudry/decp-processing/issues/71))

#### 2.6.4 2025-12-19

- Tri et numérotation des modifications après la concaténation plutôt que par ressource, pour réduire le nombre de doublons ([#156](https://github.com/ColinMaudry/decp-processing/issues/156))
- Utilisation du logger de prefect plûtot que `log_prints=True` ([#94](https://github.com/ColinMaudry/decp-processing/issues/94))

#### 2.6.3 2025-12-16

- Téléchargement des ressources plus résilient aux erreurs ([tenacity](https://tenacity.readthedocs.io/en/latest/))
- Téléchargement des données établissements plus résilient aux erreurs ([tenacity](https://tenacity.readthedocs.io/en/latest/))

#### 2.6.2 2025-12-15

- Réduction du nombre de tâches prefect pour réduire la charge sur la BDD et la latence
- Utilisation du multithreading standard de Python plutôt que celui de Prefect
- Le nom d'établissement n'est ajouté entre parenthèses que s'il est différent de celui de l'unité légale

#### 2.6.1 2025-12-14

- Séparation des fichiers de référence et des fichiers de données
- Réorganisation des variables d'environnement
- Correction de certains imports de modules

### 2.6.0 2025-12-12

- Abandon des données consolidées par le MINEF, récupération des données à la source ([#151](https://github.com/ColinMaudry/decp-processing/issues/151))
  - Xmarchés
  - AWS (officiel et legacy)
  - PES marché (avant et après 2024)
  - Dematis / e-marchespublics
- Ajout du champ `dureeRestanteMois` ([#135](https://github.com/ColinMaudry/decp-processing/issues/135))
- Amélioration des noms des titulaires (personnes physiques et non-diffusibles) ([#145](https://github.com/ColinMaudry/decp-processing/issues/145))
- Ajout de nombreux tests unitaires
- Amélioration de la gestion des modifications ([#148](https://github.com/ColinMaudry/decp-processing/issues/148))
- Traitement des ressources en parallèle ([#113](https://github.com/ColinMaudry/decp-processing/issues/113))
- Optimisation de la consommation de mémoire (matérialisation en parquet) ([#153](https://github.com/ColinMaudry/decp-processing/issues/153))
- Résilience contre les erreurs pendant get_clean (seule la ressource échoue, pas tout le process)
- Mise en place d'un système de cache custom (parquet)
- Protection contre la publication par erreur sur data.gouv.fr ([ffaf0535](https://github.com/ColinMaudry/decp-processing/commit/ffaf0535))
- Utilisation de polars 1.35.2 plutôt que 1.36.1 qui semble ne pas marcher avec polars-ds

### 2.5.0 2025-11-21

- Amélioration de la conso mémoire de la correction des titulaires ([#146](https://github.com/ColinMaudry/decp-processing/issues/146))
- Vérfication de la structude des données scrapées (AWS)
- Gestion propre des erreurs 429 Too Many Redirects ([6fbd71e0](https://github.com/ColinMaudry/decp-processing/commit/6fbd71e0bca0534ee360dc172f3565607dac5bef))
- Skipper et non fail les ressources qui ne sont conformes à aucun schéma (2019 ou 2022)

#### 2.4.3 2025-11-14

- Stabilisation du scrap AWS (mais c'est pas encore ça) ([#143](https://github.com/ColinMaudry/decp-processing/issues/143))
- Ajout du nombre de marchés dans les stats NAF/CPV ([#142](https://github.com/ColinMaudry/decp-processing/issues/142))

#### 2.4.2 2025-11-12

- Correction des montants de marchés supérieurs à 99 milliards, ramenés à 12,311111111 milliards

#### 2.4.1 2025-11-06

- Correction des imports de modules

## 2.4.0 2025-11-05

- Ajout d'une colonne `distance` pour indiquer la distance en kilomètres entre l'acheteur et le titulaire ([#138](https://github.com/ColinMaudry/decp-processing/issues/138)) (financé par [Odialis](https://www.odialis.fr))
- Ajout de colonnes commune, région et département (nom et code) pour les acheteurs et les titulaires basés en France ([#140](https://github.com/ColinMaudry/decp-processing/issues/140)) (financé par [Odialis](https://www.odialis.fr))
- Ajout de la génération d'un fichier de probabilités de code CPV par code NAF ([#142](https://github.com/ColinMaudry/decp-processing/issues/142), voir [probabilites_naf_cpv.csv](https://www.data.gouv.fr/datasets/donnees-essentielles-de-la-commande-publique-consolidees-format-tabulaire/#/resources/b6a502cd-560b-4350-a146-e837692f4b66)) (financé par [Odialis](<(https://www.odialis.fr)>))

#### 2.3.4 2025-10-24

- Correction du nettoyage des backslash AWS

#### 2.3.3 2025-10-21

- Regex générique pour corriger les problèmes d'échappements dans le JSON AWS

#### 2.3.2 2025-10-20

- Remplacements de texte pendant le scraping AWS pour produire du JSON valide

#### 2.3.1 2025-10-20

- stabilisation du scrap de marche-securises.fr (si `parse_result_page()` échoue)
- remplacements dans les données AWS pour redresser le JSON invalide (guillemets, etc.)

## 2.3.0 2025-10-19

- scraping des données DECP de marches-oublics.infos (AWS) ([#118](https://github.com/ColinMaudry/decp-processing/issues/118))
- ajout des [données AWS scrapées](<(https://www.data.gouv.fr/datasets/68caf6b135f19236a4f37a32/)>) à la consolidation
- ajout des[données officielles AWS](https://www.data.gouv.fr/datasets/declaration-des-donnees-essentielles-avenue-web-systemes/) (a priori incomplètes) à la consolidation
- scripts de scrap plus flexibles

#### 2.2.1 2025-10-18

- Nettoyage des "" id et acheteur_id avant filtrage et uid
- Ne pas parser une page qui retourne None (scrap)

## 2.2.0 2025-10-18

- Extension du timeout pour la publication de nouvelles ressources sur data.gouv.fr
- Correction des titulaires null en cascade pour un marché et ses modifications
- Possibilité d'exclure des ressources ou de solo un dataset depuis .env
- Renommage atomique de decp.parquet pour facilité sa lecture par decp.info
- Support des marchés vides (marches-securises.fr)

#### 2.1.3 2025-10-14

- Exclusion de marches-securises.fr de la consolidation le temps de le réparer

#### 2.1.2 2025-10-13

- Solutionnage des blocs titulaires vides ([#131](https://github.com/ColinMaudry/decp-processing/pull/131)) merci [imanuch](https://github.com/imanuch) !

#### 2.1.1 2025-10-13

- Stabilisation du scraping de marches-securises.fr
- Amélioration du rendu des messages de release

## 2.1.0 2025-10-13

- scraping des données DECP de [marches-securises.fr](https://www.data.gouv.fr/datasets/donnees-essentielles-de-la-commande-publique-de-marches-securises-fr/) ([#111](https://github.com/ColinMaudry/decp-processing/issues/111))
- ajout des données de marches-securises.fr aux données consolidées ([#111](https://github.com/ColinMaudry/decp-processing/issues/111))

#### 2.0.5 - 2025-10-08

- correction des NaN dans les données consolidées par le MINEF ([#127](https://github.com/ColinMaudry/decp-processing/issues/127))
- auto-release à chaque fois que je push un tag

#### 2.0.4 - 2025-10-04

- nettoyage montant invalide de marché ([#125](https://github.com/ColinMaudry/decp-processing/issues/125))
- publication du schéma au format [TableSchema](https://specs.frictionlessdata.io/table-schema) ([#126](https://github.com/ColinMaudry/decp-processing/issues/126))
- amélioration des noms de colonnes dans le schéma pour les GUIs (`title`, `short_name`)

#### 2.0.3 - 2025-09-29

- correction de coquilles dans le schéma

#### 2.0.2 - 2025-09-26

- distinction des différentes sources de données consolidées par le MINEF (`decp_minef_*`)

#### 2.0.1 - 2025-09-25

- correction sommes et médianes des montants achetés par an (artefacts)
- le timeout de l'upload vers data.gouv.fr est configurable
- réduction de la consommation mémoire du chargement en base de données, puis désactivation ([#124](https://github.com/ColinMaudry/decp-processing/issues/124))
- amélioration de la création des chemins de fichiers configurés ([#123](https://github.com/ColinMaudry/decp-processing/issues/123))
- remise à zéro de /dist avant de générer statistiques.csv
- ajout du contributeur vico4445 <3

# 2.0.0 - 2025-09-19

- Refonte totale reposant sur prefect, polars et ijson, au lieu de dataflow et pandas
- Ajout de sources de données en plus de celles consolidées par le MINEF
  - plateformes Atexo
  - données publiées par l'AIFE (PLACE, achatpublic.com)
  - ARNIA (ex Ternum BFC)
  - Mégalis Bretagne
- Support des formats JSON DECP 2019 et DECP 2022 en entrée
- Intégration des modifications de marché
- Traitement effectué en bonne partie en flux pour économiser la mémoire et gérer les gros fichiers en entrée
