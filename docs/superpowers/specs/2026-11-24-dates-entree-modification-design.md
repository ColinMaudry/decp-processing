# Design — Issue #205 : dates d'entrée et de modification des données (`ajoute_le`, `modification_ajoutee_le`)

Date : 2026-11-24
Issue : https://github.com/ColinMaudry/decp-processing/issues/205 (liée à ColinMaudry/colibre#100)
Portée : DECP (attributions) + DEAO (appels d'offres), les deux pipelines de ce repo.

## 1. Objectif

Permettre aux usagers de filtrer les données publiées selon la date d'entrée d'un marché
dans le dataset et selon la date d'arrivée d'une version modifiée. Deux colonnes ajoutées
au schéma publié :

- `ajoute_le` : date-heure du run Prefect où l'`uid` du marché apparaît pour la première fois.
- `modification_ajoutee_le` : date-heure du run où une **nouvelle clé de modification** est
  ingérée pour un `uid` déjà présent.

La date-heure est **identique pour tous les marchés d'un même run Prefect** et est exprimée
en **UTC normalisé** (colonne `Datetime(time_unit="us", time_zone="UTC")`), non ambiguë pour
les consommateurs aval (Colibre, decp.info).

## 2. Sémantique

| Situation                                        | `ajoute_le`                                   | `modification_ajoutee_le`                                             |
| ------------------------------------------------ | --------------------------------------------- | --------------------------------------------------------------------- |
| `uid` nouveau (jamais vu dans la référence)      | `RUN_TIMESTAMP` du run                        | `RUN_TIMESTAMP` du run                                                |
| `uid` connu, même clé de modification            | repris de la référence                        | repris de la référence                                                |
| `uid` connu, nouvelle clé de modification        | repris de la référence                        | `RUN_TIMESTAMP` du run                                                |
| Migration initiale (référence sans les colonnes) | `RUN_TIMESTAMP` du run pour toutes les lignes | null pour les lignes connues, `RUN_TIMESTAMP` pour les nouvelles clés |

- L'`uid` fait foi pour `ajoute_le` ; toutes les lignes d'un même `uid` partagent la même valeur.
- Clés de modification : `modification_id` pour les attributions (DECP),
  `dateDerniereModification` pour les appels d'offres (DEAO). La détection se fait au niveau
  du couple (`uid`, clé de modification).
- Les valeurs connues sont **conservées telles quelles** d'un run à l'autre (reprises de la
  référence) : l'historique n'est jamais écrasé.

## 3. Source de référence et timestamp de run

- **Référence** : état des données Parquet publiées.
  - DECP : dernier objet S3 sous le prefix `decp/<AAAA-MM-JJ>/decp.parquet` (le plus récent),
    repli sur la ressource `decp.parquet` du dataset data.gouv.fr.
  - DEAO : le flow DEAO ne publie pas de miroir S3 → ressource parquet du dataset DEAO
    ouvert sur data.gouv.fr directement.
  - Le fichier est téléchargé **complet sur disque** (pattern existant
    `telecharger_fichier_source`), puis scanné en local avec `select` des seules colonnes
    utiles : polars ne charge en mémoire que `(uid, clé, ajoute_le, modification_ajoutee_le)`
    (column/row-group pruning via le footer parquet).
  - Si aucune source n'est lisible en production (S3 + data.gouv.fr KO), **le run échoue**
    avant publication : `swap_dist` n'a pas lieu, decp.info garde les données précédentes.
    Aucun risque de publier des dates erronées.
- **Timestamp de run** : nouveau `RUN_TIMESTAMP = datetime.now(timezone.utc)` dans
  `src/config.py`, distinct de `DATE_NOW` (date seule `YYYY-MM-DD` existante).
  Surchargeable par variable d'environnement pour les tests.

## 4. Architecture

Nouveau module partagé `src/tasks/track_changes.py` :

- `telecharger_reference(which: "decp" | "deao", dest_dir: Path) -> Path` :
  S3 (dernier objet sous le prefix, list + download) puis repli data.gouv.fr ;
  lève une erreur bloquante si les deux échouent.
- `extraire_etat_reference(lf_ref: pl.LazyFrame, cle_modif: str) -> pl.LazyFrame` :
  projette la référence sur `(uid, cle_modif, ajoute_le, modification_ajoutee_le)` +
  indicateur `_connu = true`. Si les colonnes `ajoute_le` / `modification_ajoutee_le`
  sont absentes de la référence (migration), elles sont produites à null.
- `ajouter_dates(lf: pl.LazyFrame, etat: pl.LazyFrame, run_ts: datetime, cle_modif: str) -> pl.LazyFrame` :
  left join de `lf` avec `etat` :
  - `ajoute_le = coalesce(ref.ajoute_le par uid, run_ts)` — coalesce suffisant car `ajoute_le`
    n'est jamais null pour un uid connu quand la colonne existe ; en migration il est null
    partout donc toutes les lignes prennent `run_ts` (migration validée).
  - `modification_ajoutee_le = when(_connu).then(ref.modification_ajoutee_le).otherwise(run_ts)`
    — un simple `coalesce` serait incorrect en migration (il mettrait `run_ts` sur les
    lignes connues) ; c'est la **présence** de la clé dans la référence qui décide.

Intégration :

- **DECP** (`src/flows/decp_processing.py`) : `telecharger_reference("decp")` en début de
  flow (échec précoce), `ajouter_dates(...)` après `sort_modifications` (uid + `modification_id`
  stabilisés), avant `sort_columns(lf, BASE_DF_COLUMNS)` / `sink_to_files` final.
  Colonnes ajoutées à `reference/schema_base.json` (source de `BASE_DF_COLUMNS`), type
  `Datetime("us", "UTC")`, afin que `sort_columns` les conserve et que `generate_final_schema`
  les publie dans `dist/schema.json`.
- **DEAO** (`src/flows/deao_processing.py`) : référence = ressource parquet du dataset DEAO
  ouvert ; `ajouter_dates(...)` après consolidation (`uid` et `dateDerniereModification`
  présents en sortie de `consolidate`). Colonnes ajoutées à `reference/schema_deao.json`
  (non `closed_only` → présentes aussi dans l'Open Data via `open_schema()`), et ajoutées à
  `COLONNES_TRANSITOIRES` pour lire les anciennes sources qui n'ont pas ces colonnes.

## 5. Tests

- `tests/test_track_changes.py` : 4 scénarios × 2 pipelines (clé `modification_id` DECP,
  `dateDerniereModification` DEAO) — nouvel uid ; uid connu même clé ; uid connu nouvelle
  clé ; migration (référence sans les colonnes).
- Tests du téléchargement de la référence (S3 d'abord, repli data.gouv.fr, échec bloquant
  si les deux KO) par monkeypatch, sur le modèle de `tests/test_deao_sources_publiees.py`.

## 6. Déploiement

Aucun script de migration : au premier run avec la fonctionnalité, la référence publiée
actuelle ne contient pas les colonnes, et le mécanisme natif applique la migration validée
(`ajoute_le` = timestamp du run pour les lignes existantes, `modification_ajoutee_le` = null
pour les lignes connues).
