# Dates d'entrée et de modification (`ajoute_le`, `modification_ajoutee_le`) — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Publier deux colonnes `ajoute_le` et `modification_ajoutee_le` (Datetime UTC, même valeur pour tout un run Prefect) dans les datasets DECP et DEAO, calculées par comparaison avec le dernier parquet publié (S3 puis repli data.gouv.fr), avec conservation des valeurs historiques et migration initiale native.

**Architecture:** Un module partagé `src/tasks/track_changes.py` expose le téléchargement de la référence (`telecharger_reference`) et le calcul polars lazy (`extraire_etat_reference`, `ajouter_dates` — left join, `coalesce` pour `ajoute_le`, `when(_connu)` pour `modification_ajoutee_le`). Les flows DECP et DEAO appellent ce module ; les schémas publiés (`reference/schema_base.json`, `reference/schema_deao.json`) déclarent les deux colonnes.

**Tech Stack:** Python 3.10+, polars (lazy/streaming), Prefect 3, boto3 (S3), httpx (API data.gouv.fr), pytest. Imports absolus `from src....` (enforced by pre-commit).

**Spec:** `docs/superpowers/specs/2026-11-24-dates-entree-modification-design.md` (commit 2cc8f21) — le plan s'appuie dessus; lire les deux documents.

## Global Constraints

- Dates en **UTC normalisé** : `pl.Datetime("us", "UTC")` côté polars.
- `RUN_TIMESTAMP` tz-aware, distinct de `DATE_NOW` (date seule) dans `src/config.py`.
- Clés de modification : `modification_id` (DECP), `dateDerniereModification` (DEAO); `ajoute_le` au niveau `uid`.
- Référence = dernier parquet publié : DECP → dernier objet S3 sous `decp/` (prefix de `publish_to_s3(..., prefix=f"decp/{DATE_NOW}/decp.parquet")`), repli data.gouv.fr (dataset `608c055b35eb4e6ee20eb325`, ressource parquet `11cea8e8-df3e-4ed1-932b-781e2635e432`); DEAO → ressource `DEAO_PARQUET_RESOURCE_ID` du dataset `DEAO_OPEN_DATASET_ID` (pas de miroir S3 pour DEAO).
- Fichier de référence téléchargé **complet sur disque** (pattern `telecharger_fichier_source`), puis `scan_parquet(...).select(...)` des 4 colonnes utiles. Jamais de chargement complet en RAM.
- Si aucune source de référence lisible en prod → **échec bloquant du run** (pas de publication).
- Migration initiale (référence sans les colonnes) : `ajoute_le = RUN_TIMESTAMP` pour toutes les lignes, `modification_ajoutee_le = null` pour les lignes connues.
- Schéma de base prime dans `generate_final_schema` : déclarer les champs dans `reference/schema_base.json` (type `date-time`).
- pre-commit doit passer (`pre-commit run --all-files`) ; CHANGELOG.md mis à jour.

## Review Focus

1. **Migration initiale** (référence sans `ajoute_le`/`modification_ajoutee_le`) → scénario 4 des tests de la Task 2.
2. **Nouvelle clé de modification sur uid connu** : `ajoute_le` repris de la référence, `modification_ajoutee_le = RUN_TIMESTAMP` → scénario 3, Task 2.
3. **Référence indisponible** : repli S3→data.gouv.fr, échec bloquant si les deux KO → tests Task 1 (monkeypatch, modèle `tests/test_deao_sources_publiees.py`).
4. **Type Datetime UTC dans le schéma frictionless** : pas de KeyError dans `generate_final_schema`, type `date-time` dans `schema.json` → tests Task 3 (`tests/test_output.py`).
5. **DEAO : anciennes sources sans les colonnes** (`_verifier_fichier` strict + `COLONNES_TRANSITOIRES`) → tests Task 5 (`tests/test_deao_processing.py`).

---

### Task 1: Configuration `RUN_TIMESTAMP` + téléchargement de la référence

**Files:**

- Modify: `src/config.py` (près de `DATE_NOW`, ligne ~58)
- Create: `src/tasks/track_changes.py`
- Test: `tests/test_track_changes.py`

**Interfaces:**

- Consumes: `src/config.py` (S3\_\*, `DEAO_OPEN_DATASET_ID`, `DEAO_PARQUET_RESOURCE_ID`, `DATAGOUVFR_API_KEY`), pattern client S3 de `src/tasks/bucket_sync.py::_s3_client`/`_list_objects`, pattern HTTP de `src/tasks/deao/sources_publiees.py` (`http_get`, `http_telecharger`, `_entetes`, `API_DATAGOUV`).
- Produces:

  - `config.RUN_TIMESTAMP: datetime` (tz-aware UTC; surchargeable par env `RUN_TIMESTAMP` pour les tests)
  - `class ReferenceIndisponible(RuntimeError)`
  - `telecharger_reference_decp(dest_dir: Path) -> Path` — liste les objets S3 sous `decp/`, prend le plus récent (date dans la clé, repli `LastModified`), télécharge vers `dest_dir`; si S3 KO → repli data.gouv.fr (API `api/1/datasets/608c055b35eb4e6ee20eb325/resources/11cea8e8-df3e-4ed1-932b-781e2635e432/` puis téléchargement de `url`); si les deux KO → lève `ReferenceIndisponible`.
  - `telecharger_reference_deao(dest_dir: Path) -> Path` — data.gouv.fr uniquement (dataset `DEAO_OPEN_DATASET_ID`, ressource `DEAO_PARQUET_RESOURCE_ID`); KO → `ReferenceIndisponible`.

- [ ] **Step 1: Write the failing tests** in `tests/test_track_changes.py` : S3 OK (dernier objet retenu, fichier téléchargé); S3 KO → repli data.gouv.fr appelé; les deux KO → `ReferenceIndisponible`; DEAO → data.gouv.fr directement, KO → `ReferenceIndisponible`. Monkeypatcher les fonctions d'accès réseau comme dans `tests/test_deao_sources_publiees.py`.
- [ ] **Step 2: Run tests, verify they fail** — `pytest tests/test_track_changes.py -v` (FAIL: `track_changes` import error).
- [ ] **Step 3: Implement** `RUN_TIMESTAMP` in `src/config.py` (`datetime.now(timezone.utc)`, importe `timezone`) et `src/tasks/track_changes.py` (fonctions ci-dessus; téléchargement en streaming vers `.tmp` puis rename, comme `telecharger_fichier_source`).
- [ ] **Step 4: Run tests, verify they pass** — `pytest tests/test_track_changes.py -v` (PASS).
- [ ] **Step 5: Commit** — `git add src/config.py src/tasks/track_changes.py tests/test_track_changes.py && git commit -m "feat: RUN_TIMESTAMP + téléchargement de la référence publiée (issue #205)"`.

### Task 2: Logique de calcul `extraire_etat_reference` + `ajouter_dates`

**Files:**

- Modify: `src/tasks/track_changes.py`
- Test: `tests/test_track_changes.py`

**Interfaces:**

- Consumes: Task 1 (`src/tasks/track_changes.py` existe).
- Produces:

  - `extraire_etat_reference(lf_ref: pl.LazyFrame, cle_modif: str) -> pl.LazyFrame` — `select(uid, cle_modif, ajoute_le, modification_ajoutee_le, lit(True).alias("_connu"))`; si `ajoute_le`/`modification_ajoutee_le` absentes du schéma → colonnes null (`lit(None, dtype=pl.Datetime("us","UTC"))`).
  - `ajouter_dates(lf: pl.LazyFrame, etat: pl.LazyFrame, run_ts: datetime, cle_modif: str) -> pl.LazyFrame` — left join sur `uid` pour `ajoute_le`, sur `(uid, cle_modif)` pour la modification, avec :
    - `ajoute_le = coalesce(ref_ajoute_le, lit(run_ts))`
    - `modification_ajoutee_le = when(_connu).then(ref_modif).otherwise(lit(run_ts))`

- [ ] **Step 1: Write the failing tests** — 4 scénarios × 2 clés (`modification_id`, `dateDerniereModification`), frames polars en mémoire : (a) nouvel uid → `ajoute_le=run_ts`, modif=`run_ts`; (b) uid connu même clé → valeurs reprises de la réf; (c) uid connu nouvelle clé → `ajoute_le` repris, modif=`run_ts`; (d) migration (réf sans les 2 colonnes) → `ajoute_le=run_ts` partout, modif=null pour les connus et `run_ts` pour les nouvelles clés.
- [ ] **Step 2: Run tests, verify they fail** — `pytest tests/test_track_changes.py -v -k "ajouter_dates or extraire"` (FAIL: fonctions absentes).
- [ ] **Step 3: Implement** les deux fonctions dans `src/tasks/track_changes.py` (lazy, `pl.scan_parquet`-compatible; cast `run_ts` en `pl.Datetime("us","UTC")` via `pl.lit(run_ts).cast(...)`).
- [ ] **Step 4: Run tests, verify they pass**.
- [ ] **Step 5: Commit** — `git commit -m "feat: calcul ajoute_le / modification_ajoutee_le par comparaison à la référence (issue #205)"`.

### Task 3: Schémas publiés (DECP + DEAO)

**Files:**

- Modify: `reference/schema_base.json` (ajouter 2 champs en fin, `"type": "date-time"`, title/description), `src/tasks/output.py` (`polars_frictionless_mapping` += `"Datetime(time_unit='us', time_zone='UTC')": "date-time"` — sinon KeyError), `reference/schema_deao.json` (2 champs `"type": "datetime-utc"`, non `closed_only`), `src/tasks/deao/schema.py` (`_DTYPES` += `"datetime-utc": pl.Datetime("us", "UTC")`), `src/flows/deao_processing.py` (`COLONNES_TRANSITOIRES` += les 2 colonnes)
- Test: `tests/test_output.py`, `tests/test_deao_schema.py`

**Interfaces:**

- Consumes: Task 2 (noms de colonnes figés : `ajoute_le`, `modification_ajoutee_le`).
- Produces: `BASE_DF_COLUMNS` contient les 2 colonnes (auto via `schema_base.json`); `PUBLISHED_FIELDS`/`open_schema()` DEAO les contiennent en `Datetime(us, UTC)`.

- [ ] **Step 1: Write/adjust failing tests** — `tests/test_output.py` : `generate_final_schema` produit `date-time` pour les 2 colonnes dans `schema.json`; `tests/test_deao_schema.py` : `published_schema()["ajoute_le"] == pl.Datetime("us","UTC")` et présent dans `open_schema()`.
- [ ] **Step 2: Run, verify fail** — `pytest tests/test_output.py tests/test_deao_schema.py -v`.
- [ ] **Step 3: Implement** les modifications de schémas et mappings ci-dessus.
- [ ] **Step 4: Run, verify pass** — idem + `pytest tests/test_output.py tests/test_deao_schema.py -v`.
- [ ] **Step 5: Commit** — `git commit -m "feat: colonnes ajoute_le/modification_ajoutee_le dans les schémas publiés DECP et DEAO (issue #205)"`.

### Task 4: Intégration flow DECP

**Files:**

- Modify: `src/flows/decp_processing.py`
- Test: `tests/test_main.py` (assertion colonnes en sortie), `tests/test_track_changes.py` (rien)

**Interfaces:**

- Consumes: Tasks 1–3 (`telecharger_reference_decp`, `extraire_etat_reference`, `ajouter_dates`, `config.RUN_TIMESTAMP`, colonnes dans `BASE_DF_COLUMNS`).
- Produces: le parquet/CSV/schema.json publiés contiennent les 2 colonnes.

- [ ] **Step 1: Adjust failing test** — `tests/test_main.py` : `ajoute_le` et `modification_ajoutee_le` présents dans `lf_out.collect_schema().names()` et de type `Datetime(us, UTC)`.
- [ ] **Step 2: Run, verify fail** — `pytest tests/test_main.py -v` (lent; ou test ciblé).
- [ ] **Step 3: Implement** dans `src/flows/decp_processing.py` : en début de flow, `ref_path = telecharger_reference_decp(work_dir ou cache)` (échec précoce); après `lf = sort_modifications(lf)`, `etat = extraire_etat_reference(pl.scan_parquet(ref_path), "modification_id")` puis `lf = ajouter_dates(lf, etat, RUN_TIMESTAMP, "modification_id")`.
- [ ] **Step 4: Run, verify pass** — `pytest tests/test_main.py -v` (le harnais de test fournit une fausse référence; voir `conftest.py`/`deao_fakes.py` pour le pattern de monkeypatch à réutiliser).
- [ ] **Step 5: Commit** — `git commit -m "feat: intégration ajoute_le/modification_ajoutee_le dans decp_processing (issue #205)"`.

### Task 5: Intégration flow DEAO

**Files:**

- Modify: `src/flows/deao_processing.py`
- Test: `tests/test_deao_processing.py`

**Interfaces:**

- Consumes: Tasks 1–3 (`telecharger_reference_deao`, `extraire_etat_reference`, `ajouter_dates` avec clé `dateDerniereModification`, colonnes dans `open_schema()`/`published_schema()` et `COLONNES_TRANSITOIRES`).
- Produces: `deao.parquet` (datasets a et b) contient les 2 colonnes.

- [ ] **Step 1: Write failing test** — `tests/test_deao_processing.py` : run avec fausse référence (uid connu + nouveau) → `ajoute_le` repris pour l'uid connu, `run_ts` pour le nouveau; ancienne source sans les colonnes lue sans erreur (`COLONNES_TRANSITOIRES`).
- [ ] **Step 2: Run, verify fail** — `pytest tests/test_deao_processing.py -v`.
- [ ] **Step 3: Implement** dans `src/flows/deao_processing.py` : `ref_path = telecharger_reference_deao(dossier)` avant traitement; après `dedoublonner_sources` (uid présent, `dateDerniereModification` en sortie de consolidation), `df = ajouter_dates(df.lazy(), extraire_etat_reference(pl.scan_parquet(ref_path), "dateDerniereModification"), config.RUN_TIMESTAMP, "dateDerniereModification").collect()` avant la séparation open/closed.
- [ ] **Step 4: Run, verify pass** — `pytest tests/test_deao_processing.py -v`.
- [ ] **Step 5: Commit** — `git commit -m "feat: intégration ajoute_le/modification_ajoutee_le dans deao_processing (issue #205)"`.

### Task 6: Vérification de bout en bout + CHANGELOG

**Files:**

- Modify: `CHANGELOG.md`
- Test: suite ciblée

- [ ] **Step 1: Run the affected suites** — `pytest tests/test_track_changes.py tests/test_output.py tests/test_deao_schema.py tests/test_deao_processing.py -v` (+ `tests/test_main.py` si faisable) — all PASS.
- [ ] **Step 2: Run pre-commit** — `pre-commit run --all-files` — all hooks pass (ruff, prettier, check_imports).
- [ ] **Step 3: Add CHANGELOG entry** under the unreleased/latest section describing the two new columns (DECP + DEAO), UTC, and the migration behavior.
- [ ] **Step 4: Commit** — `git add CHANGELOG.md && git commit -m "docs: CHANGELOG issue #205"`.
