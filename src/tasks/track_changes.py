"""Suivi des dates d'ajout et de modification (issue #205) : téléchargement de la
référence publiée (dernier parquet connu) puis calcul des colonnes
`ajoute_le` / `modification_ajoutee_le`.

- DECP : dernier objet S3 sous le prefix `decp/` (publié par
  `publish_to_s3(file=..., prefix=f"decp/{DATE_NOW}/decp.parquet")`), avec repli
  sur la ressource parquet du dataset data.gouv.fr.
- DEAO : pas de miroir S3, la ressource parquet du dataset complet (b) data.gouv.fr
  directement : il contient aussi les plateformes scrapées, absentes du dataset (a).

Si aucune source n'est lisible, `ReferenceIndisponible` est levée : le run doit
échouer avant toute publication (on ne publie jamais de dates erronées).

Le calcul (`extraire_etat_reference`, `ajouter_dates`) est en polars lazy : les
fonctions prennent et renvoient des `pl.LazyFrame`, compatibles `pl.scan_parquet`.
"""

import re
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import httpx
import polars as pl

from src import config
from src.tasks.bucket_sync import _list_objects, _s3_client
from src.tasks.utils import get_logger

logger = get_logger(level=config.LOG_LEVEL)

# Même API et mêmes points d'accès réseau (monkeypatchés en test) que
# src/tasks/deao/sources_publiees.py
API_DATAGOUV = "https://www.data.gouv.fr/api/1"
DELAIS = httpx.Timeout(30, read=300)

# Dataset / ressource data.gouv.fr du parquet DECP publié (repli si S3 KO)
DECP_DATAGOUV_DATASET_ID = "608c055b35eb4e6ee20eb325"
DECP_DATAGOUV_PARQUET_RESOURCE_ID = "11cea8e8-df3e-4ed1-932b-781e2635e432"

# Prefix S3 des parquets DECP publiés (clés : decp/<AAAA-MM-JJ>/decp.parquet/decp.parquet)
DECP_S3_PREFIX = "decp/"


class ReferenceIndisponible(RuntimeError):
    """La référence publiée (dernier parquet connu) est illisible sur toutes les sources."""


def _est_hote_datagouv(url: str) -> bool:
    hote = (urlparse(url).hostname or "").lower()
    return hote == "data.gouv.fr" or hote.endswith(".data.gouv.fr")


def _entetes(url: str) -> dict:
    """La clé API n'est envoyée qu'à data.gouv.fr (jamais à un hôte de fichiers tiers)."""
    if _est_hote_datagouv(url):
        return {"X-API-KEY": config.DATAGOUVFR_API_KEY or ""}
    return {}


def http_get(url: str, headers: dict) -> httpx.Response:
    """Accès réseau en lecture des métadonnées (monkeypatché en test)."""
    return config.HTTP_CLIENT.get(
        url, headers=headers, follow_redirects=True, timeout=DELAIS
    )


def http_telecharger(url: str, headers: dict, dest: Path) -> int:
    """Télécharge `url` en streaming vers `dest` si HTTP 200 ; renvoie le statut
    (monkeypatché en test)."""
    with config.HTTP_CLIENT.stream(
        "GET", url, headers=headers, follow_redirects=True, timeout=DELAIS
    ) as reponse:
        if reponse.status_code != 200:
            return reponse.status_code
        with open(dest, "wb") as f:
            for morceau in reponse.iter_bytes():
                f.write(morceau)
        return reponse.status_code


# Clé d'un parquet DECP publié par le flow : decp/<AAAA-MM-JJ>/decp.parquet/decp.parquet
# (publish_to_s3(file=..., prefix=f"decp/{DATE_NOW}/decp.parquet")). Les autres objets
# sous decp/ (sauvegardes, vieux fichiers) ne sont pas des publications : leur
# LastModified peut être plus récent que la date d'une vraie publication et les
# faire élire à tort comme référence (décembre 2026 : decp/decp.parquet restauré,
# uid obsolète, élu au détriment de la publication de la veille).
CLE_PUBLICATION = re.compile(r"^decp/(\d{4}-\d{2}-\d{2})/decp\.parquet/decp\.parquet$")


def _dernier_parquet_s3(client) -> str | None:
    """Clé de la dernière publication DECP sous decp/, ou None s'il n'y en a aucune."""
    publications = [
        key
        for key in _list_objects(client, DECP_S3_PREFIX)
        if CLE_PUBLICATION.match(key)
    ]
    if not publications:
        return None
    # Les clés ne diffèrent que par la date ISO : ordre lexicographique = chronologique
    return max(publications)


def _telecharger_reference_decp_s3(dest_dir: Path) -> Path:
    """Télécharge le dernier parquet publié sous decp/ depuis S3 vers dest_dir."""
    client = _s3_client()
    key = _dernier_parquet_s3(client)
    if key is None:
        raise ReferenceIndisponible(
            f"Aucun parquet sous s3://{config.S3_BUCKET}/{DECP_S3_PREFIX}"
        )
    logger.info(f"Référence DECP : dernier objet S3 {key}")
    chemin = dest_dir / "decp.parquet"
    temporaire = dest_dir / "decp.parquet.tmp"
    try:
        client.download_file(config.S3_BUCKET, key, str(temporaire))
        temporaire.replace(chemin)
    finally:
        temporaire.unlink(missing_ok=True)
    return chemin


def _telecharger_ressource_datagouv(
    dataset_id: str, resource_id: str, dest_dir: Path, nom: str
) -> Path:
    """Télécharge la ressource parquet d'un dataset data.gouv.fr vers dest_dir/nom.

    Streaming vers un fichier .tmp renommé ensuite, comme telecharger_fichier_source.
    """
    if not dataset_id or not resource_id:
        raise ReferenceIndisponible(
            f"Dataset/ressource data.gouv.fr non configuré "
            f"(dataset={dataset_id!r}, ressource={resource_id!r})"
        )
    url = f"{API_DATAGOUV}/datasets/{dataset_id}/resources/{resource_id}/"
    reponse = http_get(url, _entetes(url))
    if reponse.status_code != 200:
        raise ReferenceIndisponible(
            f"Ressource {resource_id} du dataset {dataset_id} indisponible "
            f"(HTTP {reponse.status_code})"
        )
    url_fichier = reponse.json()["url"]
    chemin = dest_dir / nom
    temporaire = dest_dir / f"{nom}.tmp"
    try:
        statut = http_telecharger(url_fichier, _entetes(url_fichier), temporaire)
        if statut != 200:
            raise ReferenceIndisponible(
                f"Téléchargement de {url_fichier} impossible (HTTP {statut})"
            )
        temporaire.replace(chemin)
    finally:
        temporaire.unlink(missing_ok=True)
    return chemin


def telecharger_reference_decp(dest_dir: Path) -> Path:
    """Télécharge la référence DECP (dernier parquet publié) dans dest_dir.

    S3 d'abord (dernier objet sous `decp/`), repli sur la ressource parquet du
    dataset data.gouv.fr si S3 est indisponible. Lève ReferenceIndisponible si
    les deux sources échouent.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    try:
        return _telecharger_reference_decp_s3(dest_dir)
    except Exception as e:
        logger.warning(
            f"Référence DECP indisponible sur S3 ({e!r}), repli data.gouv.fr..."
        )
    try:
        return _telecharger_ressource_datagouv(
            DECP_DATAGOUV_DATASET_ID,
            DECP_DATAGOUV_PARQUET_RESOURCE_ID,
            dest_dir,
            "decp.parquet",
        )
    except Exception as e:
        raise ReferenceIndisponible(
            "Référence DECP indisponible : S3 et data.gouv.fr en échec "
            f"(dataset {DECP_DATAGOUV_DATASET_ID}, ressource "
            f"{DECP_DATAGOUV_PARQUET_RESOURCE_ID}) : {e!r}"
        ) from e


def telecharger_reference_deao(dest_dir: Path) -> Path:
    """Télécharge la référence DEAO : ressource parquet du dataset complet (b)
    data.gouv.fr, qui contient toutes les sources (le dataset ouvert (a) n'a ni les
    plateformes scrapées, ni donc leurs dates d'ajout).

    Pas de miroir S3 pour DEAO. Lève ReferenceIndisponible si la source échoue.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    try:
        return _telecharger_ressource_datagouv(
            config.DEAO_CLOSED_DATASET_ID,
            config.DEAO_CLOSED_PARQUET_RESOURCE_ID,
            dest_dir,
            "deao.parquet",
        )
    except Exception as e:
        raise ReferenceIndisponible(
            "Référence DEAO indisponible sur data.gouv.fr "
            f"(dataset {config.DEAO_CLOSED_DATASET_ID!r}, ressource "
            f"{config.DEAO_CLOSED_PARQUET_RESOURCE_ID!r}) : {e!r}"
        ) from e


# Clé de version d'un appel d'offres (DEAO) : date du dernier rectificatif ou de
# l'annulation, et état annulé. Une annulation sans nouvel avis (plateformes scrapées :
# consultation disparue) ou publiée le jour d'un rectificatif change donc la version.
CLE_VERSION_DEAO = "_cleVersion"


def cle_version_deao() -> pl.Expr:
    return pl.concat_str(
        [
            pl.col("dateDerniereModification").cast(pl.String).fill_null(""),
            (pl.col("statut") == "annule").fill_null(False).cast(pl.String),
        ],
        separator="|",
    ).alias(CLE_VERSION_DEAO)


def telecharger_reference(which: str, dest_dir: Path) -> Path:
    """Télécharge la référence publiée de `which` ("decp" ou "deao") dans dest_dir."""
    if which == "decp":
        return telecharger_reference_decp(dest_dir)
    if which == "deao":
        return telecharger_reference_deao(dest_dir)
    raise ValueError(f"Source de référence inconnue : {which!r} (attendu : decp, deao)")


# Colonnes de dates publiées : UTC normalisé, non ambigu pour les consommateurs aval
DTYPE_DATE_UTC = pl.Datetime("us", "UTC")


def extraire_etat_reference(lf_ref: pl.LazyFrame, cle_modif: str) -> pl.LazyFrame:
    """Projette la référence publiée sur `(uid, cle_modif, ajoute_le,
    modification_ajoutee_le)` avec l'indicateur `_connu = true`.

    `cle_modif` est la clé de modification du pipeline : `modification_id` (DECP)
    ou `dateDerniereModification` (DEAO).

    Migration initiale : si la référence ne contient pas encore les colonnes
    `ajoute_le` / `modification_ajoutee_le`, elles sont produites à null
    (`Datetime("us", "UTC")`) — la présence de la clé reste marquée par `_connu`.
    """
    colonnes = lf_ref.collect_schema().names()
    return lf_ref.select(
        pl.col("uid"),
        pl.col(cle_modif),
        pl.col("ajoute_le")
        if "ajoute_le" in colonnes
        else pl.lit(None, dtype=DTYPE_DATE_UTC).alias("ajoute_le"),
        pl.col("modification_ajoutee_le")
        if "modification_ajoutee_le" in colonnes
        else pl.lit(None, dtype=DTYPE_DATE_UTC).alias("modification_ajoutee_le"),
        pl.lit(True).alias("_connu"),
    )


def ajouter_dates(
    lf: pl.LazyFrame, etat: pl.LazyFrame, run_ts: datetime, cle_modif: str
) -> pl.LazyFrame:
    """Ajoute `ajoute_le` et `modification_ajoutee_le` à `lf` par comparaison à l'état
    de la référence publiée `etat` (produit par `extraire_etat_reference`).

    - `ajoute_le` est au niveau `uid` : left join sur `uid`, puis
      `coalesce(ref.ajoute_le, run_ts)`. Le coalesce suffit car la colonne n'est
      jamais null pour un uid connu quand elle existe ; en migration elle est null
      partout donc toutes les lignes prennent `run_ts`.
    - `modification_ajoutee_le` est au niveau `(uid, cle_modif)` : left join sur
      `(uid, cle_modif)`, puis `when(_connu).then(ref).otherwise(run_ts)`. C'est la
      **présence** de la clé dans la référence qui décide : un simple `coalesce`
      serait incorrect en migration (il mettrait `run_ts` sur les lignes connues,
      qui doivent garder null).
    - Lignes sans clé de modification (cle_modif null, ex. attributions sans
      dateNotification) : pas d'identité de version, le couple ne joint jamais.
      `modification_ajoutee_le = ajoute_le` : la date d'arrivée de la ligne est
      celle du marché (uid), stable d'un run à l'autre au lieu d'être
      ré-estampée à chaque publication.

    `run_ts` est un datetime Python tz-aware (UTC), casté en `Datetime("us", "UTC")`.
    """
    run_lit = pl.lit(run_ts).cast(DTYPE_DATE_UTC)
    # ajoute_le : une seule valeur par uid dans la référence (dédupliqué sur uid)
    etat_uid = etat.select("uid", pl.col("ajoute_le").alias("_ref_ajoute_le")).unique(
        subset=["uid"], keep="first"
    )
    # modification : un état par couple (uid, cle_modif). La référence publiée
    # contient le même couple plusieurs fois (marchés multi-titulaires) : sans
    # dédoublonnage, le left join multiplierait les lignes du run courant.
    etat_modif = etat.select(
        "uid",
        cle_modif,
        pl.col("modification_ajoutee_le").alias("_ref_modification_ajoutee_le"),
        pl.col("_connu").alias("_ref_connu"),
    ).unique(subset=["uid", cle_modif], keep="first")
    return (
        lf.join(etat_uid, on="uid", how="left")
        .join(etat_modif, on=["uid", cle_modif], how="left")
        .with_columns(
            pl.coalesce([pl.col("_ref_ajoute_le"), run_lit]).alias("ajoute_le"),
        )
        .with_columns(
            pl.when(pl.col(cle_modif).is_null())
            .then(pl.col("ajoute_le"))
            .otherwise(
                pl.when(pl.col("_ref_connu").fill_null(False))
                .then(pl.col("_ref_modification_ajoutee_le"))
                .otherwise(run_lit)
            )
            .alias("modification_ajoutee_le"),
        )
        .drop(["_ref_ajoute_le", "_ref_modification_ajoutee_le", "_ref_connu"])
    )
