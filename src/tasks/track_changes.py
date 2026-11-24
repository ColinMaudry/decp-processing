"""Suivi des dates d'ajout et de modification (issue #205) : téléchargement de la
référence publiée (dernier parquet connu) avant calcul des colonnes
`ajoute_le` / `modification_ajoutee_le`.

- DECP : dernier objet S3 sous le prefix `decp/` (publié par
  `publish_to_s3(file=..., prefix=f"decp/{DATE_NOW}/decp.parquet")`), avec repli
  sur la ressource parquet du dataset data.gouv.fr.
- DEAO : pas de miroir S3, la ressource parquet du dataset ouvert data.gouv.fr
  directement.

Si aucune source n'est lisible, `ReferenceIndisponible` est levée : le run doit
échouer avant toute publication (on ne publie jamais de dates erronées).
"""

import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import httpx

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

# Date dans une clé S3 (decp/2026-11-24/...), repli LastModified sinon
DATE_DANS_CLE = re.compile(r"(\d{4}-\d{2}-\d{2})")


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


def _date_objet(key: str, obj: dict) -> datetime:
    """Date de référence d'un objet S3 : date dans la clé, repli LastModified (UTC)."""
    m = DATE_DANS_CLE.search(key)
    if m:
        return datetime.strptime(m.group(1), "%Y-%m-%d").replace(tzinfo=timezone.utc)
    last_modified = obj.get("LastModified")
    if last_modified is None:
        return datetime.min.replace(tzinfo=timezone.utc)
    if last_modified.tzinfo is None:
        last_modified = last_modified.replace(tzinfo=timezone.utc)
    return last_modified


def _dernier_parquet_s3(client) -> str | None:
    """Clé du parquet le plus récent sous decp/, ou None s'il n'y en a aucun."""
    objets = {
        key: obj
        for key, obj in _list_objects(client, DECP_S3_PREFIX).items()
        if key.endswith(".parquet")
    }
    if not objets:
        return None
    return max(objets.items(), key=lambda item: _date_objet(item[0], item[1]))[0]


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
    """Télécharge la référence DEAO (ressource parquet du dataset ouvert data.gouv.fr).

    Pas de miroir S3 pour DEAO. Lève ReferenceIndisponible si la source échoue.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    try:
        return _telecharger_ressource_datagouv(
            config.DEAO_OPEN_DATASET_ID,
            config.DEAO_PARQUET_RESOURCE_ID,
            dest_dir,
            "deao.parquet",
        )
    except Exception as e:
        raise ReferenceIndisponible(
            "Référence DEAO indisponible sur data.gouv.fr "
            f"(dataset {config.DEAO_OPEN_DATASET_ID!r}, ressource "
            f"{config.DEAO_PARQUET_RESOURCE_ID!r}) : {e!r}"
        ) from e


def telecharger_reference(which: str, dest_dir: Path) -> Path:
    """Télécharge la référence publiée de `which` ("decp" ou "deao") dans dest_dir."""
    if which == "decp":
        return telecharger_reference_decp(dest_dir)
    if which == "deao":
        return telecharger_reference_deao(dest_dir)
    raise ValueError(f"Source de référence inconnue : {which!r} (attendu : decp, deao)")
