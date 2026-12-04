"""Surveillance de la couverture des sources du dataset MINEF consolidé.

Le dataset « Données essentielles de la commande publique - fichiers consolidés »
(MINEF, 5cd57bf68b4c4179299eb0e9) agrège des DECP publiées par de nombreuses
sources. decp-processing ne le traite pas (`skip` dans reference/source_datasets.json)
car il a souvent des erreurs, mais il doit rester compétitif : ce script vérifie
que decp.parquet couvre toutes les sources que le MINEF agrège.

Étapes :
1. télécharge les ressources JSON du dataset MINEF modifiées au cours des
   N derniers jours (30 par défaut) ;
2. en extrait les valeurs distinctes du champ `marche.source`, avec le nombre
   de marchés par source ;
3. récupère les valeurs distinctes de `sourceDataset` de decp.parquet (dataset
   608c055b35eb4e6ee20eb325), téléchargé sauf si --parquet est fourni ;
4. compare les deux listes. Les nomenclatures diffèrent (ex : data.gouv.fr_atexo
   ↔ atexo_maximilien, AIFE_PLACE ↔ aife_dume_place, megalis ↔ megalis_bretagne),
   donc la correspondance se fait par tokens normalisés. Une source MINEF sans
   aucune correspondance est signalée comme manquante, et le script sort en
   code 1.

Usage :
    python script/check_sources_minef.py [--jours 30] [--parquet PATH] [--workdir PATH]
"""

import argparse
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import ijson
import polars as pl

from src.config import BASE_DIR
from src.tasks.dataset_utils import list_resources_by_dataset
from src.tasks.get import stream_get

DATASET_MINEF_ID = "5cd57bf68b4c4179299eb0e9"
DATASET_TABULAIRE_ID = "608c055b35eb4e6ee20eb325"
DECP_PARQUET_TITRE = "decp.parquet"

# Les sources MINEF sont préfixées par le portail d'origine (ex : data.gouv.fr_pes
# = dataset PES publié sur data.gouv.fr). Le préfixe n'existe pas côté
# decp-processing, on le retire avant la comparaison.
PREFIXES_PORTAIL = ("data.gouv.fr_", "aife_")

# Sources MINEF correspondant à un code sourceDataset sans lien lexical
# (acronymes AIFE notamment) : le matching par tokens ne peut pas les rattraper.
ALIAS_SOURCES = {
    # achatpublic.com publie ses DECP via l'API AIFE DUME (tag APCFC)
    "achatpublic_2024": "aife_dume_apcfc",
}


def telecharger(url: str, chemin: Path) -> None:
    taille = 0
    with open(chemin, "wb") as f:
        for chunk in stream_get(url):
            f.write(chunk)
            taille += len(chunk)
    print(f"   {chemin.name} : {taille / 1e6:.1f} Mo")


def ressources_json_recentes(jours: int) -> list[dict]:
    """Ressources JSON du dataset MINEF modifiées dans les N derniers jours."""
    limite = datetime.now(timezone.utc) - timedelta(days=jours)
    recentes = []
    for r in list_resources_by_dataset(DATASET_MINEF_ID):
        if r["format"] != "json":
            continue
        derniere_maj = datetime.fromisoformat(r["last_modified"])
        if derniere_maj.tzinfo is None:
            derniere_maj = derniere_maj.replace(tzinfo=timezone.utc)
        if derniere_maj >= limite:
            recentes.append(r)
    return recentes


def extraire_sources(chemin: Path, compteur: Counter) -> int:
    """Ajoute au compteur les valeurs de marche.source d'un JSON DECP consolidé.

    Renvoie le nombre de marchés lus. Racine attendue : marches.marche (schéma
    arrêté 2022, utilisé par tous les fichiers consolidés MINEF).
    """
    n = 0
    with open(chemin, "rb") as f:
        for marche in ijson.items(f, "marches.marche.item"):
            n += 1
            source = marche.get("source")
            if isinstance(source, list):
                # Certains profils publishent une liste de sources
                for s in source:
                    compteur[s if isinstance(s, str) else str(s)] += 1
            elif source is None:
                compteur[None] += 1
            else:
                compteur[str(source)] += 1
    return n


def url_decp_parquet() -> str:
    for r in list_resources_by_dataset(DATASET_TABULAIRE_ID):
        if r["title"] == DECP_PARQUET_TITRE:
            return r["url"]
    raise RuntimeError(
        f"Ressource {DECP_PARQUET_TITRE} introuvable dans le dataset {DATASET_TABULAIRE_ID}"
    )


def sources_parquet(chemin: Path) -> list[str]:
    return sorted(
        pl.scan_parquet(chemin)
        .select("sourceDataset")
        .unique()
        .collect()["sourceDataset"]
        .drop_nulls()
        .to_list()
    )


def normaliser(source: str) -> str:
    s = source.strip().lower()
    for prefix in PREFIXES_PORTAIL:
        if s.startswith(prefix):
            return s[len(prefix) :]
    return s


def codes_couvrants(source: str, codes: list[str]) -> list[str]:
    """Codes sourceDataset correspondant à une source MINEF.

    Correspondance par tokens : data.gouv.fr_atexo recouvre tous les codes
    atexo_* ; AIFE_PLACE correspond à aife_dume_place ; megalis à
    megalis_bretagne ; e-marchespublics à e-marchespublics.com_dematis, etc.

    La source est découpée en parties significatives (suffixes numériques type
    _2024 ignorés), et un code couvre la source si chacune de ses parties est
    couverte par une partie du code (égalité ou préfixe, dans un sens ou
    l'autre). Cela rattrape les libellés MINEF réordonnés ou suffixés :
    marches-publics_aws ↔ aws_marches-publics.info, medialex_2024 ↔ medialex.

    ALIAS_SOURCES rattrape les correspondances sans lien lexical (acronymes
    AIFE notamment) : le code alias est retenu s'il est présent dans le parquet.
    """
    correspondances = []
    alias = ALIAS_SOURCES.get(source)
    if alias is not None:
        if alias in codes:
            correspondances.append(alias)
        return correspondances

    token = normaliser(source)
    parties_source = [p for p in token.split("_") if len(p) >= 3 and not p.isdigit()]
    if not parties_source:
        parties_source = [token]

    for code in codes:
        parties_code = code.split("_")
        if all(
            any(
                partie_code == partie_source
                or partie_code.startswith(partie_source)
                or partie_source.startswith(partie_code + "_")
                or partie_source.startswith(partie_code + ".")
                for partie_code in parties_code
            )
            for partie_source in parties_source
        ):
            correspondances.append(code)
    return correspondances


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--jours",
        type=int,
        default=30,
        help="Fenêtre de modification des ressources JSON (défaut : 30 jours)",
    )
    parser.add_argument(
        "--parquet",
        type=Path,
        default=None,
        help="Parquet local à utiliser au lieu de télécharger le decp.parquet publié",
    )
    parser.add_argument(
        "--workdir",
        type=Path,
        default=BASE_DIR / "data" / "temp" / "check_sources_minef",
        help="Répertoire de travail des téléchargements",
    )
    args = parser.parse_args()

    args.workdir.mkdir(parents=True, exist_ok=True)

    recentes = ressources_json_recentes(args.jours)
    print(
        f"Ressources JSON du dataset MINEF modifiées dans les {args.jours} derniers jours :"
    )
    if not recentes:
        print("Aucune. Rien à vérifier.")
        return 0
    for r in recentes:
        print(f" - {r['title']} (modifié le {r['last_modified'][:10]})")

    compteur: Counter = Counter()
    for r in recentes:
        chemin = args.workdir / r["title"]
        print(f"Téléchargement : {r['title']}")
        telecharger(r["url"], chemin)
        n = extraire_sources(chemin, compteur)
        if n == 0:
            print(f"   ⚠ Aucun marché extrait de {r['title']} (racine inattendue ?)")
        else:
            print(f"   {n:,} marchés")

    if args.parquet is not None:
        chemin_parquet = args.parquet
    else:
        chemin_parquet = args.workdir / DECP_PARQUET_TITRE
        print(f"Téléchargement : {DECP_PARQUET_TITRE}")
        telecharger(url_decp_parquet(), chemin_parquet)

    codes = sources_parquet(chemin_parquet)
    print(
        f"\n{len(codes)} valeurs distinctes de sourceDataset dans {chemin_parquet.name}"
    )

    manquantes = []
    print("\nSources MINEF vs decp.parquet :")
    for source, nb in compteur.most_common():
        if source is None:
            continue
        couverts = codes_couvrants(source, codes)
        if couverts:
            print(f" ✓ {source} ({nb:,} marchés) → {', '.join(couverts)}")
        else:
            print(f" ✗ {source} ({nb:,} marchés) → AUCUNE correspondance")
            manquantes.append(source)
    if compteur.get(None):
        print(f" ℹ {compteur[None]:,} marchés sans champ source (non vérifiables)")

    print(f"\nCodes sourceDataset du parquet : {codes}")

    if manquantes:
        print(f"\n⚠ Sources MINEF absentes de decp.parquet : {manquantes}")
        return 1
    print("\n✓ Toutes les sources MINEF ont une correspondance dans decp.parquet.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
