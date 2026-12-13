"""Contrat des scrapers de plateformes DEAO (sources fermées, dataset b)."""

from collections.abc import Callable
from datetime import date, timedelta
from typing import Literal

import polars as pl

from src import config
from src.tasks.scrap.deao.atexo.scraper import scraper_atexo
from src.tasks.scrap.deao.aws.scraper import scraper_aws

# Période d'un passage : consultations en cours mises en ligne depuis 7 jours
# (`week`), depuis le 1er du mois (`month`) ou toutes (`all`). Les plateformes ne
# montrent que les consultations en cours : `all` n'a pas d'autre borne.
Mode = Literal["week", "month", "all"]


def debut_periode(mode: Mode, today: date) -> date | None:
    """Première date de mise en ligne visée par `mode` ; None : toutes."""
    if mode == "week":
        return today - timedelta(days=7)
    if mode == "month":
        return today.replace(day=1)
    if mode == "all":
        return None
    raise ValueError(f"Mode inconnu : {mode!r} (attendu : week, month, all).")


# Un scraper reçoit la date du run et le début de la période (None : toutes les
# consultations en cours), et renvoie les lignes au schéma `published_schema()`, avec
# `sourceDataset` = code de la source du registre. Les consultations connues hors
# période gardent leurs lignes précédentes. Il peut lever
# `src.tasks.scrap.deao.erreurs.ScrapPartiel` (lignes publiées, mais source comptée
# en erreur par scrap_appels_doffres_closed).
Scraper = Callable[[date, date | None], pl.DataFrame]


def scrapers_du_registre(registre: tuple[config.SourceDeao, ...]) -> dict[str, Scraper]:
    """Un scraper par source du registre dont la `plateforme` est connue.

    Construction paresseuse : aucun accès au réseau ni à S3 avant l'appel."""
    fabriques = {"atexo": scraper_atexo, "aws": scraper_aws}
    return {
        e.code: fabriques[e.plateforme](e.code)
        for e in registre
        if e.plateforme in fabriques
    }


SCRAPERS: dict[str, Scraper] = scrapers_du_registre(config.DEAO_REGISTRE)
