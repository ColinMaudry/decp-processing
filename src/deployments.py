from datetime import UTC, datetime, timedelta

from prefect import flow
from prefect.runner.storage import GitRepository
from prefect.schedules import Cron, Interval

# Rappel : pour déployer, PREFECT_API_URL doit être non null, sinon on déploie
# sur une instance éphémère.
#
# Architecture des déploiements lourds DECP (#189) :
# - les déploiements lanceurs (pool `local`, serveur actuel) appellent
#   `run_on_scaleway`, qui crée une instance Scaleway éphémère et déclenche le
#   déploiement `*-exec-*` correspondant ;
# - les déploiements `*-exec-*` (pools `scaleway-prod`, `scaleway-dev`) sont
#   exécutés par le worker Prefect de l'instance éphémère ;
# - les variables d'environnement d'instance (DECP_DIST_DIR, DECP_DATA_DIR)
#   viennent du user-data de l'instance, pas des `job_variables`.
#
# Les déploiements DEAO tournent directement sur le pool `local` (serveur
# principal), sauf `scrap-appels-doffres-closed` en prod : lanceur vers une
# instance Scaleway éphémère SANS volume (données SIRENE/COG/DCE depuis S3,
# sources publiées depuis data.gouv.fr).
#
# Tags (voir la spec DEAO) : produit (`attributions`, `appels-offres`), étape
# (`scrap`, `traitement`, `referentiel`), source, environnement (`prod`, `dev`).

REPO_URL = "https://github.com/ColinMaudry/decp-processing.git"
LAUNCHER = "src/flows/launcher.py:run_on_scaleway"
# Heures des crons à Paris (heure d'été comprise), pas en UTC.
FUSEAU = "Europe/Paris"


def _cron(expression: str, **kwargs) -> Cron:
    return Cron(expression, timezone=FUSEAU, **kwargs)


def _env_tag(branch: str) -> str:
    return "dev" if branch == "dev" else "prod"


def deao_deployment_specs() -> list[dict]:
    """Déploiements DEAO : kwargs de `.deploy()` + `entrypoint` et `branch` (source Git).

    Pool `local`. DEAO a son propre `dist_dir` (/srv/shared/deao/...), distinct de
    celui des DECP.
    """
    flows = [
        # (nom, entrypoint, planification prod, concurrency_limit, tags, description)
        (
            "scrap-appels-doffres-open",
            "src/flows/scrap_appels_doffres_open.py:scrap_appels_doffres_open",
            [_cron("0 8,12,16 * * *")],
            1,
            ["appels-offres", "scrap", "boamp", "joue"],
            "DEAO : collecte BOAMP/JOUE (appels d'offres ouverts), puis traitement.",
        ),
        (
            "scrap-appels-doffres-closed",
            "src/flows/scrap_appels_doffres_closed.py:scrap_appels_doffres_closed",
            # `week` deux fois par jour du lundi au samedi, `all` le dimanche
            # (annulations et DCE des consultations plus anciennes).
            [
                _cron("0 8,16 * * 1-6", parameters={"mode": "week"}, slug="week"),
                _cron("0 12 * * 0", parameters={"mode": "all"}, slug="all"),
            ],
            1,
            ["appels-offres", "scrap"],
            "DEAO : scrapers de plateformes puis traitement. Paramètre `mode` : "
            "consultations en cours mises en ligne depuis 7 jours (week, défaut), "
            "depuis le 1er du mois (month) ou toutes (all).",
        ),
        (
            "deao-processing",
            "src/flows/deao_processing.py:deao_processing",
            None,
            None,
            ["appels-offres", "traitement"],
            "DEAO : agrégation et publication des datasets (lancement manuel).",
        ),
    ]
    specs = []
    for nom, entrypoint, schedules, limite, tags, description in flows:
        for env in ("prod", "dev"):
            if nom == "scrap-appels-doffres-closed" and env == "prod":
                # En prod, scrap-appels-doffres-closed passe par un lanceur
                # Scaleway (voir ci-dessous) ; le dev reste sur le pool local.
                continue
            spec = {
                "entrypoint": entrypoint,
                "branch": "main" if env == "prod" else "dev",
                "name": nom if env == "prod" else f"{nom}-dev",
                "description": description
                if env == "prod"
                else f"{description} Branche dev, sans publication.",
                "work_pool_name": "local",
                "tags": [*tags, env],
                "job_variables": {
                    "env": {
                        "DECP_PROCESSING_PUBLISH": str(env == "prod"),
                        "DEAO_DATA_DIR": f"/home/yunohost.app/prefect/deao/{env}",
                        "DEAO_DIST_DIR": f"/srv/shared/deao/{env}/dist",
                    }
                },
            }
            if env == "prod" and schedules:
                spec["schedules"] = schedules
            if limite is not None:
                spec["concurrency_limit"] = limite
            specs.append(spec)

    # scrap-appels-doffres-closed en prod : lanceur (pool local) vers une
    # instance Scaleway éphémère SANS volume — pool `scaleway-prod` pour le run.
    # DEAO_DATA_DIR / DEAO_DIST_DIR de l'instance viennent du user-data
    # (/work/...), pas des job_variables.
    closed = "src/flows/scrap_appels_doffres_closed.py:scrap_appels_doffres_closed"
    tags_closed = ["appels-offres", "scrap", "prod"]
    specs.append(
        {
            "entrypoint": LAUNCHER,
            "branch": "main",
            "name": "scrap-appels-doffres-closed",
            "description": (
                "DEAO : scrapers de plateformes puis traitement, sur une "
                "instance Scaleway éphémère sans volume."
            ),
            "work_pool_name": "local",
            "schedules": [
                _cron(
                    "0 8,16 * * 1-6",
                    parameters={"run_parameters": {"mode": "week"}},
                    slug="week",
                ),
                _cron(
                    "0 12 * * 0",
                    parameters={"run_parameters": {"mode": "all"}},
                    slug="all",
                ),
            ],
            "concurrency_limit": 1,
            "parameters": {
                "env": "prod",
                "deployment": (
                    "scrap-appels-doffres-closed/scrap-appels-doffres-closed-exec-prod"
                ),
                "branch": "main",
                "dist_dir": None,
                "avec_volume": False,
            },
            "tags": tags_closed,
        }
    )
    specs.append(
        {
            "entrypoint": closed,
            "branch": "main",
            "name": "scrap-appels-doffres-closed-exec-prod",
            "description": (
                "Exécution de scrap_appels_doffres_closed sur l'instance "
                "Scaleway éphémère de prod (sans volume)."
            ),
            "work_pool_name": "scaleway-prod",
            "job_variables": {"env": {"DECP_PROCESSING_PUBLISH": "True"}},
            "tags": tags_closed,
        }
    )
    return specs


def decp_deployment_specs() -> list[dict]:
    """Déploiements DECP : kwargs de `.deploy()` + `entrypoint` et `branch`."""
    decp = "src/flows/decp_processing.py:decp_processing"
    sirene = "src/flows/sirene_preprocess.py:sirene_preprocess"
    scrap = "src/flows/scrap_attributions.py:scrap_attributions"
    tags_decp = ["attributions", "traitement"]
    tags_sirene = ["referentiel"]
    tags_scrap = ["attributions", "scrap"]

    def scrap_env(dist_env, refresh):
        return {
            "env": {
                "DECP_PROCESSING_PUBLISH": "True",
                "DECP_DIST_DIR": f"/srv/shared/decp/{dist_env}/dist",
                "PREFECT_TASKS_REFRESH_CACHE": refresh,
            }
        }

    def scrap_schedule(cible, slug, mode, jours, ancre):
        return Interval(
            timedelta(days=jours),
            anchor_date=datetime.fromisoformat(ancre).replace(tzinfo=UTC),
            timezone="UTC",
            parameters={"mode": mode, "target": cible},
            slug=f"scrap_{slug}_{mode}",
        )

    # Planifications relevées sur le serveur Prefect (déploiement `scrap`, 13/12/2026).
    scrap_schedules = [
        scrap_schedule(
            "marches-securises.fr", "marches-securises", "year", 30, "2026-04-24T06:38"
        ),
        scrap_schedule(
            "marches-securises.fr", "marches-securises", "month", 2, "2026-04-23T05:38"
        ),
        scrap_schedule("klekoon", "klekoon", "year", 30, "2026-04-24T22:38"),
        scrap_schedule("klekoon", "klekoon", "month", 2, "2026-04-23T00:38"),
        scrap_schedule("aws", "aws", "month", 2, "2026-04-22T01:38"),
        scrap_schedule("aws", "aws", "year", 30, "2026-04-24T23:38"),
    ]

    specs = [
        {
            "entrypoint": LAUNCHER,
            "branch": "main",
            "name": "decp-processing",
            "description": "Tous les matins, sur une instance Scaleway éphémère.",
            "work_pool_name": "local",
            "schedules": [_cron("0 4 * * *")],
            "parameters": {
                "env": "prod",
                "deployment": "decp-processing/decp-processing-exec-prod",
                "branch": "main",
                "dist_dir": "/srv/shared/decp/prod/dist",
            },
            "tags": tags_decp,
        },
        {
            "entrypoint": decp,
            "branch": "main",
            "name": "decp-processing-exec-prod",
            "description": "Exécution de decp_processing sur l'instance Scaleway éphémère de prod.",
            "work_pool_name": "scaleway-prod",
            "job_variables": {
                "env": {
                    "DECP_PROCESSING_PUBLISH": "True",
                    "DECP_USE_CACHE": "True",
                }
            },
            "tags": tags_decp,
        },
        {
            "entrypoint": LAUNCHER,
            "branch": "main",
            "name": "decp-processing-dev",
            "description": "Déploiement de la branche dev, sur une instance Scaleway éphémère.",
            "work_pool_name": "local",
            "parameters": {
                "env": "dev",
                "deployment": "decp-processing/decp-processing-exec-dev",
                "branch": "dev",
                "dist_dir": "/srv/shared/decp/dev/dist",
            },
            "tags": tags_decp,
        },
        {
            "entrypoint": decp,
            "branch": "dev",
            "name": "decp-processing-exec-dev",
            "description": "Exécution de decp_processing sur l'instance Scaleway éphémère de dev.",
            "work_pool_name": "scaleway-dev",
            "job_variables": {
                "env": {
                    "DECP_PROCESSING_PUBLISH": "False",
                    "DECP_USE_CACHE": "False",
                }
            },
            "tags": tags_decp,
        },
        {
            "entrypoint": LAUNCHER,
            "branch": "main",
            "name": "sirene-preprocess",
            "description": "Préparation des données SIRENE. Tous les mois, le 3, sur une instance Scaleway éphémère.",
            "work_pool_name": "local",
            "schedules": [_cron("0 2 3 * *")],
            "parameters": {
                "env": "prod",
                "deployment": "sirene-preprocess/sirene-preprocess-exec-prod",
                "branch": "main",
                "dist_dir": None,
            },
            "tags": tags_sirene,
        },
        {
            "entrypoint": sirene,
            "branch": "main",
            "name": "sirene-preprocess-exec-prod",
            "description": "Prétraitement SIRENE sur l'instance Scaleway éphémère de prod.",
            "work_pool_name": "scaleway-prod",
            "job_variables": {"env": {"PREFECT_TASKS_REFRESH_CACHE": "False"}},
            "tags": tags_sirene,
        },
        {
            "entrypoint": LAUNCHER,
            "branch": "main",
            "name": "sirene-preprocess-dev",
            "description": "Préparation des données SIRENE, sur une instance Scaleway éphémère.",
            "work_pool_name": "local",
            "parameters": {
                "env": "dev",
                "deployment": "sirene-preprocess/sirene-preprocess-exec-dev",
                "branch": "dev",
                "dist_dir": None,
            },
            "tags": tags_sirene,
        },
        {
            "entrypoint": sirene,
            "branch": "dev",
            "name": "sirene-preprocess-exec-dev",
            "description": "Prétraitement SIRENE sur l'instance Scaleway éphémère de dev.",
            "work_pool_name": "scaleway-dev",
            "tags": tags_sirene,
        },
        {
            "entrypoint": scrap,
            "branch": "main",
            "name": "scrap-attributions",
            "description": "Scraping des données d'attribution.",
            "work_pool_name": "local",
            "schedules": scrap_schedules,
            "job_variables": scrap_env("prod", "True"),
            "tags": tags_scrap,
        },
        {
            "entrypoint": scrap,
            "branch": "dev",
            "name": "scrap-attributions-dev",
            "description": "Scraping des données d'attribution.",
            "work_pool_name": "local",
            "job_variables": scrap_env("dev", "True"),
            "tags": tags_scrap,
        },
    ]
    for spec in specs:
        spec["tags"] = [*spec["tags"], _env_tag(_env_branch(spec))]
    return specs


def _env_branch(spec: dict) -> str:
    """Branche déterminant l'environnement : celle du déploiement, sauf pour les
    lanceurs `*-dev` (source `main`) dont le paramètre `branch` vaut `dev`."""
    return spec.get("parameters", {}).get("branch", spec["branch"])


if __name__ == "__main__":
    for spec in decp_deployment_specs() + deao_deployment_specs():
        flow.from_source(
            source=GitRepository(url=REPO_URL, branch=spec["branch"]),
            entrypoint=spec["entrypoint"],
        ).deploy(
            **{k: v for k, v in spec.items() if k not in ("branch", "entrypoint")},
            ignore_warnings=True,
        )
