from src.deployments import deao_deployment_specs, decp_deployment_specs

PRODUITS = {"attributions", "appels-offres"}
ETAPES = {"scrap", "traitement", "referentiel"}
SOURCES = {"boamp", "joue", "aws", "marches-securises", "dume", "klekoon"}
ENVS = {"prod", "dev"}


def _toutes():
    return decp_deployment_specs() + deao_deployment_specs()


def test_tags_familles():
    for s in _toutes():
        tags = set(s["tags"])
        assert tags <= PRODUITS | ETAPES | SOURCES | ENVS, s["name"]
        assert len(tags & ENVS) == 1, s["name"]
        assert len(tags & ETAPES) == 1, s["name"]
        assert tags & PRODUITS or tags & {"referentiel"}, s["name"]


def test_tags_env_selon_la_branche():
    for s in _toutes():
        branche = s.get("parameters", {}).get("branch", s["branch"])
        assert ("dev" if branche == "dev" else "prod") in s["tags"], s["name"]


def test_tags_decp():
    specs = {s["name"]: s for s in decp_deployment_specs()}
    for nom in ("decp-processing", "decp-processing-exec-prod"):
        assert set(specs[nom]["tags"]) == {"attributions", "traitement", "prod"}
    assert set(specs["decp-processing-exec-dev"]["tags"]) == {
        "attributions",
        "traitement",
        "dev",
    }
    assert set(specs["sirene-preprocess"]["tags"]) == {"referentiel", "prod"}
    assert not set(specs["scrap-attributions"]["tags"]) & SOURCES
    assert not set(specs["scrap-attributions-dev"]["tags"]) & SOURCES


def test_decp_specs_inchanges():
    specs = {s["name"]: s for s in decp_deployment_specs()}
    assert set(specs) == {
        "decp-processing",
        "decp-processing-exec-prod",
        "decp-processing-dev",
        "decp-processing-exec-dev",
        "sirene-preprocess",
        "sirene-preprocess-exec-prod",
        "sirene-preprocess-dev",
        "sirene-preprocess-exec-dev",
        "scrap-attributions",
        "scrap-attributions-dev",
    }
    (planif,) = specs["decp-processing"]["schedules"]
    assert (planif.cron, planif.timezone) == ("0 4 * * *", "Europe/Paris")
    assert specs["decp-processing"]["work_pool_name"] == "local"
    assert specs["decp-processing-exec-prod"]["work_pool_name"] == "scaleway-prod"


def test_planifications_scrap_attributions_valides():
    # Cibles et modes acceptés par scrap_attributions : une faute de frappe ne
    # lèverait qu'à l'exécution planifiée.
    specs = {s["name"]: s for s in decp_deployment_specs()}
    planifs = specs["scrap-attributions"]["schedules"]
    assert {(p.parameters["target"], p.parameters["mode"]) for p in planifs} == {
        (cible, mode)
        for cible in ("marches-securises.fr", "klekoon", "aws")
        for mode in ("month", "year")
    }
    assert len({p.slug for p in planifs}) == len(planifs)
    assert "schedules" not in specs["scrap-attributions-dev"]
