from src.deployments import LAUNCHER, deao_deployment_specs

OPEN = "scrap-appels-doffres-open"
CLOSED = "scrap-appels-doffres-closed"
CLOSED_EXEC = "scrap-appels-doffres-closed-exec-prod"
CLOSED_FLOW = "src/flows/scrap_appels_doffres_closed.py:scrap_appels_doffres_closed"
NOMS = {
    OPEN,
    CLOSED,
    CLOSED_EXEC,
    "deao-processing",
    f"{OPEN}-dev",
    f"{CLOSED}-dev",
    "deao-processing-dev",
}


def _specs() -> dict:
    return {s["name"]: s for s in deao_deployment_specs()}


def test_deao_noms_et_entrypoints():
    specs = _specs()
    assert set(specs) == NOMS
    # scrap-appels-doffres-open → scrap_appels_doffres_open
    for nom in (OPEN, "deao-processing"):
        base = nom.replace("-", "_")
        assert specs[nom]["entrypoint"] == f"src/flows/{base}.py:{base}"
        assert specs[f"{nom}-dev"]["entrypoint"] == f"src/flows/{base}.py:{base}"
    # closed en prod = lanceur ; closed-dev et exec-prod = le flow lui-même
    assert specs[CLOSED]["entrypoint"] == LAUNCHER
    assert specs[CLOSED_EXEC]["entrypoint"] == CLOSED_FLOW
    assert specs[f"{CLOSED}-dev"]["entrypoint"] == CLOSED_FLOW


def test_deao_concurrence():
    specs = _specs()
    assert specs[OPEN]["concurrency_limit"] == 1
    assert specs[CLOSED]["concurrency_limit"] == 1  # le lanceur anti-doublon


def test_deao_dev_sans_publication():
    for nom, s in _specs().items():
        if nom == CLOSED:
            continue  # lanceur : pas de job_variables (voir test lanceur ci-dessous)
        if nom == CLOSED_EXEC:
            assert s["job_variables"]["env"]["DECP_PROCESSING_PUBLISH"] == "True"
            continue
        if not nom.endswith("-dev"):
            assert s["job_variables"]["env"]["DECP_PROCESSING_PUBLISH"] == "True"
            assert "prod" in s["tags"] and "dev" not in s["tags"]
            continue
        assert s["branch"] == "dev"
        assert "schedules" not in s
        assert s["job_variables"]["env"]["DECP_PROCESSING_PUBLISH"] == "False"
        assert "dev" in s["tags"] and "prod" not in s["tags"]


def test_closed_prod_est_un_lanceur_scaleway_sans_volume():
    s = _specs()[CLOSED]
    assert s["work_pool_name"] == "local"
    assert s["parameters"] == {
        "env": "prod",
        "deployment": f"{CLOSED}/{CLOSED_EXEC}",
        "branch": "main",
        "dist_dir": None,
        "avec_volume": False,
    }
    assert "schedules" in s  # crons week (lun-sam) et all (dimanche)
    assert len(s["schedules"]) == 2
    # le mode du flow closed est relayé via run_parameters
    modes = {sch.parameters["run_parameters"]["mode"] for sch in s["schedules"]}
    assert modes == {"week", "all"}


def test_closed_exec_prod_sur_scaleway_sans_dirs_locaux_en_job_vars():
    s = _specs()[CLOSED_EXEC]
    assert s["work_pool_name"] == "scaleway-prod"
    assert "schedules" not in s
    # DEAO_DATA_DIR / DEAO_DIST_DIR viennent du user-data de l'instance
    # (/work/...), jamais des job_variables qui les écraseraient.
    env = s["job_variables"]["env"]
    assert env == {"DECP_PROCESSING_PUBLISH": "True"}


def test_seul_closed_exec_est_sur_scaleway():
    for s in deao_deployment_specs():
        if s["name"] == CLOSED_EXEC:
            assert s["work_pool_name"] == "scaleway-prod"
        else:
            assert "launcher" not in s["entrypoint"] or s["name"] == CLOSED
            assert not s["work_pool_name"].startswith("scaleway")


def test_deao_env_dirs_pool_local():
    specs = _specs()
    for nom in (OPEN, "deao-processing", f"{CLOSED}-dev"):
        env = specs[nom]["job_variables"]["env"]
        env_nom = "dev" if nom.endswith("-dev") else "prod"
        assert env["DEAO_DATA_DIR"] == f"/home/yunohost.app/prefect/deao/{env_nom}"
        assert env["DEAO_DIST_DIR"] == f"/srv/shared/deao/{env_nom}/dist"


def test_deao_tags():
    specs = _specs()
    assert set(specs[OPEN]["tags"]) == {
        "appels-offres",
        "scrap",
        "boamp",
        "joue",
        "prod",
    }
    assert set(specs[CLOSED]["tags"]) == {"appels-offres", "scrap", "prod"}
    assert set(specs[CLOSED_EXEC]["tags"]) == {"appels-offres", "scrap", "prod"}
    assert set(specs["deao-processing-dev"]["tags"]) == {
        "appels-offres",
        "traitement",
        "dev",
    }


def test_deao_data_dir_distinct_par_environnement():
    specs = _specs()
    for nom in (OPEN, "deao-processing", CLOSED):
        if nom == CLOSED:
            prod_dir = None  # lanceur : pas de DEAO_DATA_DIR en job_variables
            dev_dir = specs[f"{nom}-dev"]["job_variables"]["env"]["DEAO_DATA_DIR"]
        else:
            prod_dir = specs[nom]["job_variables"]["env"]["DEAO_DATA_DIR"]
            dev_dir = specs[f"{nom}-dev"]["job_variables"]["env"]["DEAO_DATA_DIR"]
        assert dev_dir != prod_dir or prod_dir is None
        assert dev_dir.endswith("/dev")
