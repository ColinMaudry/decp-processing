# ruff: noqa: F811
import dataclasses
import io
from datetime import date, datetime, timezone
from types import SimpleNamespace

import polars as pl
import pytest

from src import config
from src.flows.deao_processing import deao_processing
from src.flows.scrap_appels_doffres_open import selection_publiee
from src.tasks.deao.report import lignes_rapport_sources
from src.tasks.deao.schema import open_schema, published_schema
from src.tasks.track_changes import DTYPE_DATE_UTC
from tests.deao_fakes import fake_datagouv  # noqa: F401

OPEN = "ds-a"
PARQUET_A, CSV_A, SCHEMA_A = "res-a-parquet", "res-a-csv", "res-a-schema"
PARQUET_B = "b86dd1f4-68f5-4847-9a25-c6d234aa3d66"


def _source_parquet(code: str, n: int = 3, uids: list[str] | None = None) -> bytes:
    uids = uids or [f"{code}-{i}" for i in range(n)]
    df = pl.DataFrame(
        {
            "uid": uids,
            "sourceDataset": [code] * len(uids),
            "statut": ["ouvert"] * len(uids),
            "objet": ["travaux"] * len(uids),
            "acheteur_id_source": ["siret"] * len(uids),
        }
    )
    buf = io.BytesIO()
    selection_publiee(df).write_parquet(buf)
    return buf.getvalue()


def _patch_reference(monkeypatch, chemin) -> None:
    """Remplace le téléchargement de la référence publiée — cherché dans
    src.flows.deao_processing — par un parquet local (issue #205)."""
    from src.flows import deao_processing as module

    monkeypatch.setattr(
        module, "telecharger_reference_deao", lambda dest_dir: chemin, raising=False
    )


@pytest.fixture
def env(monkeypatch, tmp_path, fake_datagouv):
    registre = config.DEAO_REGISTRE
    assert {s.code for s in registre} == {"boamp", "joue"}
    dist = tmp_path / "dist"
    monkeypatch.setattr(config, "DEAO_DIST_DIR", dist)
    monkeypatch.setattr(config, "DEAO_DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(config, "DECP_PROCESSING_PUBLISH", "true")
    monkeypatch.setattr(config, "SOLO_DEAO_SCRAPS", [])
    monkeypatch.setattr(config, "DEAO_OPEN_DATASET_ID", OPEN)
    monkeypatch.setattr(config, "DEAO_OPEN_PARQUET_RESOURCE_ID", PARQUET_A)
    monkeypatch.setattr(config, "DEAO_OPEN_CSV_RESOURCE_ID", CSV_A)
    monkeypatch.setattr(config, "DEAO_SCHEMA_RESOURCE_ID", SCHEMA_A)
    monkeypatch.setattr(config, "DEAO_CLOSED_PARQUET_RESOURCE_ID", PARQUET_B)
    monkeypatch.setattr(config, "DEAO_MIN_ROWS_TO_PUBLISH", 1)
    for s in registre:
        fake_datagouv.fichiers[s.resource_id] = _source_parquet(s.code)
    # Fausse référence publiée par défaut (issue #205) : parquet local sans aucun
    # uid connu, pour ne déclencher aucun téléchargement réseau.
    ref = tmp_path / "reference" / "deao.parquet"
    ref.parent.mkdir(parents=True)
    pl.DataFrame(
        {
            "uid": pl.Series([], dtype=pl.String),
            "dateDerniereModification": pl.Series([], dtype=pl.Date),
            "statut": pl.Series([], dtype=pl.String),
            "ajoute_le": pl.Series([], dtype=DTYPE_DATE_UTC),
            "modification_ajoutee_le": pl.Series([], dtype=DTYPE_DATE_UTC),
        }
    ).write_parquet(ref)
    _patch_reference(monkeypatch, ref)
    return SimpleNamespace(dist=dist, registre=registre, monkeypatch=monkeypatch)


def _registre(env, **par_code):
    env.monkeypatch.setattr(
        config,
        "DEAO_REGISTRE",
        tuple(dataclasses.replace(s, **par_code.get(s.code, {})) for s in env.registre),
    )


def _rid(env, code):
    return next(s.resource_id for s in env.registre if s.code == code)


def test_agregats_et_publication(fake_datagouv, env):
    deao_processing()
    assert {(d, r) for d, r, _ in fake_datagouv.publies} == {
        (OPEN, PARQUET_A),
        (OPEN, CSV_A),
        (OPEN, SCHEMA_A),
        ("ds-b", PARQUET_B),
    }
    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert set(closed["sourceDataset"]) == {"boamp", "joue"}
    assert dict(closed.schema) == published_schema()
    assert (env.dist / "deao.csv.gz").exists()
    assert (env.dist / "schema.json").exists()


def test_source_absente_rien_publie(fake_datagouv, env):
    del fake_datagouv.fichiers[_rid(env, "joue")]
    with pytest.raises(Exception, match="joue"):
        deao_processing()
    assert fake_datagouv.publies == []


def test_source_sous_minimum_rien_publie(fake_datagouv, env):
    _registre(env, boamp={"min_rows": 5})
    with pytest.raises(Exception, match="boamp"):
        deao_processing()
    assert fake_datagouv.publies == []


def test_uid_en_double_rien_publie(fake_datagouv, env):
    fake_datagouv.fichiers[_rid(env, "joue")] = _source_parquet(
        "joue", uids=["boamp-0"]
    )
    with pytest.raises(Exception, match="uid"):
        deao_processing()
    assert fake_datagouv.publies == []


def test_schema_non_conforme_rien_publie(fake_datagouv, env):
    df = pl.read_parquet(io.BytesIO(fake_datagouv.fichiers[_rid(env, "joue")])).drop(
        "objet"
    )
    buf = io.BytesIO()
    df.write_parquet(buf)
    fake_datagouv.fichiers[_rid(env, "joue")] = buf.getvalue()
    with pytest.raises(Exception, match="schéma"):
        deao_processing()
    assert fake_datagouv.publies == []


def test_source_dataset_etranger_rien_publie(fake_datagouv, env):
    """Une ligne d'une autre source dans un fichier (ex. Closed Data dans boamp) bloque tout."""
    df = pl.read_parquet(io.BytesIO(fake_datagouv.fichiers[_rid(env, "boamp")]))
    df = df.with_columns(
        pl.when(pl.col("uid") == "boamp-0")
        .then(pl.lit("plateforme_fermee"))
        .otherwise(pl.col("sourceDataset"))
        .alias("sourceDataset")
    )
    buf = io.BytesIO()
    df.write_parquet(buf)
    fake_datagouv.fichiers[_rid(env, "boamp")] = buf.getvalue()
    with pytest.raises(RuntimeError, match="sourceDataset"):
        deao_processing()
    assert fake_datagouv.publies == []


@pytest.mark.parametrize(
    "variable",
    [
        "DEAO_OPEN_DATASET_ID",
        "DEAO_CLOSED_DATASET_ID",
        "DEAO_CLOSED_PARQUET_RESOURCE_ID",
    ],
)
def test_identifiant_vide_rien_publie(fake_datagouv, env, variable):
    env.monkeypatch.setattr(config, variable, "")
    with pytest.raises(RuntimeError, match=variable):
        deao_processing()
    assert fake_datagouv.publies == []


def test_identifiant_vide_sans_publication_ok(fake_datagouv, env):
    env.monkeypatch.setattr(config, "DEAO_OPEN_DATASET_ID", "")
    env.monkeypatch.setattr(config, "SOLO_DEAO_SCRAPS", ["x"])
    deao_processing()
    assert fake_datagouv.publies == []


def test_lecture_independante_de_deao_sources(fake_datagouv, env):
    from src.flows import scrap_appels_doffres_open

    env.monkeypatch.setattr(scrap_appels_doffres_open, "DEAO_SOURCES", ("boamp",))
    env.monkeypatch.setattr(config, "DEAO_SOURCES", ("boamp",), raising=False)
    deao_processing()
    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert set(closed["sourceDataset"]) == {"boamp", "joue"}


def test_source_skip_non_lue(fake_datagouv, env):
    _registre(env, joue={"skip": True})
    deao_processing()
    assert not any(_rid(env, "joue") in url for url in fake_datagouv.appels)
    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert set(closed["sourceDataset"]) == {"boamp"}


def test_agregat_open_data_restreint(fake_datagouv, env):
    _registre(env, joue={"open_data": False})
    deao_processing()
    ouvert = pl.read_parquet(env.dist / "deao.parquet")
    complet = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert set(ouvert["sourceDataset"]) == {"boamp"}
    assert set(complet["sourceDataset"]) == {"boamp", "joue"}


def test_solo_aucune_publication(fake_datagouv, env):
    env.monkeypatch.setattr(config, "SOLO_DEAO_SCRAPS", ["x"])
    deao_processing()
    assert fake_datagouv.publies == []
    assert (env.dist / "deao.parquet").exists()
    assert (env.dist / "closed" / "deao.parquet").exists()


def test_rapport_par_source():
    df = pl.concat(
        [pl.read_parquet(io.BytesIO(_source_parquet(c))) for c in ("boamp", "joue")]
    )
    indicateurs = {r["indicateur"]: r["valeur"] for r in lignes_rapport_sources(df)}
    assert indicateurs["lignes:boamp"] == 3
    assert indicateurs["statut:joue:ouvert"] == 3
    assert indicateurs["acheteur_id_source:boamp:siret"] == 3
    assert indicateurs["remplissage:objet:boamp"] == 1.0


def test_ancien_fichier_accepte_et_renomme(fake_datagouv, env):
    # fichier joue publié avant le déploiement : idAvisInitial au lieu de id,
    # sans les 8 nouvelles colonnes
    rid = _rid(env, "joue")
    df = pl.read_parquet(io.BytesIO(fake_datagouv.fichiers[rid]))
    df = df.rename({"id": "idAvisInitial"}).drop(
        "acheteur_codePostal",
        "urlDce",
        "urlReglementConsultation",
        "considerationsSociales",
        "considerationsEnvironnementales",
        "marcheReserve",
        "variantes",
        "groupementCommandes",
    )
    buf = io.BytesIO()
    df.write_parquet(buf)
    fake_datagouv.fichiers[rid] = buf.getvalue()
    deao_processing()
    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert dict(closed.schema) == published_schema()


def test_dates_ajoute_le_modification_ajoutee_le(fake_datagouv, env, tmp_path):
    """Fausse référence avec un couple (uid, dateDerniereModification) connu :
    ajoute_le / modification_ajoutee_le repris de la référence pour l'uid connu,
    RUN_TIMESTAMP pour les nouveaux — dans les deux agrégats publiés a et b
    (issue #205)."""
    run_ts = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    env.monkeypatch.setattr(config, "RUN_TIMESTAMP", run_ts)
    ref_ajoute_le = datetime(2026, 11, 10, 8, 0, tzinfo=timezone.utc)
    ref_modif = datetime(2026, 11, 15, 9, 0, tzinfo=timezone.utc)
    # boamp-0 a une dateDerniereModification connue de la fausse référence
    rid = _rid(env, "boamp")
    df = pl.read_parquet(io.BytesIO(fake_datagouv.fichiers[rid]))
    df = df.with_columns(
        pl.when(pl.col("uid") == "boamp-0")
        .then(pl.lit(date(2026, 11, 20)))
        .otherwise(pl.col("dateDerniereModification"))
        .alias("dateDerniereModification")
    )
    buf = io.BytesIO()
    df.write_parquet(buf)
    fake_datagouv.fichiers[rid] = buf.getvalue()
    # Fausse référence publiée : un seul couple (uid, dateDerniereModification) connu
    ref = tmp_path / "ref_connue" / "deao.parquet"
    ref.parent.mkdir(parents=True)
    pl.DataFrame(
        {
            "uid": ["boamp-0"],
            "dateDerniereModification": [date(2026, 11, 20)],
            "statut": ["ouvert"],
            "ajoute_le": [ref_ajoute_le],
            "modification_ajoutee_le": [ref_modif],
        }
    ).write_parquet(ref)
    _patch_reference(env.monkeypatch, ref)

    deao_processing()

    # Datasets a (Open Data) et b (complet) : mêmes dates calculées
    for chemin in (env.dist / "deao.parquet", env.dist / "closed" / "deao.parquet"):
        df = pl.read_parquet(chemin)
        assert df.schema["ajoute_le"] == DTYPE_DATE_UTC
        assert df.schema["modification_ajoutee_le"] == DTYPE_DATE_UTC
        assert df["ajoute_le"].null_count() == 0
        assert df["modification_ajoutee_le"].null_count() == 0
        connu = df.filter(pl.col("uid") == "boamp-0")
        assert not connu.is_empty()
        assert (connu["ajoute_le"] == ref_ajoute_le).all()
        assert (connu["modification_ajoutee_le"] == ref_modif).all()
        nouveaux = df.filter(pl.col("uid") != "boamp-0")
        assert nouveaux.height > 0
        assert (nouveaux["ajoute_le"] == run_ts).all()
        assert (nouveaux["modification_ajoutee_le"] == run_ts).all()


def test_annulation_sans_nouvel_avis_renouvelle_la_modification(
    fake_datagouv, env, tmp_path
):
    """Une consultation connue qui passe à « annule » sans changer de
    dateDerniereModification (plateforme scrapée) : nouvelle version, donc
    modification_ajoutee_le = run ; ajoute_le reste celui de la référence."""
    run_ts = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    env.monkeypatch.setattr(config, "RUN_TIMESTAMP", run_ts)
    ref_ajoute_le = datetime(2026, 11, 10, 8, 0, tzinfo=timezone.utc)
    ref_modif = datetime(2026, 11, 15, 9, 0, tzinfo=timezone.utc)
    rid = _rid(env, "boamp")
    df = pl.read_parquet(io.BytesIO(fake_datagouv.fichiers[rid]))
    df = df.with_columns(
        pl.when(pl.col("uid") == "boamp-1")
        .then(pl.lit("annule"))
        .otherwise(pl.col("statut"))
        .alias("statut")
    )
    buf = io.BytesIO()
    df.write_parquet(buf)
    fake_datagouv.fichiers[rid] = buf.getvalue()
    ref = tmp_path / "ref_annulation" / "deao.parquet"
    ref.parent.mkdir(parents=True)
    pl.DataFrame(
        {
            "uid": ["boamp-0", "boamp-1"],
            "dateDerniereModification": pl.Series([None, None], dtype=pl.Date),
            "statut": ["ouvert", "ouvert"],
            "ajoute_le": [ref_ajoute_le] * 2,
            "modification_ajoutee_le": [ref_modif] * 2,
        }
    ).write_parquet(ref)
    _patch_reference(env.monkeypatch, ref)

    deao_processing()

    df = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    dates = {
        uid: (ajoute, modif)
        for uid, ajoute, modif in df.select(
            "uid", "ajoute_le", "modification_ajoutee_le"
        ).iter_rows()
    }
    assert dates["boamp-0"] == (ref_ajoute_le, ref_modif)
    assert dates["boamp-1"] == (ref_ajoute_le, run_ts)


def test_ancienne_source_sans_colonnes_dates(fake_datagouv, env):
    """Une ancienne source publiée sans ajoute_le/modification_ajoutee_le est lue
    sans erreur (COLONNES_TRANSITOIRES) et les dates sont calculées (issue #205)."""
    rid = _rid(env, "joue")
    df = pl.read_parquet(io.BytesIO(fake_datagouv.fichiers[rid])).drop(
        "ajoute_le", "modification_ajoutee_le"
    )
    buf = io.BytesIO()
    df.write_parquet(buf)
    fake_datagouv.fichiers[rid] = buf.getvalue()

    deao_processing()

    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert dict(closed.schema) == published_schema()
    # Référence vide par défaut : toutes les lignes prennent RUN_TIMESTAMP
    assert closed["ajoute_le"].null_count() == 0
    assert closed["modification_ajoutee_le"].null_count() == 0


def test_reference_indisponible_echec_avant_publication(fake_datagouv, env):
    """Référence indisponible : ReferenceIndisponible levé avant toute publication
    (issue #205)."""
    from src.flows import deao_processing as module
    from src.tasks.track_changes import ReferenceIndisponible

    def _indisponible(dest_dir):
        raise ReferenceIndisponible("référence indisponible (test)")

    env.monkeypatch.setattr(
        module, "telecharger_reference_deao", _indisponible, raising=False
    )
    with pytest.raises(ReferenceIndisponible, match="indisponible"):
        deao_processing()
    assert fake_datagouv.publies == []


def test_dataset_a_sans_champs_fermes(fake_datagouv, env):
    deao_processing()
    ouvert = pl.read_parquet(env.dist / "deao.parquet")
    assert "urlDce" not in ouvert.columns and "id" in ouvert.columns
    assert dict(ouvert.schema) == open_schema()


def test_source_fermee_absente_non_bloquante(fake_datagouv, env):
    _registre(env, joue={"open_data": False})
    del fake_datagouv.fichiers[_rid(env, "joue")]
    deao_processing()
    assert (OPEN, PARQUET_A) in {(d, r) for d, r, _ in fake_datagouv.publies}
    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert set(closed["sourceDataset"]) == {"boamp"}


def test_source_fermee_sous_minimum_non_bloquante(fake_datagouv, env):
    _registre(env, joue={"open_data": False, "min_rows": 99})
    deao_processing()
    assert ("ds-b", PARQUET_B) in {(d, r) for d, r, _ in fake_datagouv.publies}
    closed = pl.read_parquet(env.dist / "closed" / "deao.parquet")
    assert set(closed["sourceDataset"]) == {"boamp"}


def test_source_fermee_ecartee_signalee(fake_datagouv, env, monkeypatch):
    _registre(env, joue={"open_data": False})
    del fake_datagouv.fichiers[_rid(env, "joue")]
    from src.flows import deao_processing as module

    lignes = []
    monkeypatch.setattr(
        module, "publier_rapport", lambda rapport: lignes.extend(rapport)
    )
    deao_processing()
    assert {"indicateur": "source_ecartee:joue", "valeur": 1} in lignes


def test_compteurs_dedoublonnage_dans_rapport(fake_datagouv, env, monkeypatch):
    from src.flows import deao_processing as module

    lignes = []
    monkeypatch.setattr(
        module, "publier_rapport", lambda rapport: lignes.extend(rapport)
    )
    deao_processing()
    assert {"indicateur": "dedoublonnage_retire", "valeur": 0} in lignes


def test_rapport_dce_seulement_avec_plateformes(fake_datagouv, env, monkeypatch):
    from src.flows import deao_processing as module

    lignes, appels = [], []
    monkeypatch.setattr(module, "publier_rapport", lambda r: lignes.extend(r))
    monkeypatch.setattr(
        module,
        "lignes_rapport_dce",
        lambda: appels.append(1) or [{"indicateur": "dce:nombre", "valeur": 7}],
    )
    deao_processing()
    assert appels == [] and not any(r["indicateur"].startswith("dce:") for r in lignes)

    _registre(env, joue={"open_data": False, "plateforme": "atexo"})
    deao_processing()
    assert appels == [1]
    assert {"indicateur": "dce:nombre", "valeur": 7} in lignes
