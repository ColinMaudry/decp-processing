"""Tests du téléchargement de la référence publiée, de RUN_TIMESTAMP et du calcul
des dates ajoute_le / modification_ajoutee_le (issue #205)."""

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from src import config
from src.tasks import track_changes

UTC = timezone.utc

# Dataset / ressource data.gouv.fr de la référence DECP publiée (repli S3)
REF_DATASET = "608c055b35eb4e6ee20eb325"
REF_RESSOURCE = "11cea8e8-df3e-4ed1-932b-781e2635e432"


class FakeS3:
    """Faux bucket S3 : list_objects_v2 + download_file, comme tests/test_bucket_sync.py."""

    def __init__(self):
        self.objects: dict[
            str, dict
        ] = {}  # clé -> {"Body": bytes, "LastModified": datetime}
        self.telechargements: list[str] = []

    def list_objects_v2(self, Bucket, Prefix, **kwargs):
        entrees = [
            {
                "Key": cle,
                "Size": len(obj["Body"]),
                "LastModified": obj.get(
                    "LastModified", datetime(2020, 1, 1, tzinfo=UTC)
                ),
            }
            for cle, obj in sorted(self.objects.items())
            if cle.startswith(Prefix)
        ]
        return {"Contents": entrees} if entrees else {}

    def download_file(self, Bucket, Key, Filename):
        self.telechargements.append(Key)
        Path(Filename).write_bytes(self.objects[Key]["Body"])


class FakeDataGouv:
    """Faux data.gouv.fr : métadonnées de ressource (GET) puis fichier (stream)."""

    def __init__(self):
        self.fichiers: dict[str, bytes] = {}  # resource_id -> contenu
        self.en_erreur: set[str] = set()  # GET métadonnées -> 500
        self.erreurs_fichier: set[str] = set()  # téléchargement du fichier -> 500
        self.appels: list[str] = []

    def get(self, url, headers):
        self.appels.append(url)
        m = re.search(r"/datasets/([^/]+)/resources/([^/]+)/$", url)
        assert m, url
        dataset, rid = m.group(1), m.group(2)
        if rid in self.en_erreur:
            return httpx.Response(500)
        if rid not in self.fichiers:
            return httpx.Response(404)
        return httpx.Response(
            200,
            json={
                "url": f"https://fichiers.exemple.org/f/{dataset}/{rid}/fichier.parquet"
            },
        )

    def telecharger(self, url, headers, dest):
        self.appels.append(url)
        m = re.search(r"/f/[^/]+/([^/]+)/", url)
        rid = m.group(1)
        if rid in self.erreurs_fichier:
            return 500
        Path(dest).write_bytes(self.fichiers[rid])
        return 200


@pytest.fixture
def fake_s3(monkeypatch):
    fake = FakeS3()
    monkeypatch.setattr(track_changes, "_s3_client", lambda: fake)
    return fake


@pytest.fixture
def s3_en_panne(monkeypatch):
    def _ko():
        raise RuntimeError("S3 indisponible")

    monkeypatch.setattr(track_changes, "_s3_client", _ko)


@pytest.fixture
def fake_datagouv(monkeypatch):
    monkeypatch.setattr(config, "DATAGOUVFR_API_KEY", "cle-test")
    fake = FakeDataGouv()
    monkeypatch.setattr(track_changes, "http_get", fake.get)
    monkeypatch.setattr(track_changes, "http_telecharger", fake.telecharger)
    return fake


@pytest.fixture
def deao_config(monkeypatch):
    monkeypatch.setattr(config, "DEAO_CLOSED_DATASET_ID", "ds-complet")
    monkeypatch.setattr(config, "DEAO_CLOSED_PARQUET_RESOURCE_ID", "res-parquet")


# --- DECP : S3 d'abord ---


def test_s3_ok_dernier_objet_retenu(fake_s3, fake_datagouv, tmp_path):
    fake_s3.objects = {
        "decp/2026-11-20/decp.parquet/decp.parquet": {"Body": b"vieux"},
        "decp/2026-11-24/decp.parquet/decp.parquet": {"Body": b"recent"},
        "decp/2026-11-22/decp.parquet/decp.parquet": {"Body": b"milieu"},
        # hors prefix decp/ : ignoré
        "sirene/2026-11/decp.parquet": {"Body": b"autre prefixe"},
        # pas un parquet : ignoré
        "decp/2026-11-25/notes.txt": {"Body": b"pas un parquet"},
    }
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin == tmp_path / "decp.parquet"
    assert chemin.read_bytes() == b"recent"
    assert fake_s3.telechargements == ["decp/2026-11-24/decp.parquet/decp.parquet"]
    assert fake_datagouv.appels == []  # pas de repli data.gouv.fr


def test_s3_ignorer_objets_hors_pattern_de_publication(
    fake_s3, fake_datagouv, tmp_path
):
    """Seules les clés decp/<AAAA-MM-JJ>/decp.parquet/decp.parquet sont des
    publications. Un objet hors pattern (ex. decp/decp.parquet restauré avec un
    LastModified plus récent) ne doit jamais être élu comme référence : c'est ce
    qui a fait choisir un vieux fichier à uid obsolète en décembre 2026."""
    fake_s3.objects = {
        "decp/2026-11-24/decp.parquet/decp.parquet": {
            "Body": b"publication du 24",
            "LastModified": datetime(2026, 11, 24, tzinfo=UTC),
        },
        "decp/decp.parquet": {
            "Body": b"leurre sans date dans la cle",
            "LastModified": datetime(2026, 11, 26, tzinfo=UTC),
        },
        "decp/decp_2026-06-01.parquet": {
            "Body": b"autre leurre",
            "LastModified": datetime(2026, 11, 25, tzinfo=UTC),
        },
    }
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin.read_bytes() == b"publication du 24"
    assert fake_s3.telechargements == ["decp/2026-11-24/decp.parquet/decp.parquet"]


def test_s3_sans_publication_repli_datagouv(fake_s3, fake_datagouv, tmp_path):
    """Que des objets hors pattern sous decp/ = aucune publication : repli data.gouv.fr."""
    fake_s3.objects = {"decp/decp.parquet": {"Body": b"leurre"}}
    fake_datagouv.fichiers[REF_RESSOURCE] = b"reference publiee"
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin.read_bytes() == b"reference publiee"
    assert fake_s3.telechargements == []


def test_s3_ko_repli_datagouv(s3_en_panne, fake_datagouv, tmp_path):
    fake_datagouv.fichiers[REF_RESSOURCE] = b"reference publiee"
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin == tmp_path / "decp.parquet"
    assert chemin.read_bytes() == b"reference publiee"
    assert (
        f"/datasets/{REF_DATASET}/resources/{REF_RESSOURCE}/" in fake_datagouv.appels[0]
    )
    assert len(fake_datagouv.appels) == 2  # métadonnées de la ressource + fichier


def test_s3_sans_parquet_repli_datagouv(fake_s3, fake_datagouv, tmp_path):
    fake_s3.objects = {"sirene/2026-11/sirene.parquet": {"Body": b"x"}}
    fake_datagouv.fichiers[REF_RESSOURCE] = b"reference publiee"
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin.read_bytes() == b"reference publiee"
    assert fake_s3.telechargements == []


def test_echec_download_s3_repli_datagouv(
    fake_s3, fake_datagouv, tmp_path, monkeypatch
):
    fake_s3.objects = {"decp/2026-11-24/decp.parquet/decp.parquet": {"Body": b"x"}}

    def _download_ko(Bucket, Key, Filename):
        raise RuntimeError("download S3 interrompu")

    monkeypatch.setattr(fake_s3, "download_file", _download_ko)
    fake_datagouv.fichiers[REF_RESSOURCE] = b"reference publiee"
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin.read_bytes() == b"reference publiee"
    assert [p.name for p in tmp_path.iterdir()] == ["decp.parquet"]  # pas de .tmp


# --- DECP : les deux sources KO -> ReferenceIndisponible ---


def test_deux_sources_ko_reference_indisponible(s3_en_panne, fake_datagouv, tmp_path):
    with pytest.raises(track_changes.ReferenceIndisponible):
        track_changes.telecharger_reference_decp(tmp_path)
    assert list(tmp_path.iterdir()) == []  # aucun fichier partiel laissé


def test_metadonnees_ko_reference_indisponible(s3_en_panne, fake_datagouv, tmp_path):
    fake_datagouv.en_erreur.add(REF_RESSOURCE)
    with pytest.raises(track_changes.ReferenceIndisponible):
        track_changes.telecharger_reference_decp(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_fichier_ko_reference_indisponible(s3_en_panne, fake_datagouv, tmp_path):
    fake_datagouv.fichiers[REF_RESSOURCE] = b"reference publiee"
    fake_datagouv.erreurs_fichier.add(REF_RESSOURCE)
    with pytest.raises(track_changes.ReferenceIndisponible):
        track_changes.telecharger_reference_decp(tmp_path)
    assert list(tmp_path.iterdir()) == []  # pas de .tmp laissé


# --- DEAO : data.gouv.fr directement ---


def test_deao_datagouv_direct(fake_datagouv, deao_config, tmp_path):
    fake_datagouv.fichiers["res-parquet"] = b"reference deao"
    chemin = track_changes.telecharger_reference_deao(tmp_path)
    assert chemin == tmp_path / "deao.parquet"
    assert chemin.read_bytes() == b"reference deao"
    assert "/datasets/ds-complet/resources/res-parquet/" in fake_datagouv.appels[0]
    assert len(fake_datagouv.appels) == 2


def test_deao_ko_reference_indisponible(fake_datagouv, deao_config, tmp_path):
    with pytest.raises(track_changes.ReferenceIndisponible):
        track_changes.telecharger_reference_deao(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_deao_non_configure_reference_indisponible(
    fake_datagouv, tmp_path, monkeypatch
):
    monkeypatch.setattr(config, "DEAO_CLOSED_DATASET_ID", "")
    monkeypatch.setattr(config, "DEAO_CLOSED_PARQUET_RESOURCE_ID", "")
    with pytest.raises(track_changes.ReferenceIndisponible):
        track_changes.telecharger_reference_deao(tmp_path)
    assert fake_datagouv.appels == []  # pas d'appel réseau si non configuré


# --- Dispatch ---


def test_telecharger_reference_dispatch(fake_datagouv, deao_config, tmp_path):
    fake_datagouv.fichiers["res-parquet"] = b"reference deao"
    chemin = track_changes.telecharger_reference("deao", tmp_path)
    assert chemin == tmp_path / "deao.parquet"


def test_telecharger_reference_inconnu(fake_datagouv, tmp_path):
    with pytest.raises(ValueError, match="inconnu"):
        track_changes.telecharger_reference("autre", tmp_path)


# --- RUN_TIMESTAMP ---


def test_run_timestamp_utc_tz_aware():
    assert config.RUN_TIMESTAMP.tzinfo is not None
    assert config.RUN_TIMESTAMP.utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    "valeur, attendu",
    [
        ("2026-11-24T10:30:00+00:00", datetime(2026, 11, 24, 10, 30, tzinfo=UTC)),
        # naive -> UTC
        ("2026-11-24T10:30:00", datetime(2026, 11, 24, 10, 30, tzinfo=UTC)),
        # autre fuseau -> converti en UTC
        ("2026-11-24T12:30:00+02:00", datetime(2026, 11, 24, 10, 30, tzinfo=UTC)),
    ],
)
def test_run_timestamp_depuis_env(valeur, attendu):
    assert config._run_timestamp_depuis_env(valeur) == attendu


def test_run_timestamp_depuis_env_vide_maintenant():
    ts = config._run_timestamp_depuis_env("")
    assert ts.tzinfo is not None
    assert ts.utcoffset() == timedelta(0)
    assert abs((datetime.now(UTC) - ts).total_seconds()) < 60


# --- Calcul : extraire_etat_reference + ajouter_dates (4 scénarios × 2 clés) ---

DTYPE_UTC = pl.Datetime("us", "UTC")
RUN_TS = datetime(2026, 11, 24, 10, 30, tzinfo=UTC)
REF_AJOUTE_U1 = datetime(2026, 11, 10, 8, 0, tzinfo=UTC)
REF_AJOUTE_U2 = datetime(2026, 11, 11, 8, 0, tzinfo=UTC)
REF_MODIF_C1 = datetime(2026, 11, 15, 9, 0, tzinfo=UTC)
REF_MODIF_C2 = datetime(2026, 11, 16, 9, 0, tzinfo=UTC)

# Clés de modification des deux pipelines : DECP (attributions) et DEAO (appels d'offres)
CLES_MODIF = ["modification_id", "dateDerniereModification"]


def _lf_reference(cle: str, avec_dates: bool = True) -> pl.LazyFrame:
    """Référence publiée en mémoire : u1 a deux clés de modification (c1, c2), u2 une (c1)."""
    data: dict = {
        "uid": ["u1", "u1", "u2"],
        cle: ["c1", "c2", "c1"],
        "valeur": [1, 2, 3],
    }
    if avec_dates:
        data["ajoute_le"] = [REF_AJOUTE_U1, REF_AJOUTE_U1, REF_AJOUTE_U2]
        data["modification_ajoutee_le"] = [REF_MODIF_C1, REF_MODIF_C2, REF_MODIF_C1]
    return pl.DataFrame(data).lazy()


def _lf_courant(cle: str, lignes: list[tuple[str, str]]) -> pl.LazyFrame:
    """Données du run courant : une ligne par couple (uid, clé de modification)."""
    return pl.DataFrame(
        {
            "uid": [uid for uid, _ in lignes],
            cle: [c for _, c in lignes],
            "valeur": list(range(len(lignes))),
        }
    ).lazy()


def _calculer(cle: str, lf: pl.LazyFrame, lf_ref: pl.LazyFrame) -> pl.DataFrame:
    etat = track_changes.extraire_etat_reference(lf_ref, cle)
    assert isinstance(etat, pl.LazyFrame)  # lazy, pas de collect interne
    resultat = track_changes.ajouter_dates(lf, etat, RUN_TS, cle)
    assert isinstance(resultat, pl.LazyFrame)
    return resultat.collect().sort(["uid", cle])


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_extraire_etat_reference_projete_et_marque_connu(cle):
    etat = track_changes.extraire_etat_reference(_lf_reference(cle), cle).collect()
    assert etat.columns == [
        "uid",
        cle,
        "ajoute_le",
        "modification_ajoutee_le",
        "_connu",
    ]
    assert etat.schema["ajoute_le"] == DTYPE_UTC
    assert etat.schema["modification_ajoutee_le"] == DTYPE_UTC
    assert etat.schema["_connu"] == pl.Boolean
    assert etat["_connu"].all()


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_extraire_etat_reference_migration_colonnes_absentes(cle):
    """Migration : la référence publiée n'a pas encore les colonnes de dates -> null typé."""
    etat = track_changes.extraire_etat_reference(
        _lf_reference(cle, avec_dates=False), cle
    ).collect()
    assert etat.columns == [
        "uid",
        cle,
        "ajoute_le",
        "modification_ajoutee_le",
        "_connu",
    ]
    assert etat.schema["ajoute_le"] == DTYPE_UTC
    assert etat.schema["modification_ajoutee_le"] == DTYPE_UTC
    assert etat["ajoute_le"].is_null().all()
    assert etat["modification_ajoutee_le"].is_null().all()
    assert etat["_connu"].all()  # la présence de la clé est quand même marquée


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_nouvel_uid_run_ts_partout(cle):
    """Scénario (a) : uid jamais vu -> ajoute_le = run_ts, modification_ajoutee_le = run_ts."""
    out = _calculer(cle, _lf_courant(cle, [("u3", "c9")]), _lf_reference(cle))
    attendu = pl.DataFrame(
        {
            "uid": ["u3"],
            cle: ["c9"],
            "valeur": [0],
            "ajoute_le": [RUN_TS],
            "modification_ajoutee_le": [RUN_TS],
        }
    )
    assert_frame_equal(out, attendu)
    assert out.schema["ajoute_le"] == DTYPE_UTC
    assert out.schema["modification_ajoutee_le"] == DTYPE_UTC


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_uid_connu_meme_cle_valeurs_reprises(cle):
    """Scénario (b) : uid connu, même clé -> ajoute_le et modification repris de la référence."""
    out = _calculer(
        cle,
        _lf_courant(cle, [("u1", "c1"), ("u1", "c2"), ("u2", "c1")]),
        _lf_reference(cle),
    )
    attendu = pl.DataFrame(
        {
            "uid": ["u1", "u1", "u2"],
            cle: ["c1", "c2", "c1"],
            "valeur": [0, 1, 2],
            "ajoute_le": [REF_AJOUTE_U1, REF_AJOUTE_U1, REF_AJOUTE_U2],
            "modification_ajoutee_le": [REF_MODIF_C1, REF_MODIF_C2, REF_MODIF_C1],
        }
    ).sort(["uid", cle])
    assert_frame_equal(out, attendu)


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_uid_connu_nouvelle_cle(cle):
    """Scénario (c) : uid connu, nouvelle clé -> ajoute_le repris, modification = run_ts."""
    out = _calculer(cle, _lf_courant(cle, [("u1", "c3")]), _lf_reference(cle))
    attendu = pl.DataFrame(
        {
            "uid": ["u1"],
            cle: ["c3"],
            "valeur": [0],
            "ajoute_le": [REF_AJOUTE_U1],
            "modification_ajoutee_le": [RUN_TS],
        }
    )
    assert_frame_equal(out, attendu)


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_migration_reference_sans_colonnes_dates(cle):
    """Scénario (d) : migration -> ajoute_le = run_ts partout ; modification_ajoutee_le
    = null pour les clés connues, run_ts pour les nouvelles clés."""
    out = _calculer(
        cle,
        _lf_courant(cle, [("u1", "c1"), ("u3", "c9")]),
        _lf_reference(cle, avec_dates=False),
    )
    attendu = pl.DataFrame(
        {
            "uid": ["u1", "u3"],
            cle: ["c1", "c9"],
            "valeur": [0, 1],
            "ajoute_le": [RUN_TS, RUN_TS],
            "modification_ajoutee_le": [None, RUN_TS],
        }
    ).sort(["uid", cle])
    assert_frame_equal(out, attendu)
    assert out.schema["modification_ajoutee_le"] == DTYPE_UTC


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_couples_dupliques_dans_reference_sans_multiplication(cle):
    """La référence publiée contient le même couple (uid, clé de modification)
    plusieurs fois (marchés multi-titulaires) : le left join ne doit pas
    multiplier les lignes du run courant (x2.08 constaté en décembre 2026)."""
    ref = pl.DataFrame(
        {
            "uid": ["u1", "u1", "u1"],
            cle: ["c1", "c1", "c1"],
            "ajoute_le": [REF_AJOUTE_U1, REF_AJOUTE_U1, REF_AJOUTE_U1],
            "modification_ajoutee_le": [REF_MODIF_C1, REF_MODIF_C1, REF_MODIF_C1],
        }
    ).lazy()
    out = _calculer(cle, _lf_courant(cle, [("u1", "c1"), ("u1", "c1")]), ref)
    attendu = pl.DataFrame(
        {
            "uid": ["u1", "u1"],
            cle: ["c1", "c1"],
            "valeur": [0, 1],
            "ajoute_le": [REF_AJOUTE_U1, REF_AJOUTE_U1],
            "modification_ajoutee_le": [REF_MODIF_C1, REF_MODIF_C1],
        }
    ).sort(["valeur"])
    assert_frame_equal(out.sort(["valeur"]), attendu)


@pytest.mark.parametrize("cle", CLES_MODIF)
def test_cle_de_modification_null_modification_egale_ajoute_le(cle):
    """Sans clé de modification (ex. attribution sans dateNotification), pas
    d'identité de version : modification_ajoutee_le = ajoute_le. Stable d'un run
    à l'autre pour un uid connu (valeur reprise de la référence, pas run_ts),
    run_ts pour un uid nouveau."""
    out = _calculer(
        cle,
        _lf_courant(cle, [("u1", None), ("u1", "c1"), ("u3", None)]),
        _lf_reference(cle),
    )
    attendu = pl.DataFrame(
        {
            "uid": ["u1", "u1", "u3"],
            cle: [None, "c1", None],
            "valeur": [0, 1, 2],
            "ajoute_le": [REF_AJOUTE_U1, REF_AJOUTE_U1, RUN_TS],
            "modification_ajoutee_le": [REF_AJOUTE_U1, REF_MODIF_C1, RUN_TS],
        }
    ).sort(["valeur"])
    assert_frame_equal(out.sort(["valeur"]), attendu)
