"""Tests du téléchargement de la référence publiée et de RUN_TIMESTAMP (issue #205)."""

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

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
    monkeypatch.setattr(config, "DEAO_OPEN_DATASET_ID", "ds-ouvert")
    monkeypatch.setattr(config, "DEAO_PARQUET_RESOURCE_ID", "res-parquet")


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


def test_s3_repli_lastmodified_quand_pas_de_date_dans_la_cle(
    fake_s3, fake_datagouv, tmp_path
):
    fake_s3.objects = {
        "decp/2026-11-24/decp.parquet/decp.parquet": {
            "Body": b"avec date dans la cle",
            "LastModified": datetime(2026, 11, 24, tzinfo=UTC),
        },
        "decp/decp.parquet": {
            "Body": b"sans date, LastModified plus recent",
            "LastModified": datetime(2026, 11, 26, tzinfo=UTC),
        },
    }
    chemin = track_changes.telecharger_reference_decp(tmp_path)
    assert chemin.read_bytes() == b"sans date, LastModified plus recent"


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
    assert "/datasets/ds-ouvert/resources/res-parquet/" in fake_datagouv.appels[0]
    assert len(fake_datagouv.appels) == 2


def test_deao_ko_reference_indisponible(fake_datagouv, deao_config, tmp_path):
    with pytest.raises(track_changes.ReferenceIndisponible):
        track_changes.telecharger_reference_deao(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_deao_non_configure_reference_indisponible(
    fake_datagouv, tmp_path, monkeypatch
):
    monkeypatch.setattr(config, "DEAO_OPEN_DATASET_ID", "")
    monkeypatch.setattr(config, "DEAO_PARQUET_RESOURCE_ID", "")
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
