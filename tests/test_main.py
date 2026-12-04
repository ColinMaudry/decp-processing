import os
from datetime import datetime, timezone

import polars as pl
import pytest
from prefect.testing.utilities import prefect_test_harness

import src.flows.decp_processing as decp_module
from src.flows.decp_processing import decp_processing

UTC = timezone.utc
DTYPE_DATE_UTC = pl.Datetime("us", "UTC")

# Couple (uid, modification_id) présent dans le jeu de test (tests/data/decp_test_2019.json)
UID_CONNU = "219740222000192019-VI2022_242_45316110"
MODIF_CONNUE = 0  # modification_id de la version de base du marché
REF_AJOUTE_LE = datetime(2026, 11, 10, 8, 0, tzinfo=UTC)
REF_MODIF_AJOUTEE_LE = datetime(2026, 11, 15, 9, 0, tzinfo=UTC)


@pytest.fixture(autouse=False, scope="function")
def prefect_test_fixture(tmp_path_factory):
    os.environ["PREFECT_SERVER_EPHEMERAL_STARTUP_TIMEOUT_SECONDS"] = "90"

    with prefect_test_harness():
        yield

    # Force cleanup: try to stop any lingering Prefect server
    # (This is a workaround — Prefect doesn't expose a clean stop API in test harness)
    # Généré par Euria, la LLM d'Infomaniak.

    # Try to kill any remaining prefect server process
    # try:
    #     # This is a bit brute-force, but works if no other prefect server is running
    #     subprocess.run(
    #         ["pkill", "-f", "prefect server start"],
    #         stdout=subprocess.DEVNULL,
    #         stderr=subprocess.DEVNULL,
    #     )
    #     time.sleep(0.5)  # Give time to terminate
    # except Exception:
    #     pass


@pytest.fixture
def fausse_reference(monkeypatch, tmp_path):
    """Remplace le téléchargement de la référence publiée par un petit parquet local
    (aucun accès réseau) : un couple (uid, modification_id) connu du jeu de test +
    un couple inconnu, pour exercer les deux cas (reprise depuis la référence /
    timestamp du run)."""
    ref = pl.DataFrame(
        {
            "uid": [UID_CONNU, "uid_inconnu"],
            # même dtype que modification_id en sortie de sort_modifications
            "modification_id": pl.Series([MODIF_CONNUE, 0], dtype=pl.Int16),
            "ajoute_le": [REF_AJOUTE_LE, datetime(2026, 11, 11, 8, 0, tzinfo=UTC)],
            "modification_ajoutee_le": [REF_MODIF_AJOUTEE_LE, None],
        }
    )
    chemin = tmp_path / "reference" / "decp.parquet"
    chemin.parent.mkdir(parents=True)
    ref.write_parquet(chemin)
    # Le flow importe telecharger_reference_decp directement : on le patche là où
    # il est cherché (src.flows.decp_processing).
    monkeypatch.setattr(
        decp_module, "telecharger_reference_decp", lambda dest_dir: chemin
    )
    return chemin


def test_decp_processing(prefect_test_fixture, fausse_reference):
    decp_processing()

    from src.config import DIST_DIR

    lf_out = pl.scan_parquet(DIST_DIR / "decp.parquet")
    schema = lf_out.collect_schema()
    cols = schema.names()
    assert "montant_rationalise" in cols
    assert "montant_anomalie" in cols
    assert "montant_anomalie_raisons" in cols
    # issue #205 : ajoute_le / modification_ajoutee_le publiés en Datetime("us", UTC)
    assert "ajoute_le" in cols
    assert "modification_ajoutee_le" in cols
    assert schema["ajoute_le"] == DTYPE_DATE_UTC
    assert schema["modification_ajoutee_le"] == DTYPE_DATE_UTC

    # Les deux cas sont exercés : couple connu -> dates reprises de la référence,
    # couples inconnus -> timestamp du run (jamais null ici, la référence a les colonnes)
    df = lf_out.select(
        "uid", "modification_id", "ajoute_le", "modification_ajoutee_le"
    ).collect()
    assert df["ajoute_le"].null_count() == 0
    assert df["modification_ajoutee_le"].null_count() == 0
    connus = df.filter(
        (pl.col("uid") == UID_CONNU) & (pl.col("modification_id") == MODIF_CONNUE)
    )
    assert not connus.is_empty()
    assert (connus["ajoute_le"] == REF_AJOUTE_LE).all()
    assert (connus["modification_ajoutee_le"] == REF_MODIF_AJOUTEE_LE).all()
