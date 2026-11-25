import json

import polars as pl
import pytest

from src.tasks.deao.schema import (
    AVIS_LOT_SCHEMA,
    PUBLISHED_FIELDS,
    conform_avis,
    empty_avis_frame,
    open_schema,
    published_schema,
    write_table_schema,
)


def test_ordre_des_colonnes_publiees():
    noms = [f.name for f in PUBLISHED_FIELDS]
    assert len(noms) == 49
    assert noms[:6] == [
        "uid",
        "referenceAcheteur",
        "acheteur_id",
        "acheteur_id_source",
        "acheteur_nom",
        "acheteur_codePostal",
    ]
    assert noms[30:33] == ["statut", "rectifie", "infosRectificatifs"]
    assert noms[-4:] == [
        "sourceDataset",
        "sourceFile",
        "ajoute_le",
        "modification_ajoutee_le",
    ]
    assert list(published_schema()) == noms


def test_conform_avis_complete_et_caste():
    df = conform_avis(pl.DataFrame({"idAvis": ["26-1"], "dureeMois": [3]}))
    assert list(df.schema) == list(AVIS_LOT_SCHEMA)
    assert df.schema["dureeMois"] == pl.Int64 and df["objet"][0] is None


def test_conform_avis_refuse_colonne_inconnue():
    with pytest.raises(ValueError):
        conform_avis(pl.DataFrame({"inconnue": [1]}))


def test_empty_avis_frame():
    df = empty_avis_frame()
    assert df.height == 0 and dict(df.schema) == AVIS_LOT_SCHEMA


def test_write_table_schema(tmp_path):
    data = json.loads(write_table_schema(tmp_path / "schema.json").read_text())
    assert len(data["fields"]) == 47
    statut = next(f for f in data["fields"] if f["name"] == "statut")
    assert statut["enum"] == ["ouvert", "clos", "annule", "pre-information"]
    assert (
        next(f for f in data["fields"] if f["name"] == "dateLimiteReponse")["type"]
        == "datetime"
    )
    assert (
        next(f for f in data["fields"] if f["name"] == "techniques")["type"] == "array"
    )


def test_descriptions_mentionnent_les_deux_sources():
    champs = {f.name: f for f in PUBLISHED_FIELDS}
    for nom in ("urlAvis", "id", "idDernierAvis", "avisLies"):
        texte = champs[nom].description
        assert "boamp" in texte.lower() and "joue" in texte.lower(), nom
    assert "ted.europa.eu" in champs["urlAvis"].description
    assert "boamp.fr" in champs["urlAvis"].description
    for nom in ("uid", "sourceFile", "sourceDataset"):
        assert "joue" in champs[nom].description.lower(), nom


def _champs(chemin):
    with open(chemin, encoding="utf-8") as f:
        return json.load(f)["fields"]


def test_reference_au_format_du_schema_decp():
    from src.config import REFERENCE_DIR

    cles_decp = {
        c for champ in _champs(REFERENCE_DIR / "schema_base.json") for c in champ
    } | {"closed_only"}
    for champ in _champs(REFERENCE_DIR / "schema_deao.json"):
        assert set(champ) <= cles_decp, champ["name"]
        assert {"type", "name", "title", "description", "short_title"} <= set(champ)


def test_colonnes_homonymes_meme_titre_court_que_decp():
    from src.config import REFERENCE_DIR

    decp = {c["name"]: c for c in _champs(REFERENCE_DIR / "schema_base.json")}
    for champ in _champs(REFERENCE_DIR / "schema_deao.json"):
        # `id` : identifiant de l'appel d'offres, sans rapport avec l'id interne DECP
        if champ["name"] in decp and champ["name"] != "id":
            assert champ["short_title"] == decp[champ["name"]]["short_title"], champ[
                "name"
            ]


def test_types_polars_deduits_de_la_reference():
    types = published_schema()
    assert types["dateLimiteReponse"] == pl.Datetime("us", "Europe/Paris")
    assert types["techniques"] == pl.List(pl.String)
    assert types["dureeMois"] == pl.Int64
    assert types["montantEstime"] == pl.Float64
    assert types["datePublicationInitiale"] == pl.Date
    assert types["rectifie"] == pl.Boolean


def test_schema_publie_identique_a_la_reference(tmp_path):
    from src.config import REFERENCE_DIR

    publie = _champs(write_table_schema(tmp_path / "schema.json"))
    assert publie == [
        c
        for c in _champs(REFERENCE_DIR / "schema_deao.json")
        if not c.get("closed_only")
    ]


def test_id_remplace_id_avis_initial():
    schema = published_schema()
    assert "id" in schema and "idAvisInitial" not in schema
    champ = next(f for f in PUBLISHED_FIELDS if f.name == "id")
    assert champ.title == "Identifiant appel d'offres"
    assert champ.short_title == "Identifiant AO"


def test_champs_propres_au_dataset_b():
    assert {"urlDce", "urlReglementConsultation", "acheteur_codePostal"} <= set(
        published_schema()
    )
    ouvert = open_schema()
    assert "urlDce" not in ouvert and "urlReglementConsultation" not in ouvert
    assert "acheteur_codePostal" in ouvert


def test_table_schema_sans_champs_fermes(tmp_path):
    noms = [
        f["name"]
        for f in json.loads(write_table_schema(tmp_path / "s.json").read_text())[
            "fields"
        ]
    ]
    assert "urlDce" not in noms and "id" in noms


def test_statut_decrit_annulation_plateforme():
    statut = next(f for f in PUBLISHED_FIELDS if f.name == "statut")
    assert "plateforme" in statut.description


def test_nouvelles_colonnes_publiees():
    from src.tasks.deao.schema import open_schema, published_schema

    s, o = published_schema(), open_schema()
    for c in (
        "considerationsSociales",
        "considerationsEnvironnementales",
        "marcheReserve",
        "groupementCommandes",
    ):
        assert s[c] == pl.Boolean and c in o
    assert s["variantes"] == pl.String and "variantes" in o


def test_dates_entree_modification_publiees_en_utc(tmp_path):
    """`ajoute_le` / `modification_ajoutee_le` (issue #205) : type `datetime-utc`
    du schéma de référence = Datetime(us, UTC) côté polars, présentes dans le
    schéma publié comme dans l'Open Data (pas `closed_only`), en fin de schéma."""
    s, o = published_schema(), open_schema()
    for c in ("ajoute_le", "modification_ajoutee_le"):
        assert s[c] == pl.Datetime("us", "UTC"), c
        assert o[c] == pl.Datetime("us", "UTC"), c
    assert [f.name for f in PUBLISHED_FIELDS][-2:] == [
        "ajoute_le",
        "modification_ajoutee_le",
    ]
    # aussi présentes dans le Table Schema Open Data écrit (non closed_only)
    champs_ouverts = json.loads(write_table_schema(tmp_path / "s.json").read_text())[
        "fields"
    ]
    assert [f["name"] for f in champs_ouverts][-2:] == [
        "ajoute_le",
        "modification_ajoutee_le",
    ]
    types = {f["name"]: f["type"] for f in champs_ouverts}
    assert types["ajoute_le"] == "datetime-utc"
    assert types["modification_ajoutee_le"] == "datetime-utc"
