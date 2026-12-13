from datetime import date
from pathlib import Path
from urllib.parse import parse_qs

import httpx
import pytest

from src.tasks.scrap.deao.aws.client import (
    ESSAIS_PAGE,
    PROCEDURES,
    ClientAws,
    ResultatRecherche,
    SiteIndisponible,
    filtre_parution,
    url_rc_plateforme,
)
from src.tasks.scrap.deao.aws.parse import numeros_avis
from src.tasks.scrap.deao.limiteur import Limiteur

DOSSIER = Path(__file__).parent / "data" / "aws"
BASE = "https://www.marches-publics.info"
PANNEAUX = {"t": "1", "s": "2", "f": "3"}


def lire(nom: str) -> str:
    return (DOSSIER / nom).read_text(encoding="utf-8")


def bloc(numero: int, avec_idm: bool = True) -> str:
    lien_idm = (
        f'<a href="/mpiaws/index.cfm?fuseaction=dce.dRC&IDM={numero + 5000}">RC</a>'
        if avec_idm
        else ""
    )
    return f"""<div class="container-fluid" id="entity">
    Publié le 10/11/26 Date limite : le 02/12/26 à 12h00
    <h2 class="h2-avis">ACHETEUR {numero} (13001)</h2>
    <div id='titre_box'>Objet {numero}</div>
    <a href="/Annonces/MPI-pub-{numero}.htm">avis</a>{lien_idm}</div>"""


def liste(badges: dict[str, int] | None = None, **blocs: list[str]) -> str:
    """Page de résultats synthétique : `s=[blocs]` met les blocs dans l'onglet services."""
    badges = badges or {}
    pied = "".join(
        f'<div class="tab-pane" id="{PANNEAUX[o]}">{"".join(b)}</div>'
        for o, b in blocs.items()
    )
    entete = "".join(
        f'<span class="badge" id="badge_{nom}">{badges.get(o, len(blocs.get(o, [])))}</span>'
        for o, nom in (("t", "travaux"), ("s", "services"), ("f", "fournitures"))
    )
    return f"<html><body>{entete}{pied}</body></html>"


def trop_large(n: int) -> str:
    """Réponse « Votre recherche trouve n résultats » (sans badge)."""
    return lire("liste_trop_large.html").replace("4093", str(n))


FORMULAIRE = (
    '<html><body><select name="IDR"><option value="X">Toutes</option>'
    '<option value="13">13</option></select></body></html>'
)


class FauxSite:
    """Faux site : POST selon (IDR, IDN, IDP), pagination GET selon (onglet, n°)."""

    def __init__(self, formulaire: str = FORMULAIRE):
        self.formulaire = formulaire
        self.postes: dict[tuple[str, str, str], list[str]] = {}
        self.pages: dict[tuple[str, int], str] = {}
        self.requetes: list[tuple[str, str]] = []
        self.corps: list[dict[str, str]] = []

    def poster(self, idr: str, idn: str = "X", idp: str = "X", *html: str):
        self.postes[(idr, idn, idp)] = list(html)

    def __call__(self, requete: httpx.Request) -> httpx.Response:
        url = str(requete.url)
        self.requetes.append((requete.method, url))
        if requete.method == "GET" and requete.url.path == "/Annonces/rechercher":
            return httpx.Response(200, text=self.formulaire)
        if requete.method == "POST":
            champs = {k: v[0] for k, v in parse_qs(requete.content.decode()).items()}
            self.corps.append(champs)
            cle = (champs["IDR"], champs["IDN"], champs["IDP"])
            reponses = self.postes.get(cle)
            if not reponses:
                return httpx.Response(200, text=liste())
            html = reponses.pop(0) if len(reponses) > 1 else reponses[0]
            return httpx.Response(200, text=html)
        if requete.url.path == "/Annonces/lister":
            (cle, numero), *_ = [
                (k, int(v[0])) for k, v in parse_qs(requete.url.query.decode()).items()
            ]
            page = self.pages.get((cle.removeprefix("pager_"), numero))
            if page is None:
                return httpx.Response(404, text="introuvable")
            return httpx.Response(200, text=page)
        if requete.url.path.startswith("/Annonces/MPI-pub-"):
            return httpx.Response(200, text="<html>avis</html>")
        return httpx.Response(404)

    def client(self) -> ClientAws:
        return ClientAws(
            BASE,
            http=httpx.Client(
                transport=httpx.MockTransport(self), follow_redirects=True
            ),
            limiteur=Limiteur(0),
        )


def test_decoupage_recursif():
    site = FauxSite(lire("rechercher.html"))
    site.poster("X", "X", "X", lire("liste_trop_large.html"))
    site.poster("13", "X", "X", trop_large(67))
    page1 = lire("liste_13_S_p1.html")
    site.poster("13", "S", "X", page1)
    numeros_p1 = numeros_avis(page1, "s")
    assert len(numeros_p1) == 10
    # pages 2 à 7 : 57 autres avis, 10 par page
    suivants = iter(range(9000, 9057))
    for n in range(2, 8):
        site.pages[("s", n)] = liste(
            s=[bloc(next(suivants)) for _ in range(10 if n < 7 else 7)]
        )
    resultat = site.client().rechercher()

    natures = [c["IDN"] for c in site.corps if c["IDR"] == "13"]
    assert natures == ["X", "T", "S", "F"]
    assert all(c["IDP"] == "X" for c in site.corps)
    assert len(resultat.avis) == 67
    assert resultat.total_avant == resultat.total_apres == 4093
    assert resultat.segments_en_erreur == []


def test_pagination_onglet():
    site = FauxSite()
    site.poster("X", "X", "X", liste(s=[bloc(n) for n in range(12)]))
    site.poster("13", "X", "X", liste({"s": 12}, s=[bloc(n) for n in range(10)]))
    site.pages[("s", 2)] = liste(s=[bloc(10), bloc(11)])
    resultat = site.client().rechercher()
    assert ("GET", f"{BASE}/Annonces/lister?pager_s=2") in site.requetes
    assert len(resultat.avis) == 12
    assert resultat.segments_en_erreur == []
    assert resultat.complete


@pytest.mark.parametrize(
    "page2",
    [None, liste({"s": 12}), lire("rechercher.html")],
    ids=["404", "vide", "formulaire"],
)
def test_onglet_incomplet_segment_en_erreur(page2):
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 12}, s=[bloc(n) for n in range(10)]))
    site.poster("13", "X", "X", liste({"s": 12}, s=[bloc(n) for n in range(10)]))
    site.poster("13", "S", "X", liste({"s": 12}, s=[bloc(n) for n in range(10)]))
    for code in PROCEDURES:
        site.poster("13", "S", code, liste({"s": 12}, s=[bloc(n) for n in range(10)]))
    if page2 is not None:
        site.pages[("s", 2)] = page2
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == [f"13/S/{code}" for code in PROCEDURES]
    assert not resultat.complete
    assert len(resultat.avis) == 10
    # nouvel essai avant le découpage : le segment département est posté deux fois
    assert [c["IDN"] for c in site.corps if c["IDR"] == "13"].count("X") == 2


def test_decoupage_par_procedure_rattrape_les_pages_manquantes():
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 12}))
    dix = liste({"s": 12}, s=[bloc(n) for n in range(10)])
    site.poster("13", "X", "X", dix)
    site.poster("13", "S", "X", dix)
    site.poster("13", "S", "PA", liste(s=[bloc(10), bloc(11)]))
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == []
    assert len(resultat.avis) == 12
    assert resultat.complete


def test_avis_hors_plateforme_comptes_pour_la_completude():
    site = FauxSite()
    page = liste(s=[bloc(1), bloc(2, avec_idm=False), bloc(3), bloc(4, avec_idm=False)])
    site.poster("X", "X", "X", page)
    site.poster("13", "X", "X", page)
    resultat = site.client().rechercher()
    assert [a.numero_avis for a in resultat.avis] == ["1", "3"]
    assert resultat.hors_plateforme == 2
    assert resultat.complete


def test_avis_dans_deux_departements():
    site = FauxSite(
        FORMULAIRE.replace(
            '<option value="13">13</option>',
            '<option value="25">25</option><option value="90">90</option>',
        )
    )
    page = liste(s=[bloc(1), bloc(2), bloc(3)])
    for cle in ("X", "25", "90"):
        site.poster(cle, "X", "X", page)
    resultat = site.client().rechercher()
    assert len(resultat.avis) == 3 and resultat.hors_plateforme == 0
    assert resultat.complete


def test_completude_part_minimale():
    def resultat(lus: int, erreurs: list[str] | None = None) -> ResultatRecherche:
        return ResultatRecherche(
            avis=[object()] * lus,  # type: ignore[list-item]
            total_avant=100,
            total_apres=103,
            segments_en_erreur=erreurs or [],
        )

    assert resultat(95).complete
    assert resultat(90).complete and resultat(103).complete
    assert not resultat(85).complete
    assert not resultat(100, ["13/S/PA"]).complete
    assert ResultatRecherche([object()] * 95, 100, 103, hors_plateforme=0).complete
    assert ResultatRecherche([object()] * 80, 100, 103, hors_plateforme=15).complete
    assert not ResultatRecherche([], None, 3).complete
    assert not ResultatRecherche([], 0, 0, ["13/S/PA"]).complete


def test_departement_00_interroge():
    site = FauxSite()
    site.poster("00", "X", "X", liste(s=[bloc(1), bloc(2)]))
    site.poster("X", "X", "X", liste({"s": 2}))
    resultat = site.client().rechercher()
    assert any(c["IDR"] == "00" for c in site.corps)
    assert len(resultat.avis) == 2 and resultat.complete


def test_aucune_requete_dce():
    site = FauxSite(lire("rechercher.html"))
    site.poster("X", "X", "X", lire("liste_25.html"))
    site.poster("25", "X", "X", lire("liste_25.html"))
    client = site.client()
    client.rechercher()
    client.page_avis("/Annonces/MPI-pub-2026314252.htm")
    urls = [u for _, u in site.requetes] + [str(c) for c in site.corps]
    assert urls
    assert not [
        u for u in urls if "dematEnt" in u or "avertissement" in u or "type=DCE" in u
    ]


def test_telecharger_rc(tmp_path):
    envoyes = []

    def handler(requete: httpx.Request) -> httpx.Response:
        envoyes.append(str(requete.url))
        return httpx.Response(
            200, content=b"%PDF-1.4 rc", headers={"content-type": "application/pdf"}
        )

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(handler)),
        limiteur=Limiteur(0),
    )
    chemin = client.telecharger_rc("1902107", tmp_path)
    assert chemin == tmp_path / "1902107.pdf" and chemin.read_bytes() == b"%PDF-1.4 rc"
    assert envoyes == [url_rc_plateforme(BASE, "1902107")]
    assert url_rc_plateforme(BASE, "1902107").endswith("dce.dRC&IDM=1902107")


def test_telecharger_rc_html_leve(tmp_path):
    def handler(requete: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text="<html>captcha</html>",
            headers={"content-type": "text/html; charset=utf-8"},
        )

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(handler)),
        limiteur=Limiteur(0),
    )
    with pytest.raises(ValueError, match="HTML"):
        client.telecharger_rc("1902107", tmp_path)


def test_page_avis():
    def handler(requete: httpx.Request) -> httpx.Response:
        assert requete.url.path == "/Annonces/MPI-pub-1.htm"
        return httpx.Response(200, text="<html>avis</html>")

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(handler)),
        limiteur=Limiteur(0),
    )
    assert client.page_avis("/Annonces/MPI-pub-1.htm") == "<html>avis</html>"


def test_post_sans_badge_n_est_pas_zero_resultat():
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 12}))
    # le POST du département renvoie le formulaire (aucun badge), deux fois
    site.poster("13", "X", "X", lire("rechercher.html"))
    site.poster("13", "S", "X", lire("rechercher.html"))
    for code in PROCEDURES:
        site.poster("13", "S", code, lire("rechercher.html"))
    resultat = site.client().rechercher()
    assert not resultat.complete
    assert resultat.segments_en_erreur == [f"13/S/{code}" for code in PROCEDURES]


def test_nouveau_post_sans_badge_ne_fait_pas_oublier_le_badge():
    site = FauxSite()
    dix = liste({"s": 12}, s=[bloc(n) for n in range(10)])
    site.poster("X", "X", "X", liste({"s": 12}))
    site.poster("13", "X", "X", dix, lire("rechercher.html"))
    site.poster("13", "S", "X", lire("rechercher.html"))
    for code in PROCEDURES:
        site.poster("13", "S", code, lire("rechercher.html"))
    resultat = site.client().rechercher()
    assert not resultat.complete
    assert resultat.segments_en_erreur


def test_decoupage_sans_couverture_du_badge_note_le_parent():
    site = FauxSite()
    dix = liste({"s": 12}, s=[bloc(n) for n in range(10)])
    site.poster("X", "X", "X", liste({"s": 12}))
    site.poster("13", "X", "X", dix)
    site.poster("13", "S", "X", dix)  # page 2 manquante, procédures toutes vides
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == ["13/S"]
    assert not resultat.complete


def test_procedures_sans_resultat_ne_sont_pas_des_erreurs():
    vide = lire("aucun_resultat.html")
    site = FauxSite()
    dix = liste({"s": 12}, s=[bloc(n) for n in range(10)])
    site.poster("X", "X", "X", liste({"s": 12}))
    site.poster("13", "X", "X", dix)
    site.poster("13", "S", "X", dix)  # page 2 manquante : découpage par procédure
    for code in PROCEDURES:
        site.poster("13", "S", code, vide)
    site.poster("13", "S", "PA", liste(s=[bloc(n) for n in range(12)]))
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == []
    assert len(resultat.avis) == 12
    assert resultat.complete
    # aucune procédure vide n'est postée deux fois
    postes = [c["IDP"] for c in site.corps if c["IDN"] == "S"]
    assert postes.count("AOE") == 1


def test_nature_sans_resultat_non_reposte():
    vide = lire("aucun_resultat.html")
    site = FauxSite()
    site.poster("X", "X", "X", liste({"t": 3}))
    site.poster("13", "X", "X", trop_large(3))
    site.poster("13", "T", "X", liste(t=[bloc(1), bloc(2), bloc(3)]))
    site.poster("13", "S", "X", vide)
    site.poster("13", "F", "X", vide)
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == []
    assert [c["IDN"] for c in site.corps if c["IDR"] == "13"] == ["X", "T", "S", "F"]
    assert resultat.complete


def test_page_relue_jusqu_a_reussir():
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 12}))
    site.poster("13", "X", "X", liste({"s": 12}, s=[bloc(n) for n in range(10)]))
    reel = liste(s=[bloc(10), bloc(11)])
    reponses = iter([lire("rechercher.html"), lire("rechercher.html"), reel])
    original = site.__call__

    def appel(requete):
        if requete.url.path == "/Annonces/lister" and requete.method == "GET":
            site.pages[("s", 2)] = next(reponses)
        return original(requete)

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(appel)),
        limiteur=Limiteur(0),
    )
    resultat = client.rechercher()
    url = f"{BASE}/Annonces/lister?pager_s=2"
    assert [u for _, u in site.requetes].count(url) == 3
    assert len(resultat.avis) == 12 and resultat.segments_en_erreur == []
    assert resultat.complete


def test_page_toujours_absente_essayee_8_fois():
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 12}))
    dix = liste({"s": 12}, s=[bloc(n) for n in range(10)])
    site.poster("13", "X", "X", dix)
    site.poster("13", "S", "X", dix)
    for code in PROCEDURES:
        site.poster("13", "S", code, dix)
    resultat = site.client().rechercher()
    url = f"{BASE}/Annonces/lister?pager_s=2"
    urls = [u for _, u in site.requetes]
    # premier segment : 8 essais puis nouveau POST, 8 essais de nouveau
    assert urls[: urls.index(url) + 1].count(url) == 1
    assert urls.count(url) % ESSAIS_PAGE == 0 and urls.count(url) >= 2 * ESSAIS_PAGE
    assert not resultat.complete and resultat.segments_en_erreur


def test_segment_avec_blocs_dl_pub_complet():
    site = FauxSite()
    page = lire("liste_07_T_PA_dl.html")
    site.poster("X", "X", "X", page)
    site.poster("13", "X", "X", page)
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == []
    assert [a.idm for a in resultat.avis] == ["1890637", "1895722"]
    assert resultat.hors_plateforme == 2
    assert resultat.complete


def test_decoupage_trop_large_enfants_incomplets_parent_en_erreur():
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 28}))
    site.poster("13", "X", "X", trop_large(30))
    # les natures ne couvrent que 28 des 30 avis annoncés, sans erreur propre
    site.poster("13", "T", "X", liste(t=[bloc(n) for n in range(8)]))
    site.poster("13", "S", "X", liste(s=[bloc(n) for n in range(8, 18)]))
    site.poster("13", "F", "X", liste(f=[bloc(n) for n in range(18, 28)]))
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == ["13"]
    assert len(resultat.avis) == 28
    assert not resultat.complete


def test_decoupage_trop_large_nature_enfants_incomplets():
    vide = lire("aucun_resultat.html")
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 5}))
    site.poster("13", "X", "X", trop_large(30))
    site.poster("13", "T", "X", vide)
    site.poster("13", "F", "X", vide)
    site.poster("13", "S", "X", trop_large(6))
    for code in PROCEDURES:
        site.poster("13", "S", code, vide)
    site.poster("13", "S", "PA", liste(s=[bloc(n) for n in range(5)]))
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == ["13/S", "13"]
    assert not resultat.complete


def test_departement_en_echec_puis_enfants_sans_reference():
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 3}))
    # POST du département en échec deux fois : pas de N, comportement inchangé
    site.poster("13", "X", "X", lire("rechercher.html"))
    site.poster("13", "S", "X", liste(s=[bloc(1), bloc(2), bloc(3)]))
    resultat = site.client().rechercher()
    assert resultat.segments_en_erreur == []
    assert resultat.complete


@pytest.fixture
def sans_attente(monkeypatch):
    for fn in (ClientAws._requete_essais, ClientAws._telecharger):
        monkeypatch.setattr(fn.retry, "sleep", lambda _: None)


class SiteEnPanne(FauxSite):
    """Formulaire servi, puis 503 sur toute requête."""

    def __call__(self, requete: httpx.Request) -> httpx.Response:
        if requete.method == "GET" and requete.url.path == "/Annonces/rechercher":
            return super().__call__(requete)
        self.requetes.append((requete.method, str(requete.url)))
        return httpx.Response(503, text="indisponible")


def test_site_en_panne_interrompt_la_recherche(sans_attente):
    site = SiteEnPanne()
    with pytest.raises(SiteIndisponible):
        site.client().rechercher()
    assert len(site.requetes) <= 60


def test_site_indisponible_plus_aucune_requete(sans_attente):
    site = SiteEnPanne()
    client = site.client()
    with pytest.raises(SiteIndisponible):
        client.rechercher()
    nb = len(site.requetes)
    with pytest.raises(SiteIndisponible):
        client.page_avis("/Annonces/MPI-pub-1.htm")
    assert len(site.requetes) == nb


def test_page_503_pas_relue_8_fois(sans_attente):
    site = FauxSite()
    site.poster("X", "X", "X", liste({"s": 12}))
    dix = liste({"s": 12}, s=[bloc(n) for n in range(10)])
    site.poster("13", "X", "X", dix)
    site.poster("13", "S", "X", liste({"s": 12}, s=[bloc(n) for n in range(12)]))
    original = site.__call__

    def appel(requete):
        if requete.method == "GET" and "pager_s=2" in str(requete.url):
            site.requetes.append((requete.method, str(requete.url)))
            return httpx.Response(503, text="indisponible")
        return original(requete)

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(appel)),
        limiteur=Limiteur(0),
    )
    resultat = client.rechercher()
    urls = [u for _, u in site.requetes]
    url = f"{BASE}/Annonces/lister?pager_s=2"
    debut = urls.index(url)
    suivant_post = next(
        i for i, (m, _) in enumerate(site.requetes) if i > debut and m == "POST"
    )
    # une seule lecture de la page (5 essais tenacity), pas ESSAIS_PAGE × 5
    assert urls[debut:suivant_post].count(url) == 5 < ESSAIS_PAGE
    assert resultat.complete and len(resultat.avis) == 12


def test_reponse_404_remet_le_compteur_a_zero(sans_attente):
    reponses = iter([503] * 5 * 5 + [404] + [503] * 5 * 5 + [200])

    def handler(requete: httpx.Request) -> httpx.Response:
        return httpx.Response(next(reponses), text="<html>avis</html>")

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(handler)),
        limiteur=Limiteur(0),
    )
    for attendu in [503] * 5 + [404] + [503] * 5:
        with pytest.raises(httpx.HTTPStatusError) as exc:
            client.page_avis("/Annonces/MPI-pub-1.htm")
        assert exc.value.response.status_code == attendu
    assert client.page_avis("/Annonces/MPI-pub-1.htm") == "<html>avis</html>"
    assert client.echecs_reseau == 0


@pytest.mark.parametrize(
    "chemin",
    [
        "/mpiaws/index.cfm?fuseaction=dematEnt.login&type=DCE&IDM=1",
        "/mpiaws/index.cfm?fuseaction=DEMATENT.login",
        "/avertissement.cfm",
        "/x?Type=dce",
    ],
)
def test_url_dce_refusee_sans_requete(chemin):
    envoyes = []

    def handler(requete: httpx.Request) -> httpx.Response:
        envoyes.append(requete)
        return httpx.Response(200, text="ok")

    client = ClientAws(
        BASE,
        http=httpx.Client(transport=httpx.MockTransport(handler)),
        limiteur=Limiteur(0),
    )
    with pytest.raises(ValueError, match="DCE"):
        client.page_avis(chemin)
    assert envoyes == []


@pytest.mark.parametrize(
    "debut, aujourdhui, attendu",
    [
        (None, date(2026, 12, 13), ("", None)),
        # week : 7 jours avant
        (date(2026, 12, 6), date(2026, 12, 13), (" < 8", date(2026, 12, 7))),
        # month en début de mois (1er il y a moins de 8 jours)
        (date(2026, 12, 1), date(2026, 12, 5), (" < 8", date(2026, 11, 29))),
        # month à la mi-mois
        (date(2026, 12, 1), date(2026, 12, 13), (" < 30", date(2026, 11, 15))),
        # month le 31 : « 30 derniers jours » ne couvre pas le 1er
        (date(2026, 12, 1), date(2026, 12, 31), ("", None)),
    ],
)
def test_filtre_parution(debut, aujourdhui, attendu):
    assert filtre_parution(debut, aujourdhui) == attendu


def test_recherche_filtree_sur_la_date_de_parution():
    site = FauxSite()
    site.poster("13", "X", "X", liste(s=[bloc(1)]))
    site.client().rechercher(" < 8")
    assert site.corps and {c["dateParution"] for c in site.corps} == {" < 8"}
