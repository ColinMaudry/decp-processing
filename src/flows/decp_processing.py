import os
import shutil

import polars as pl
from prefect import flow, task
from prefect.artifacts import create_table_artifact

from src.config import (
    BASE_DF_COLUMNS,
    DATE_NOW,
    DECP_PROCESSING_PUBLISH,
    DIST_DIR,
    LOG_LEVEL,
    MAX_PREFECT_WORKERS,
    MIN_FILESIZE,
    RESOURCE_CACHE_DIR,
    RUN_TIMESTAMP,
    SIRENE_DATA_DIR,
    SOLO_DATASETS,
    TRACKED_DATASETS,
)
from src.flows.notify import notify_exception_by_email
from src.flows.sirene_preprocess import sirene_preprocess
from src.tasks.anomaly import detect_montant_anomalies
from src.tasks.dataset_utils import list_resources
from src.tasks.enrich import (
    add_duree_restante,
    add_naf_libelle,
    add_type_marche,
    enrich_from_sirene,
    geocode_sirene,
)
from src.tasks.get import get_clean, get_population_communes
from src.tasks.output import (
    flatten_lists,
    generate_final_schema,
    sink_to_files,
    swap_dist,
)
from src.tasks.publish import publish_to_datagouv, publish_to_s3
from src.tasks.track_changes import (
    ajouter_dates,
    extraire_etat_reference,
    telecharger_reference_decp,
)
from src.tasks.transform import (
    calculate_naf_cpv_matching,
    concat_parquet_files,
    sort_columns,
    sort_modifications,
)
from src.tasks.utils import (
    full_resource_name,
    generate_stats,
    get_logger,
    print_all_config,
    remove_unused_cache,
    run_in_pool,
)


@flow(log_prints=True)
def decp_processing(enable_cache_removal: bool = True):
    logger = get_logger(level=LOG_LEVEL)

    logger.info("🚀  Début du flow decp-processing")

    print_all_config()

    # En tête de flow : la référence publiée (dernier parquet DECP connu) est
    # téléchargée avant tout traitement. Si elle est indisponible,
    # ReferenceIndisponible arrête le run ici : swap_dist n'a lieu qu'à la fin,
    # les données précédemment publiées restent donc intactes (échec précoce).
    ref_dir = DIST_DIR.parent / "decp_reference"
    logger.info(
        "Téléchargement de la référence publiée (dernier parquet DECP connu)..."
    )
    ref_path = telecharger_reference_decp(ref_dir)

    # Sans copie locale, un échec doit arrêter le traitement
    # avant les heures de téléchargement et de nettoyage des ressources.
    logger.info("Téléchargement de la population des communes...")
    get_population_communes()

    logger.info("Liste de toutes les ressources des datasets...")
    resources: list[dict] = list_resources(TRACKED_DATASETS)

    # Initialisation du tableau des artifacts de ressources
    resources_artifact = []

    # Liste des ressources en cache (checksums)
    available_parquet_files = set(os.listdir(RESOURCE_CACHE_DIR))

    # Traitement parallèle des ressources par lots pour éviter la surcharge mémoire
    batch_size = 100
    parquet_files = []

    # Filtrer les ressources à traiter : taille minimale selon le format (MIN_FILESIZE)
    resources_to_process = [
        r for r in resources if r["filesize"] > MIN_FILESIZE.get(r["format"], 180)
    ]

    for i in range(0, len(resources_to_process), batch_size):
        process_batch(
            available_parquet_files,
            batch_size,
            i,
            parquet_files,
            resources_artifact,
            resources_to_process,
        )

    # Afin d'être sûr que je ne publie pas par erreur un jeu de données de test
    decp_publish = (
        DECP_PROCESSING_PUBLISH
        and len(resources_to_process) > 5000
        and SOLO_DATASETS == []
    )

    if decp_publish:
        create_table_artifact(
            table=resources_artifact,
            key="datagouvfr-json-resources",
            description=f"Les ressources utilisées comme source ({DATE_NOW})",
        )
        del resources_artifact

    # Répertoire de travail temporaire — DIST_DIR n'est écrasé qu'à la fin,
    # pour que decp.info garde accès aux données précédentes pendant tout le traitement.
    work_dir = DIST_DIR.parent / f"{DIST_DIR.name}_wip"
    if work_dir.exists():
        shutil.rmtree(work_dir)
    os.makedirs(work_dir)

    logger.info("Concaténation des dataframes...")
    lf: pl.LazyFrame = concat_parquet_files(parquet_files, output_dir=work_dir)

    logger.info("Tri des modifications...")
    lf = sort_modifications(lf)

    # uid et modification_id sont stabilisés après sort_modifications : on peut
    # comparer à la référence publiée pour calculer ajoute_le /
    # modification_ajoutee_le (issue #205).
    logger.info(
        "Ajout des dates d'ajout et de modification (ajoute_le, modification_ajoutee_le)..."
    )
    etat = extraire_etat_reference(pl.scan_parquet(ref_path), "modification_id")
    lf = ajouter_dates(lf, etat, RUN_TIMESTAMP, "modification_id")

    logger.info("Ajout des données SIRENE...")
    # Preprocessing des données SIRENE si :
    # - le dossier n'existe pas encore (= les données n'ont pas déjà été preprocessed ce mois-ci)
    # - on est au moins le 5 du mois (pour être sûr que les données SIRENE ont été mises à jour sur data.gouv.fr)
    if not SIRENE_DATA_DIR.exists():
        sirene_preprocess()

    lf: pl.LazyFrame = enrich_from_sirene(lf)

    logger.info("Géocodage des SIRETs manquants...")
    lf, siret_latlong_path = geocode_sirene(lf)

    if decp_publish:
        publish_to_s3(file=siret_latlong_path, prefix="")

    sink_to_files(lf, work_dir / "decp", file_format="parquet")
    lf: pl.LazyFrame = pl.scan_parquet(work_dir / "decp.parquet")

    logger.info("Ajout de la colonne 'dureeRestanteMois'...")
    lf = add_duree_restante(lf)

    logger.info("Ajout du type de marché...")
    lf = add_type_marche(lf)

    logger.info("Détection des anomalies de montant...")
    lf = detect_montant_anomalies(lf)

    logger.info("Génération des probabilités NAF/CPV...")
    calculate_naf_cpv_matching(lf, output_dir=work_dir)

    logger.info("Ajout des codes et libellés NAF des titulaires...")
    lf = add_naf_libelle(lf)
    # La nomenclature NAF du titulaire est interne : on ne la publie pas
    lf = lf.drop("titulaire_activite_nomenclature", strict=False)

    logger.info("Génération de l'artefact (statistiques) sur le base df...")
    generate_stats(lf, output_dir=work_dir)

    logger.info(
        "Génération du schéma et enregistrement des DECP aux formats CSV, Parquet..."
    )
    lf: pl.LazyFrame = sort_columns(lf, BASE_DF_COLUMNS)
    generate_final_schema(lf, output_dir=work_dir)

    lf = flatten_lists(lf)
    sink_to_files(lf, work_dir / "decp")

    # Base de données SQLite dédiée aux activités du Datalab d'Anticor
    # Désactivé pour l'instant https://github.com/ColinMaudry/decp-processing/issues/124
    # make_data_tables()

    # Bascule atomique : on remplace DIST_DIR seulement maintenant que work_dir est complet
    swap_dist(work_dir, DIST_DIR)

    if decp_publish:
        logger.info("Publication sur data.gouv.fr...")
        publish_to_datagouv()

        logger.info("Publication sur S3...")
        publish_to_s3(
            file=DIST_DIR / "decp.parquet", prefix=f"decp/{DATE_NOW}/decp.parquet"
        )
    else:
        logger.info("Publication sur data.gouv.fr désactivée.")

    if enable_cache_removal:
        logger.info("Suppression des fichiers de cache inutilisés...")
        remove_unused_cache()

    logger.info("☑️  Fin du flow principal decp_processing.")


@task(retries=2, timeout_seconds=1800)
def process_batch(
    available_parquet_files,
    batch_size,
    i,
    parquet_files,
    resources_artifact,
    resources_to_process,
):
    logger = get_logger(level=LOG_LEVEL)
    batch = resources_to_process[i : i + batch_size]
    logger.info(
        f"🗃️ Traitement du lot {i // batch_size + 1} / {len(resources_to_process) // batch_size + 1}"
    )
    results = run_in_pool(
        lambda resource: get_clean(
            resource, resources_artifact, available_parquet_files
        ),
        batch,
        max_workers=MAX_PREFECT_WORKERS,
        logger=logger,
        label=full_resource_name,
    )
    for _resource, result in results:
        if result is not None:
            parquet_files.append(result)


decp_processing.on_failure(notify_exception_by_email)
sirene_preprocess.on_failure(notify_exception_by_email)
