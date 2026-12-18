"""Couche d'accès à Scaleway : création et destruction de l'instance éphémère.

Aucune logique Prefect ici. Le user-data n'est jamais journalisé.
"""

import time
from dataclasses import dataclass
from datetime import datetime, timezone

from scaleway import Client
from scaleway.block.v1alpha1 import BlockV1Alpha1API
from scaleway.instance.v1 import Server, ServerAction, VolumeServerTemplate
from scaleway.instance.v1.custom_api import InstanceUtilsV1API
from scaleway_core.api import ScalewayException

TAILLE_VOLUME_BOOT = 40_000_000_000  # octets


@dataclass(frozen=True)
class Instance:
    id: str
    ip: str | None
    tags: list[str]
    created_at: datetime  # UTC, timezone-aware


def _utc(d: datetime) -> datetime:
    return (
        d.replace(tzinfo=timezone.utc)
        if d.tzinfo is None
        else d.astimezone(timezone.utc)
    )


def _instance(server: Server) -> Instance:
    ip = None
    if server.public_ip is not None:
        ip = server.public_ip.address
    elif server.public_ips:
        ip = server.public_ips[0].address
    return Instance(
        id=server.id,
        ip=ip,
        tags=list(server.tags or []),
        created_at=_utc(server.creation_date),
    )


class ScalewayProvider:
    def __init__(self, instance_api=None, block_api=None, zone=None):
        if instance_api is None or block_api is None:
            client = Client.from_config_file_and_env()
            instance_api = instance_api or InstanceUtilsV1API(client)
            block_api = block_api or BlockV1Alpha1API(client)
            zone = zone or client.default_zone
        self.instance_api = instance_api
        self.block_api = block_api
        self.zone = zone

    def __repr__(self) -> str:
        return f"ScalewayProvider(zone={self.zone!r})"

    def _attendre(self, server_id: str, etat_attendu: str = "running") -> Server:
        """Attend l'état stable `etat_attendu` ; surchargeable pour les tests."""
        server = self.instance_api.wait_instance_server(
            server_id=server_id, zone=self.zone
        ).server
        if server.state != etat_attendu:
            raise RuntimeError(
                f"L'instance {server.id} n'a pas atteint l'état {etat_attendu} "
                f"(état : {server.state})"
            )
        return server

    def create_instance(
        self,
        *,
        name: str,
        instance_type: str,
        data_volume_id: str | None,
        user_data: str,
        tags: list[str],
    ) -> Instance:
        api = self.instance_api
        volumes: dict[str, VolumeServerTemplate] = {
            # Volume boot : template minimal exigé par l'API (le CLI
            # Scaleway envoie pareil) — `boot` et `name` en plus déclenchent
            # « cannot create a raw SBS volume ». Le label debian_bookworm
            # résout vers une image à root volume SBS.
            "0": VolumeServerTemplate(
                volume_type="sbs_volume",
                size=TAILLE_VOLUME_BOOT,
                # boot=False par défaut dans le SDK : il faut None pour
                # l'exclure du payload.
                boot=None,
            ),
        }
        if data_volume_id is not None:
            # Volume de données existant : id seul. `size` doit être None
            # explicitement (le SDK met 0 par défaut et l'API refuse
            # « id » et « size » sur un même volume).
            volumes["1"] = VolumeServerTemplate(
                id=data_volume_id, volume_type="sbs_volume", size=None
            )
        server = api.create_server(
            zone=self.zone,
            commercial_type=instance_type,
            name=name,
            dynamic_ip_required=True,
            image="debian_bookworm",
            volumes=volumes,
            tags=tags,
        ).server
        api.set_server_user_data(
            server_id=server.id,
            key="cloud-init",
            content=user_data.encode("utf-8"),
            zone=self.zone,
        )
        api.server_action(
            server_id=server.id, zone=self.zone, action=ServerAction.POWERON
        )
        self._attendre(server.id)
        # L'IP dynamique n'est connue qu'après démarrage.
        server = api.get_server(server_id=server.id, zone=self.zone).server
        return _instance(server)

    def delete_instance(self, instance_id: str, data_volume_id: str | None) -> None:
        """Détruit l'instance ; idempotent sur l'état du serveur.

        POWEROFF n'est envoyé que sur un serveur `running` : l'API le refuse
        sur un serveur déjà `stopped` (échec de destruction précédent, arrêt
        manuel), ce qui bloquerait les runs suivants. Le volume de données
        n'est détaché qu'une fois l'état `stopped` confirmé, et seulement
        s'il y en a un (`data_volume_id` None = instance sans volume).

        La destruction passe par `delete_server` (DELETE) : l'action
        `terminate` est refusée par l'API sur un serveur `stopped`
        (« invalid state 'stopped' for the action 'terminate' »).
        """
        api = self.instance_api
        server = api.get_server(server_id=instance_id, zone=self.zone).server
        boot = server.volumes.get("0")
        boot_id = boot.id if boot is not None else None
        if server.state == "running":
            api.server_action(
                server_id=instance_id, zone=self.zone, action=ServerAction.POWEROFF
            )
        self._attendre(instance_id, etat_attendu="stopped")
        if data_volume_id is not None:
            api.detach_server_volume(
                server_id=instance_id, volume_id=data_volume_id, zone=self.zone
            )
        api.delete_server(server_id=instance_id, zone=self.zone)
        if boot_id is not None:
            # Le volume boot SBS reste « in_use » un moment après la
            # suppression du serveur : dizaines de secondes pour un serveur
            # ayant tourné (détachement asynchrone côté Scaleway). On
            # réessaie pendant 60 s ; au-delà on échoue bruyamment plutôt
            # que de laisser un volume facturé fuiter en silence.
            for tentative in range(12):
                try:
                    self.block_api.delete_volume(volume_id=boot_id, zone=self.zone)
                    break
                except ScalewayException as e:
                    if e.status_code == 404:
                        break
                    if e.status_code != 412 or tentative == 11:
                        raise RuntimeError(
                            f"Le volume boot {boot_id} n'a pas pu être supprimé "
                            "(encore « in_use » 60 s après la suppression du "
                            "serveur) : supprimez-le dans la console Scaleway "
                            "pour éviter la facturation."
                        ) from e
                    time.sleep(5)

    def list_instances(self, tags: list[str]) -> list[Instance]:
        servers = self.instance_api.list_servers(zone=self.zone, tags=tags).servers
        return [_instance(s) for s in servers]

    def volume_id(self, name: str) -> str:
        volumes = self.block_api.list_volumes(zone=self.zone, name=name).volumes
        for v in volumes:
            if v.name == name:
                return v.id
        raise LookupError(f"Volume introuvable : {name}")
