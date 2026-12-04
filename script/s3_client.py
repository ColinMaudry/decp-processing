#!/usr/bin/env python3
"""Utilitaire CLI pour télécharger/téléverser des fichiers sur S3.

Usage:
    ./script/s3_client.py get remote/path/file.txt [local/destination/]
    ./script/s3_client.py put local/file.txt remote/path/file.txt
    ./script/s3_client.py list [remote/prefix/]
"""

import argparse
import mimetypes
import os
import sys
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import find_dotenv, load_dotenv

load_dotenv(find_dotenv(usecwd=True), override=False)

S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "")
S3_BUCKET = os.getenv("S3_BUCKET", "")
S3_ACCESS_KEY_ID = os.getenv("S3_ACCESS_KEY_ID", "")
S3_SECRET_ACCESS_KEY = os.getenv("S3_SECRET_ACCESS_KEY", "")
S3_REGION = os.getenv("S3_REGION", "")


def check_config() -> None:
    missing = [
        name
        for name, value in [
            ("S3_ENDPOINT_URL", S3_ENDPOINT_URL),
            ("S3_BUCKET", S3_BUCKET),
            ("S3_ACCESS_KEY_ID", S3_ACCESS_KEY_ID),
            ("S3_SECRET_ACCESS_KEY", S3_SECRET_ACCESS_KEY),
            ("S3_REGION", S3_REGION),
        ]
        if not value
    ]
    if missing:
        print(
            f"Erreur : variables S3 non définies : {', '.join(missing)}",
            file=sys.stderr,
        )
        sys.exit(1)


def make_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        region_name=S3_REGION,
        aws_access_key_id=S3_ACCESS_KEY_ID,
        aws_secret_access_key=S3_SECRET_ACCESS_KEY,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )


def cmd_get(remote_key: str, local_dest: str) -> None:
    dest = Path(local_dest)
    if dest.is_dir() or local_dest.endswith("/"):
        dest = dest / Path(remote_key).name
    dest.parent.mkdir(parents=True, exist_ok=True)

    client = make_client()
    print(f"Téléchargement de s3://{S3_BUCKET}/{remote_key} → {dest}...")
    client.download_file(S3_BUCKET, remote_key, str(dest))
    print("OK")


def cmd_put(local_file: str, remote_key: str) -> None:
    file = Path(local_file)
    if not file.exists():
        print(f"Erreur : fichier introuvable : {file}", file=sys.stderr)
        sys.exit(1)

    content_type, _ = mimetypes.guess_type(file.name)
    extra_args = {"ContentType": content_type} if content_type else {}

    client = make_client()
    print(f"Téléversement de {file} → s3://{S3_BUCKET}/{remote_key}...")
    client.upload_file(str(file), S3_BUCKET, remote_key, ExtraArgs=extra_args)
    print("OK")


def cmd_list(prefix: str) -> None:
    client = make_client()
    paginator = client.get_paginator("list_objects_v2")
    kwargs = {"Bucket": S3_BUCKET}
    if prefix:
        kwargs["Prefix"] = prefix.rstrip("/") + "/"

    print(f"Contenu de s3://{S3_BUCKET}/{prefix}")
    count = 0
    for page in paginator.paginate(**kwargs):
        for obj in page.get("Contents", []):
            size_kb = obj["Size"] / 1024
            modified = obj["LastModified"].strftime("%Y-%m-%d %H:%M")
            print(f"  {modified}  {size_kb:10.1f} Ko  {obj['Key']}")
            count += 1
    if count == 0:
        print("  (vide)")
    else:
        print(f"\n{count} objet(s)")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Télécharge ou téléverse un fichier sur S3 en utilisant les variables .env"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    get_parser = subparsers.add_parser("get", help="Télécharger un fichier depuis S3")
    get_parser.add_argument("remote_key", help="Chemin du fichier dans le bucket S3")
    get_parser.add_argument(
        "local_dest",
        nargs="?",
        default=".",
        help="Fichier ou dossier de destination local (défaut : répertoire courant)",
    )

    put_parser = subparsers.add_parser("put", help="Téléverser un fichier vers S3")
    put_parser.add_argument("local_file", help="Fichier local à téléverser")
    put_parser.add_argument(
        "remote_key", help="Chemin de destination dans le bucket S3"
    )

    list_parser = subparsers.add_parser(
        "list", help="Lister les fichiers dans le bucket S3"
    )
    list_parser.add_argument(
        "prefix",
        nargs="?",
        default="",
        help="Préfixe/dossier à lister (défaut : racine du bucket)",
    )

    args = parser.parse_args()
    check_config()

    if args.command == "get":
        cmd_get(args.remote_key, args.local_dest)
    elif args.command == "put":
        cmd_put(args.local_file, args.remote_key)
    elif args.command == "list":
        cmd_list(args.prefix)


if __name__ == "__main__":
    main()
