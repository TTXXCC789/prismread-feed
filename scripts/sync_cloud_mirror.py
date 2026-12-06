#!/usr/bin/env python3
"""Sync PrismRead feed JSON files and books/ EPUB assets to Aliyun OSS or Tencent COS."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple


FEED_ROOT_FILES = ("curated_articles.json", "manifest.json", "index.html")
GZIP_FILES = {"curated_articles.json"}


def content_headers(rel_path: str) -> Tuple[str, str]:
    low = rel_path.lower()
    if low.endswith(".json"):
        return "application/json; charset=utf-8", "public, max-age=300"
    if low.endswith(".html") or low.endswith(".htm"):
        return "text/html; charset=utf-8", "public, max-age=300"
    if low.endswith(".epub"):
        return "application/epub+zip", "public, max-age=86400"
    if low.endswith(".jpg") or low.endswith(".jpeg"):
        return "image/jpeg", "public, max-age=86400"
    if low.endswith(".png"):
        return "image/png", "public, max-age=86400"
    if low.endswith(".gif"):
        return "image/gif", "public, max-age=86400"
    if low.endswith(".webp"):
        return "image/webp", "public, max-age=86400"
    return "application/octet-stream", "public, max-age=3600"


def is_binary_asset(rel_path: str) -> bool:
    low = rel_path.lower()
    return not low.endswith((".json", ".html", ".htm"))


def dedupe_prepend(first: str, existing: Optional[List[str]]) -> List[str]:
    out: List[str] = []
    if first:
        out.append(first)
    for item in existing or []:
        if item and item not in out:
            out.append(item)
    return out


def resolve_oss_config() -> Dict[str, str]:
    bucket = os.environ.get("OSS_BUCKET", "").strip()
    endpoint = os.environ.get("OSS_ENDPOINT", "").strip()
    prefix = os.environ.get("OSS_PREFIX", "").strip("/")
    public_override = os.environ.get("OSS_PUBLIC_BASE_URL", "").strip().rstrip("/")
    if not bucket or not endpoint:
        raise SystemExit("OSS_BUCKET and OSS_ENDPOINT are required.")
    endpoint_host = endpoint.replace("https://", "").replace("http://", "").strip("/")
    if public_override:
        public_base = public_override
    else:
        public_base = f"https://{bucket}.{endpoint_host}"
        if prefix:
            public_base = f"{public_base}/{prefix}"
    return {
        "bucket": bucket,
        "endpoint": endpoint,
        "prefix": prefix,
        "public_base": public_base,
    }


def resolve_cos_config() -> Dict[str, str]:
    bucket = os.environ.get("COS_BUCKET", "").strip()
    region = os.environ.get("COS_REGION", "").strip()
    prefix = os.environ.get("COS_PREFIX", "").strip("/")
    public_override = os.environ.get("COS_PUBLIC_BASE_URL", "").strip().rstrip("/")
    upload_endpoint = os.environ.get("COS_UPLOAD_ENDPOINT", "").strip()
    if not bucket or not region:
        raise SystemExit("COS_BUCKET and COS_REGION are required.")
    if public_override:
        public_base = public_override
    else:
        public_base = f"https://{bucket}.cos.{region}.myqcloud.com"
        if prefix:
            public_base = f"{public_base}/{prefix}"
    return {
        "bucket": bucket,
        "region": region,
        "prefix": prefix,
        "public_base": public_base,
        "upload_endpoint": upload_endpoint,
    }


def collect_sync_files(repo_root: Path) -> List[str]:
    rel_paths: List[str] = []
    for fname in FEED_ROOT_FILES:
        if (repo_root / fname).is_file():
            rel_paths.append(fname)
    books_dir = repo_root / "books"
    if books_dir.is_dir():
        book_files: List[str] = []
        for path in books_dir.rglob("*"):
            if not path.is_file():
                continue
            if any(part.startswith(".") for part in path.relative_to(repo_root).parts):
                continue
            book_files.append(path.relative_to(repo_root).as_posix())
        rel_paths.extend(sorted(book_files))
    return rel_paths


def build_upload_payload(repo_root: Path, rel_path: str, public_base: str) -> bytes:
    raw = (repo_root / rel_path).read_bytes()
    if rel_path != "books/catalog.json":
        return raw
    catalog = json.loads(raw.decode("utf-8"))
    catalog["cdnBases"] = dedupe_prepend(public_base, catalog.get("cdnBases"))
    for book in catalog.get("books") or []:
        if not isinstance(book, dict):
            continue
        book_path = (book.get("path") or "").lstrip("/")
        cover_path = (book.get("coverPath") or "").lstrip("/")
        if book_path:
            book["downloadUrls"] = dedupe_prepend(f"{public_base}/{book_path}", book.get("downloadUrls"))
        if cover_path:
            book["coverUrls"] = dedupe_prepend(f"{public_base}/{cover_path}", book.get("coverUrls"))
    return (json.dumps(catalog, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def prepare_payload(repo_root: Path, rel_path: str, public_base: str) -> Tuple[bytes, Optional[str]]:
    payload = build_upload_payload(repo_root, rel_path, public_base)
    if rel_path in GZIP_FILES:
        return gzip.compress(payload, compresslevel=6), "gzip"
    return payload, None


def sync_to_oss(repo_root: Path, dry_run: bool) -> None:
    cfg = resolve_oss_config()
    prefix = cfg["prefix"]
    public_base = cfg["public_base"]
    rel_paths = collect_sync_files(repo_root)

    bucket = None
    oss_no_such_key = None
    if not dry_run:
        key_id = os.environ.get("OSS_ACCESS_KEY_ID", "").strip()
        key_secret = os.environ.get("OSS_ACCESS_KEY_SECRET", "").strip()
        if not key_id or not key_secret:
            raise SystemExit("OSS_ACCESS_KEY_ID and OSS_ACCESS_KEY_SECRET are required.")
        import oss2  # type: ignore

        auth = oss2.Auth(key_id, key_secret)
        bucket = oss2.Bucket(auth, cfg["endpoint"], cfg["bucket"], connect_timeout=120)
        oss_no_such_key = oss2.exceptions.NoSuchKey

    uploaded = 0
    skipped = 0
    for rel_path in rel_paths:
        object_key = f"{prefix}/{rel_path}" if prefix else rel_path
        payload, content_encoding = prepare_payload(repo_root, rel_path, public_base)
        sha256 = hashlib.sha256(payload).hexdigest()
        ctype, cache_ctrl = content_headers(rel_path)

        if dry_run:
            enc_info = f", {content_encoding}" if content_encoding else ""
            print(f"[DRY-RUN OSS] {rel_path} -> {object_key} ({len(payload)} bytes, {ctype}{enc_info})")
            if rel_path == "books/catalog.json":
                preview = json.loads(payload.decode("utf-8"))
                first_dl = (preview.get("books") or [{}])[0].get("downloadUrls", [None])[0]
                print(f"[DRY-RUN OSS] catalog.json downloadUrls[0] = {first_dl}")
            uploaded += 1
            continue

        assert bucket is not None
        if is_binary_asset(rel_path):
            try:
                head = bucket.head_object(object_key)
                remote_sha = (head.headers.get("x-oss-meta-sha256") or "").strip().lower()
                if remote_sha == sha256:
                    print(f"SKIP (unchanged): {object_key}")
                    skipped += 1
                    continue
            except Exception as exc:
                if oss_no_such_key and isinstance(exc, oss_no_such_key):
                    pass

        oss_headers = {
            "Content-Type": ctype,
            "Cache-Control": cache_ctrl,
            "x-oss-meta-sha256": sha256,
        }
        if content_encoding:
            oss_headers["Content-Encoding"] = content_encoding
        bucket.put_object(object_key, payload, headers=oss_headers)
        print(f"UPLOADED (OSS): {object_key} ({len(payload)} bytes)")
        uploaded += 1

    print(f"Summary [OSS]: uploaded={uploaded}, skipped={skipped}")
    print(f"Feed URL: {public_base}/curated_articles.json")
    print(f"Books Catalog URL: {public_base}/books/catalog.json")


def sync_to_cos(repo_root: Path, dry_run: bool) -> None:
    cfg = resolve_cos_config()
    prefix = cfg["prefix"]
    public_base = cfg["public_base"]
    rel_paths = collect_sync_files(repo_root)

    client = None
    cos_service_error = None
    if not dry_run:
        secret_id = os.environ.get("COS_SECRET_ID", "").strip()
        secret_key = os.environ.get("COS_SECRET_KEY", "").strip()
        if not secret_id or not secret_key:
            raise SystemExit("COS_SECRET_ID and COS_SECRET_KEY are required.")
        from qcloud_cos import CosConfig, CosS3Client, CosServiceError  # type: ignore

        cos_cfg_kwargs = {"Region": cfg["region"], "SecretId": secret_id, "SecretKey": secret_key, "Timeout": 30}
        if cfg.get("upload_endpoint"):
            cos_cfg_kwargs["Endpoint"] = cfg["upload_endpoint"]
        client = CosS3Client(CosConfig(**cos_cfg_kwargs))
        cos_service_error = CosServiceError

    uploaded = 0
    skipped = 0
    for rel_path in rel_paths:
        object_key = f"{prefix}/{rel_path}" if prefix else rel_path
        payload, content_encoding = prepare_payload(repo_root, rel_path, public_base)
        sha256 = hashlib.sha256(payload).hexdigest()
        ctype, cache_ctrl = content_headers(rel_path)

        if dry_run:
            enc_info = f", {content_encoding}" if content_encoding else ""
            print(f"[DRY-RUN COS] {rel_path} -> {object_key} ({len(payload)} bytes, {ctype}{enc_info})")
            if rel_path == "books/catalog.json":
                preview = json.loads(payload.decode("utf-8"))
                first_dl = (preview.get("books") or [{}])[0].get("downloadUrls", [None])[0]
                print(f"[DRY-RUN COS] catalog.json downloadUrls[0] = {first_dl}")
            uploaded += 1
            continue

        assert client is not None
        if is_binary_asset(rel_path):
            try:
                head = client.head_object(Bucket=cfg["bucket"], Key=object_key)
                remote_sha = (head.get("x-cos-meta-sha256") or "").strip().lower()
                if not remote_sha and isinstance(head.get("Metadata"), dict):
                    remote_sha = (head["Metadata"].get("sha256") or "").strip().lower()
                if remote_sha == sha256:
                    print(f"SKIP (unchanged): {object_key}")
                    skipped += 1
                    continue
            except Exception as exc:
                if cos_service_error and isinstance(exc, cos_service_error):
                    pass

        extra_cos_kwargs = {
            "ContentType": ctype,
            "CacheControl": cache_ctrl,
            "Metadata": {"sha256": sha256},
        }
        if content_encoding:
            extra_cos_kwargs["ContentEncoding"] = content_encoding

        last_err = None
        for attempt in range(1, 3):
            try:
                if len(payload) > 1_000_000:
                    with tempfile.NamedTemporaryFile(delete=False) as tf:
                        tf.write(payload)
                        tmp_path = tf.name
                    try:
                        client.upload_file(
                            Bucket=cfg["bucket"],
                            Key=object_key,
                            LocalFilePath=tmp_path,
                            PartSize=1,
                            MAXThread=3,
                            **extra_cos_kwargs,
                        )
                    finally:
                        if os.path.exists(tmp_path):
                            os.unlink(tmp_path)
                else:
                    client.put_object(
                        Bucket=cfg["bucket"],
                        Body=payload,
                        Key=object_key,
                        **extra_cos_kwargs,
                    )
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                print(f"WARN COS upload attempt {attempt}/2 failed for {object_key}: {exc}")
                time.sleep(attempt * 3)
        if last_err is not None:
            raise last_err
        print(f"UPLOADED (COS): {object_key} ({len(payload)} bytes)")
        uploaded += 1

    print(f"Summary [COS]: uploaded={uploaded}, skipped={skipped}")
    print(f"Feed URL: {public_base}/curated_articles.json")
    print(f"Books Catalog URL: {public_base}/books/catalog.json")


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync PrismRead feed and books/ to OSS or COS.")
    parser.add_argument("--provider", choices=("oss", "cos"), required=True)
    parser.add_argument("--dry-run", action="store_true", help="Print planned uploads without calling cloud APIs.")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    if args.provider == "oss":
        sync_to_oss(repo_root, args.dry_run)
    else:
        sync_to_cos(repo_root, args.dry_run)


if __name__ == "__main__":
    main()
