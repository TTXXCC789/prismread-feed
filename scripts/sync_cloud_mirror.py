#!/usr/bin/env python3
"""Sync PrismRead feed JSON files, lightweight index, WebP media, HBR M4A audio, and books/ EPUBs to OSS/COS."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlparse
from urllib.request import Request, urlopen


FEED_ROOT_FILES = ("index.json", "curated_articles.json", "manifest.json", "index.html")
CRITICAL_ROOT_FILES = set(FEED_ROOT_FILES) | {"books/catalog.json"}


def log(msg: str, t_start: Optional[float] = None) -> None:
    if t_start is not None:
        print(f"[+{time.monotonic() - t_start:.1f}s] {msg}", flush=True)
    else:
        print(msg, flush=True)


def _budget_exceeded(deadline: Optional[float]) -> bool:
    return deadline is not None and time.monotonic() >= deadline
GZIP_FILES = {"index.json", "curated_articles.json"}
DEFAULT_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def configure_cos_no_proxy() -> None:
    """Bypass local HTTP proxies for Tencent COS endpoints while preserving proxy for overseas fetches."""
    bypass_hosts = [
        "*.myqcloud.com",
        "myqcloud.com",
        "cos.ap-shanghai.myqcloud.com",
        "cos.accelerate.myqcloud.com",
    ]
    for key in ("NO_PROXY", "no_proxy"):
        existing = [x.strip() for x in os.environ.get(key, "").split(",") if x.strip()]
        if "*" in existing:
            os.environ[key] = "*"
            continue
        for host in bypass_hosts:
            if host not in existing:
                existing.append(host)
        os.environ[key] = ",".join(existing)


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
        return "image/webp", "public, max-age=2592000"
    if low.endswith(".m4a"):
        return "audio/mp4", "public, max-age=1209600"
    if low.endswith(".mp3"):
        return "audio/mpeg", "public, max-age=1209600"
    if low.endswith(".aac"):
        return "audio/aac", "public, max-age=1209600"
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


def resolve_cos_config(dry_run: bool = False) -> Dict[str, str]:
    bucket = os.environ.get("COS_BUCKET", "").strip() or ("dryrun-bucket" if dry_run else "")
    region = os.environ.get("COS_REGION", "").strip() or ("ap-shanghai" if dry_run else "")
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


def cos_object_key(prefix: str, rel_path: str) -> str:
    clean = rel_path.lstrip("/")
    return f"{prefix}/{clean}" if prefix else clean


def list_existing_keys_with_size(client: Any, bucket: str, list_prefix: str) -> Dict[str, int]:
    """List all existing keys and their sizes under list_prefix in O(N/1000) API calls."""
    existing: Dict[str, int] = {}
    marker = ""
    while True:
        kwargs: Dict[str, Any] = {"Bucket": bucket, "Prefix": list_prefix, "MaxKeys": 1000}
        if marker:
            kwargs["Marker"] = marker
        resp = client.list_objects(**kwargs)
        for item in resp.get("Contents") or []:
            key = item.get("Key")
            if key:
                try:
                    existing[key] = int(item.get("Size") or 0)
                except (TypeError, ValueError):
                    existing[key] = 0
        is_truncated = str(resp.get("IsTruncated", "false")).lower() == "true"
        if not is_truncated:
            break
        next_marker = resp.get("NextMarker") or ((resp.get("Contents") or [{}])[-1].get("Key"))
        if not next_marker or next_marker == marker:
            break
        marker = next_marker
    return existing


def list_existing_keys(client: Any, bucket: str, list_prefix: str) -> Set[str]:
    """List all existing keys under list_prefix in O(N/1000) API calls."""
    return set(list_existing_keys_with_size(client, bucket, list_prefix).keys())


def ensure_cos_lifecycle(client: Any, bucket: str, prefix: str) -> None:
    """Idempotently register lifecycle expiration rules for articles/ and media/ prefixes."""
    desired_rules = [
        {
            "ID": "prismread-articles-30d",
            "Filter": {"Prefix": cos_object_key(prefix, "articles/")},
            "Status": "Enabled",
            "Expiration": {"Days": 30},
        },
        {
            "ID": "prismread-covers-30d",
            "Filter": {"Prefix": cos_object_key(prefix, "media/covers/")},
            "Status": "Enabled",
            "Expiration": {"Days": 30},
        },
        {
            "ID": "prismread-body-img-30d",
            "Filter": {"Prefix": cos_object_key(prefix, "media/img/")},
            "Status": "Enabled",
            "Expiration": {"Days": 30},
        },
        {
            "ID": "prismread-audio-60d",
            "Filter": {"Prefix": cos_object_key(prefix, "media/audio/")},
            "Status": "Enabled",
            "Expiration": {"Days": 60},
        },
        {
            "ID": "prismread-snapshots-30d",
            "Filter": {"Prefix": cos_object_key(prefix, "snapshots/")},
            "Status": "Enabled",
            "Expiration": {"Days": 30},
        },
    ]
    desired_ids = {r["ID"] for r in desired_rules}
    obsolete_ids = {"prismread-audio-14d"}
    existing_rules: List[Dict[str, Any]] = []
    try:
        current = client.get_bucket_lifecycle(Bucket=bucket)
        raw_rules = current.get("Rule") or []
        if isinstance(raw_rules, dict):
            raw_rules = [raw_rules]
        existing_rules = list(raw_rules)
    except Exception as exc:
        msg = str(exc)
        if "NoSuchLifecycle" not in msg and "404" not in msg:
            print(f"WARN get_bucket_lifecycle: {exc}")

    # Check if already identical
    existing_by_id = {r.get("ID"): r for r in existing_rules if isinstance(r, dict)}
    already_ok = True
    for rule in desired_rules:
        cur = existing_by_id.get(rule["ID"])
        if not cur:
            already_ok = False
            break
        cur_prefix = (cur.get("Filter") or {}).get("Prefix")
        cur_days = str((cur.get("Expiration") or {}).get("Days", ""))
        cur_status = cur.get("Status")
        if cur_prefix != rule["Filter"]["Prefix"] or cur_days != str(rule["Expiration"]["Days"]) or cur_status != "Enabled":
            already_ok = False
            break
    if already_ok and not any(isinstance(r, dict) and r.get("ID") in obsolete_ids for r in existing_rules):
        print("COS Lifecycle rules already configured.")
        return

    merged = [
        r for r in existing_rules
        if isinstance(r, dict) and r.get("ID") not in desired_ids and r.get("ID") not in obsolete_ids
    ]
    merged.extend(desired_rules)
    try:
        client.put_bucket_lifecycle(Bucket=bucket, LifecycleConfiguration={"Rule": merged})
        print(f"COS Lifecycle rules synced ({len(desired_rules)} PrismRead rules).")
    except Exception as exc:
        print(f"WARN put_bucket_lifecycle skipped: {exc}")


def _upload_multipart_sequential(
    client: Any,
    bucket: str,
    object_key: str,
    payload: bytes,
    extra_cos_kwargs: Dict[str, Any],
    deadline: Optional[float] = None,
    part_retries: int = 2,
) -> None:
    part_size = 1_048_576  # 1 MB (S3/COS minimum multipart size)
    init = client.create_multipart_upload(Bucket=bucket, Key=object_key, **extra_cos_kwargs)
    upload_id = init["UploadId"]
    parts: List[Dict[str, Any]] = []
    max_p_attempts = max(1, part_retries)
    try:
        offset = 0
        part_num = 1
        total_len = len(payload)
        while offset < total_len:
            chunk = payload[offset : offset + part_size]
            last_part_err: Optional[Exception] = None
            uploaded_part = False
            for p_attempt in range(1, max_p_attempts + 1):
                if _budget_exceeded(deadline):
                    raise TimeoutError(f"upload deadline exceeded for {object_key} at part {part_num}")
                try:
                    resp = client.upload_part(
                        Bucket=bucket,
                        Key=object_key,
                        Body=chunk,
                        PartNumber=part_num,
                        UploadId=upload_id,
                    )
                    etag = resp.get("ETag") or resp.get("etag")
                    if not etag:
                        raise RuntimeError(f"missing ETag for {object_key} part {part_num}")
                    parts.append({"PartNumber": part_num, "ETag": etag})
                    uploaded_part = True
                    break
                except Exception as exc:
                    last_part_err = exc
                    if isinstance(exc, TimeoutError) and "upload deadline exceeded" in str(exc):
                        raise
                    if p_attempt < max_p_attempts and not _budget_exceeded(deadline):
                        time.sleep(min(4, p_attempt * 2))
            if not uploaded_part and last_part_err is not None:
                raise last_part_err
            offset += part_size
            part_num += 1

        if _budget_exceeded(deadline):
            raise TimeoutError(f"upload deadline exceeded for {object_key} before complete")
        client.complete_multipart_upload(
            Bucket=bucket,
            Key=object_key,
            UploadId=upload_id,
            MultipartUpload={"Part": parts},
        )
    except Exception:
        try:
            client.abort_multipart_upload(Bucket=bucket, Key=object_key, UploadId=upload_id)
        except Exception:
            pass
        raise


def upload_bytes_cos(
    client: Any,
    bucket: str,
    object_key: str,
    payload: bytes,
    ctype: str,
    cache_ctrl: str,
    content_encoding: Optional[str] = None,
    sha256: Optional[str] = None,
    max_attempts: int = 2,
    deadline: Optional[float] = None,
    part_retries: int = 2,
) -> None:
    extra_cos_kwargs: Dict[str, Any] = {
        "ContentType": ctype,
        "CacheControl": cache_ctrl,
    }
    if sha256:
        extra_cos_kwargs["Metadata"] = {"x-cos-meta-sha256": sha256}
    if content_encoding:
        extra_cos_kwargs["ContentEncoding"] = content_encoding

    attempts = max(1, max_attempts)
    last_err: Optional[Exception] = None
    for attempt in range(1, attempts + 1):
        if _budget_exceeded(deadline):
            raise TimeoutError(f"upload deadline exceeded for {object_key}")
        try:
            if len(payload) <= 1_500_000:
                client.put_object(
                    Bucket=bucket,
                    Body=payload,
                    Key=object_key,
                    **extra_cos_kwargs,
                )
            else:
                _upload_multipart_sequential(
                    client,
                    bucket,
                    object_key,
                    payload,
                    extra_cos_kwargs,
                    deadline=deadline,
                    part_retries=part_retries,
                )
            return
        except Exception as exc:
            last_err = exc
            log(f"WARN COS upload attempt {attempt}/{attempts} failed for {object_key}: {exc}")
            if isinstance(exc, TimeoutError) and "upload deadline exceeded" in str(exc):
                break
            if attempt < attempts and not _budget_exceeded(deadline):
                time.sleep(min(8, attempt * 2))
            else:
                break
    if last_err is not None:
        raise last_err


def download_url_bytes(
    url: str, max_bytes: int, timeout: int = 12, referer: str = "", attempts: int = 2
) -> Optional[bytes]:
    headers = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
    if referer:
        headers["Referer"] = referer
    for attempt in range(max(1, attempts)):
        try:
            import requests  # type: ignore

            dl_end = time.monotonic() + max(timeout * 2, 20)
            with requests.get(
                url,
                headers=headers,
                timeout=timeout,
                stream=True,
                allow_redirects=True,
            ) as resp:
                if resp.status_code != 200:
                    if attempt + 1 < attempts:
                        time.sleep(0.5)
                        continue
                    return None
                chunks: List[bytes] = []
                total = 0
                for chunk in resp.iter_content(chunk_size=32768):
                    if time.monotonic() > dl_end:
                        return None
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_bytes:
                        return None
                    chunks.append(chunk)
                return b"".join(chunks)
        except ImportError:
            try:
                req = Request(url, headers=headers)
                with urlopen(req, timeout=timeout) as r:
                    if getattr(r, "status", 200) != 200:
                        return None
                    data = r.read(max_bytes + 1)
                    if len(data) > max_bytes:
                        return None
                    return data
            except Exception:
                if attempt + 1 < attempts:
                    time.sleep(0.5)
                    continue
                return None
        except Exception:
            if attempt + 1 < attempts:
                time.sleep(0.5)
                continue
            return None
    return None


_TRACKING_PREFIX_RES = [
    re.compile(r"^(?:https?:/+)?pdst\.fm/e/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?chrt\.fm/track/[^/]+/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?dts\.podtrac\.com/redirect\.mp3/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?pscrb\.fm/rss/p/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?op3\.dev/e(?:,[^/]*)?/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?mgln\.ai/e/[^/]+/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?tracking\.swap\.fm/track/[^/]+/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?verifi\.podscribe\.com/rss/p/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?claritaspod\.com/measure/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?pfx\.vpixl\.com/[^/]+/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?chtbl\.com/track/[^/]+/", re.IGNORECASE),
    re.compile(r"^(?:https?:/+)?prfx\.byspotify\.com/e/", re.IGNORECASE),
]


def strip_tracking_prefixes(raw_url: str) -> str:
    cur = (raw_url or "").strip()
    for _ in range(10):
        matched = False
        for pat in _TRACKING_PREFIX_RES:
            m = pat.match(cur)
            if m:
                rest = cur[m.end():].lstrip("/")
                if rest:
                    if not rest.lower().startswith(("http://", "https://")):
                        rest = "https://" + rest
                    cur = rest
                    matched = True
                    break
        if not matched:
            break
    return cur


def download_url_to_file(
    url: str,
    dest_path: str,
    max_bytes: int = 350 * 1024 * 1024,
    timeout: int = 90,
    deadline: Optional[float] = None,
) -> Tuple[int, str]:
    """Stream-download large podcast audio directly to disk (with tracker-stripping & optional no-proxy fallback)."""
    headers = {"User-Agent": DEFAULT_UA, "Accept": "*/*"}
    stripped = strip_tracking_prefixes(url)
    candidates = [url]
    if stripped and stripped != url:
        candidates.append(stripped)

    has_proxy_env = any(
        os.environ.get(k, "").strip() for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy")
    )
    proxy_modes: List[Optional[Dict[str, Optional[str]]]] = (
        [None, {"http": None, "https": None}] if has_proxy_env else [None]
    )

    last_err = ""
    for cand_url in candidates:
        if _budget_exceeded(deadline):
            return 0, "budget_exceeded"
        for proxies in proxy_modes:
            if _budget_exceeded(deadline):
                return 0, "budget_exceeded"
            for attempt in range(2):
                if _budget_exceeded(deadline):
                    return 0, "budget_exceeded"
                attempt_end = time.monotonic() + max(timeout, 90)
                if deadline is not None:
                    attempt_end = min(attempt_end, deadline)
                try:
                    import requests  # type: ignore

                    with requests.get(
                        cand_url,
                        headers=headers,
                        timeout=(15, max(45, timeout)),
                        stream=True,
                        allow_redirects=True,
                        proxies=proxies,
                    ) as resp:
                        if resp.status_code != 200:
                            last_err = f"HTTP {resp.status_code} ({cand_url[:60]})"
                            if attempt == 0 and not _budget_exceeded(deadline):
                                time.sleep(1.0)
                                continue
                            break
                        total = 0
                        with open(dest_path, "wb") as f:
                            for chunk in resp.iter_content(chunk_size=65536):
                                if time.monotonic() > attempt_end:
                                    last_err = "download wall-clock timeout"
                                    total = -1
                                    break
                                if not chunk:
                                    continue
                                total += len(chunk)
                                if total > max_bytes:
                                    last_err = f"exceeds max_bytes={max_bytes}"
                                    return 0, last_err
                                f.write(chunk)
                        if total < 0:
                            if attempt == 0 and not _budget_exceeded(deadline):
                                continue
                            break
                        if total >= 16384:
                            return total, ""
                        last_err = f"too small ({total}B)"
                except ImportError:
                    try:
                        req = Request(cand_url, headers=headers)
                        with urlopen(req, timeout=timeout) as r, open(dest_path, "wb") as f:
                            status = getattr(r, "status", 200)
                            if status != 200:
                                last_err = f"HTTP {status}"
                                break
                            total = 0
                            while True:
                                if time.monotonic() > attempt_end:
                                    last_err = "download wall-clock timeout"
                                    total = -1
                                    break
                                chunk = r.read(65536)
                                if not chunk:
                                    break
                                total += len(chunk)
                                if total > max_bytes:
                                    return 0, f"exceeds max_bytes={max_bytes}"
                                f.write(chunk)
                            if total < 0:
                                if attempt == 0 and not _budget_exceeded(deadline):
                                    continue
                                break
                            if total >= 16384:
                                return total, ""
                            last_err = f"too small ({total}B)"
                    except Exception as exc:
                        last_err = f"{type(exc).__name__}: {str(exc)[:80]}"
                        if attempt == 0 and not _budget_exceeded(deadline):
                            time.sleep(1.0)
                            continue
                except Exception as exc:
                    last_err = f"{type(exc).__name__}: {str(exc)[:80]}"
                    if attempt == 0 and not _budget_exceeded(deadline):
                        time.sleep(1.0)
                        continue
    return 0, last_err


def transcode_image_to_webp(
    raw_bytes: bytes, max_width: int, max_height: int, quality: int = 75, min_dim: int = 48
) -> Optional[bytes]:
    try:
        from PIL import Image, ImageOps  # type: ignore
    except ImportError:
        return None
    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            if img.width < min_dim or img.height < min_dim:
                return None
            img = ImageOps.exif_transpose(img)
            if img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info):
                img = img.convert("RGBA")
            elif img.mode != "RGB":
                img = img.convert("RGB")
            img.thumbnail((max_width, max_height), Image.Resampling.LANCZOS)
            out = io.BytesIO()
            img.save(out, format="WEBP", quality=quality, method=4)
            data = out.getvalue()
            return data if len(data) > 64 else None
    except Exception:
        return None


def sync_media_images(
    articles: List[Dict[str, Any]],
    client: Any,
    bucket: str,
    prefix: str,
    public_base: str,
    existing_keys: Set[str],
    dry_run: bool,
    deadline: Optional[float] = None,
) -> None:
    """Transcode deduplicated cover & body images to WebP and rewrite URLs in-memory."""
    cover_candidates: Dict[str, str] = {}  # orig_url -> rel_path
    for art in articles:
        u = (art.get("imageUrl") or "").strip()
        if not u.startswith(("http://", "https://")) or u.startswith(public_base):
            continue
        if u not in cover_candidates:
            h = hashlib.sha256(u.encode("utf-8")).hexdigest()[:16]
            cover_candidates[u] = f"media/covers/{h}.webp"

    body_candidates: Dict[str, str] = {}
    parsed_soups: Dict[int, Any] = {}
    bs_cls = None
    try:
        from bs4 import BeautifulSoup  # type: ignore

        bs_cls = BeautifulSoup
    except ImportError:
        bs_cls = None

    if bs_cls is not None:
        for idx, art in enumerate(articles):
            html = art.get("contentHtml") or ""
            if not html or "<img" not in html.lower():
                continue
            try:
                soup = bs_cls(html, "lxml")
            except Exception:
                soup = bs_cls(html, "html.parser")
            imgs = soup.find_all("img")
            if not imgs:
                continue
            picked = 0
            for img in imgs:
                img["loading"] = "lazy"
                src = (img.get("src") or "").strip()
                if not src.startswith(("http://", "https://")) or src.startswith(public_base):
                    continue
                if picked >= 12:
                    continue
                picked += 1
                if src not in body_candidates and src not in cover_candidates:
                    h = hashlib.sha256(src.encode("utf-8")).hexdigest()[:16]
                    body_candidates[src] = f"media/img/{h}.webp"
            parsed_soups[idx] = soup

    all_image_jobs: List[Tuple[str, str, int, int, str]] = []
    url_to_cos: Dict[str, str] = {}
    url_referer: Dict[str, str] = {}
    for art in articles:
        link = (art.get("link") or "").strip()
        if not link.startswith(("http://", "https://")):
            continue
        parsed_link = urlparse(link)
        ref = f"{parsed_link.scheme}://{parsed_link.netloc}/" if parsed_link.netloc else ""
        cov = (art.get("imageUrl") or "").strip()
        if cov and cov not in url_referer and ref:
            url_referer[cov] = ref

    for orig_url, rel_path in cover_candidates.items():
        obj_key = cos_object_key(prefix, rel_path)
        cos_url = f"{public_base}/{rel_path}"
        if obj_key in existing_keys:
            url_to_cos[orig_url] = cos_url
        else:
            parsed_u = urlparse(orig_url)
            fallback_ref = f"{parsed_u.scheme}://{parsed_u.netloc}/" if parsed_u.netloc else ""
            all_image_jobs.append((orig_url, rel_path, 600, 600, url_referer.get(orig_url, fallback_ref)))

    for orig_url, rel_path in body_candidates.items():
        obj_key = cos_object_key(prefix, rel_path)
        cos_url = f"{public_base}/{rel_path}"
        if obj_key in existing_keys:
            url_to_cos[orig_url] = cos_url
        else:
            parsed_u = urlparse(orig_url)
            fallback_ref = f"{parsed_u.scheme}://{parsed_u.netloc}/" if parsed_u.netloc else ""
            all_image_jobs.append((orig_url, rel_path, 800, 1600, fallback_ref))

    if dry_run:
        for orig_url, rel_path, mw, _, _ in all_image_jobs[:15]:
            print(f"[DRY-RUN IMG] {mw}px WebP {orig_url[:70]} -> {rel_path}")
        print(
            f"[DRY-RUN IMG] covers={len(cover_candidates)}, bodyImgs={len(body_candidates)}, "
            f"toProcess={len(all_image_jobs)}"
        )
        return

    reused = (len(cover_candidates) + len(body_candidates)) - len(all_image_jobs)
    uploaded_cnt = 0
    failed_cnt = 0
    deferred_cnt = 0

    def process_one(job: Tuple[str, str, int, int, str]) -> Tuple[str, Optional[str], str]:
        if _budget_exceeded(deadline):
            return job[0], None, "deferred"
        orig_url, rel_path, max_w, max_h, ref = job
        raw = download_url_bytes(orig_url, max_bytes=8 * 1024 * 1024, timeout=12, referer=ref)
        if not raw and ref and not _budget_exceeded(deadline):
            raw = download_url_bytes(orig_url, max_bytes=8 * 1024 * 1024, timeout=12, referer="")
        if not raw:
            return orig_url, None, "failed"
        if _budget_exceeded(deadline):
            return orig_url, None, "deferred"
        webp_bytes = transcode_image_to_webp(raw, max_w, max_h, quality=75, min_dim=48)
        if not webp_bytes:
            return orig_url, None, "failed"
        if _budget_exceeded(deadline):
            return orig_url, None, "deferred"
        obj_key = cos_object_key(prefix, rel_path)
        upload_bytes_cos(
            client,
            bucket,
            obj_key,
            webp_bytes,
            "image/webp",
            "public, max-age=2592000",
            max_attempts=2,
            deadline=deadline,
        )
        return orig_url, f"{public_base}/{rel_path}", "uploaded"

    if all_image_jobs:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(process_one, job) for job in all_image_jobs]
            for fut in as_completed(futs):
                try:
                    orig_url, cos_url, st = fut.result()
                    if cos_url:
                        url_to_cos[orig_url] = cos_url
                        uploaded_cnt += 1
                    elif st == "deferred":
                        deferred_cnt += 1
                    else:
                        failed_cnt += 1
                except Exception:
                    failed_cnt += 1

    log(f"Images [COS]: reused={reused}, uploaded={uploaded_cnt}, skipped/failed={failed_cnt}, deferred={deferred_cnt}")

    for art in articles:
        orig = (art.get("imageUrl") or "").strip()
        if orig in url_to_cos:
            art["imageUrl"] = url_to_cos[orig]

    for idx, soup in parsed_soups.items():
        changed = False
        for img in soup.find_all("img"):
            if img.get("loading") != "lazy":
                img["loading"] = "lazy"
                changed = True
            src = (img.get("src") or "").strip()
            mapped = url_to_cos.get(src)
            if mapped and mapped != src:
                img["src"] = mapped
                changed = True
        if changed:
            if soup.body is not None:
                articles[idx]["contentHtml"] = soup.body.decode_contents()
            else:
                articles[idx]["contentHtml"] = str(soup)


def select_hot_podcast_articles(articles: List[Dict[str, Any]], max_total: int = 350) -> List[Dict[str, Any]]:
    """Pick podcast/audio episodes across ALL feeds (newest first per show, round-robin up to max_total)."""
    by_feed: Dict[str, List[Dict[str, Any]]] = {}
    for art in articles:
        audio_url = (art.get("audioUrl") or "").strip()
        if not audio_url.startswith(("http://", "https://")):
            continue
        feed_title = (art.get("feedTitle") or "").strip() or "Podcast"
        by_feed.setdefault(feed_title, []).append(art)

    for items in by_feed.values():
        items.sort(key=lambda x: int(x.get("pubTimeMs") or 0), reverse=True)

    # Round-robin newest across all audio feeds (non-HBR & HBR alike so every show gets coverage)
    ordered_feeds = sorted(
        by_feed.keys(),
        key=lambda f: (0 if "ideacast" in f.lower() else 1, f),
    )
    selected: List[Dict[str, Any]] = []
    seen_audio: Set[str] = set()
    idx = 0
    while len(selected) < max_total:
        progressed = False
        for feed_title in ordered_feeds:
            items = by_feed[feed_title]
            if idx < len(items):
                progressed = True
                item = items[idx]
                au = item["audioUrl"].strip()
                if au not in seen_audio:
                    seen_audio.add(au)
                    selected.append(item)
                    if len(selected) >= max_total:
                        break
        if not progressed:
            break
        idx += 1

    return selected


def probe_audio_duration_sec(ffprobe_bin: Optional[str], input_path: str) -> float:
    if not ffprobe_bin:
        return 0.0
    try:
        res = subprocess.run(
            [
                ffprobe_bin,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                input_path,
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if res.returncode == 0 and res.stdout.strip():
            return float(res.stdout.strip())
    except Exception:
        pass
    return 0.0


def sync_hot_podcast_audio(
    articles: List[Dict[str, Any]],
    client: Any,
    bucket: str,
    prefix: str,
    public_base: str,
    existing_keys: Set[str],
    dry_run: bool,
    max_new_audio: int = 25,
    deadline: Optional[float] = None,
) -> None:
    """Transcode ALL podcast/audio episodes to 48k/64k mono M4A (+faststart) and upload to COS media/audio/."""
    selected = select_hot_podcast_articles(articles, max_total=350)
    if not selected:
        print("Podcast Audio [COS]: no matching podcast/audio episodes found.")
        return

    ffmpeg_bin = shutil.which("ffmpeg")
    ffprobe_bin = shutil.which("ffprobe")
    if not ffmpeg_bin and not dry_run:
        print("WARN Podcast Audio [COS]: ffmpeg not installed, skipping transcoding.")

    audio_map: Dict[str, str] = {}
    pending_jobs: List[Tuple[Dict[str, Any], str, str, str, str]] = []
    reused = 0

    for item in selected:
        audio_url = item["audioUrl"].strip()
        sha16 = hashlib.sha256(audio_url.encode("utf-8")).hexdigest()[:16]
        rel_path = f"media/audio/{sha16}.m4a"
        obj_key = cos_object_key(prefix, rel_path)
        cos_url = f"{public_base}/{rel_path}"

        if obj_key in existing_keys:
            audio_map[audio_url] = cos_url
            reused += 1
            continue
        pending_jobs.append((item, audio_url, rel_path, obj_key, cos_url))

    if dry_run:
        for item, _, rel_path, _, _ in pending_jobs[:max_new_audio]:
            print(f"[DRY-RUN AUDIO] {item.get('feedTitle')} | {item.get('title','')[:45]} -> {rel_path}")
        print(
            f"Podcast Audio [COS DRY-RUN]: total_selected={len(selected)}, reused={reused}, "
            f"planned_new={min(len(pending_jobs), max_new_audio)}, deferred={max(0, len(pending_jobs) - max_new_audio)}"
        )
        return

    to_process = pending_jobs[:max(0, max_new_audio)]
    deferred = max(0, len(pending_jobs) - len(to_process))
    uploaded = 0
    failed = 0

    def process_audio_job(job: Tuple[Dict[str, Any], str, str, str, str]) -> Tuple[str, Optional[str], str, Optional[str]]:
        item, audio_url, _, obj_key, cos_url = job
        if not ffmpeg_bin:
            return audio_url, None, "non_cos_failed", "no ffmpeg"
        if _budget_exceeded(deadline):
            return audio_url, None, "budget_exceeded", None

        with tempfile.TemporaryDirectory() as tmpdir:
            in_path = os.path.join(tmpdir, "input.audio")
            out_path = os.path.join(tmpdir, "output.m4a")
            raw_size, dl_err = download_url_to_file(
                audio_url, in_path, max_bytes=350 * 1024 * 1024, timeout=90, deadline=deadline
            )
            if dl_err == "budget_exceeded":
                return audio_url, None, "budget_exceeded", None
            if raw_size < 16384 or not os.path.isfile(in_path):
                return audio_url, None, "non_cos_failed", f"download failed ({dl_err}): {audio_url}"
            if _budget_exceeded(deadline):
                return audio_url, None, "budget_exceeded", None

            dur_sec = probe_audio_duration_sec(ffprobe_bin, in_path)
            bitrate = "48k" if dur_sec > 5400 else "64k"
            cmd = [
                ffmpeg_bin,
                "-y",
                "-v",
                "error",
                "-i",
                in_path,
                "-vn",
                "-ac",
                "1",
                "-ar",
                "44100",
                "-c:a",
                "aac",
                "-b:a",
                bitrate,
                "-movflags",
                "+faststart",
                out_path,
            ]
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=360)
            if res.returncode != 0 or not os.path.isfile(out_path):
                return audio_url, None, "non_cos_failed", f"ffmpeg failed for {audio_url}: {res.stderr.strip()[:200]}"
            m4a_bytes = Path(out_path).read_bytes()
            if len(m4a_bytes) < 10240:
                return audio_url, None, "non_cos_failed", f"transcoded output too small for {audio_url}"

        if _budget_exceeded(deadline):
            return audio_url, None, "budget_exceeded", None
        ep_deadline = time.monotonic() + 120.0
        if deadline is not None:
            ep_deadline = min(ep_deadline, deadline)
        try:
            upload_bytes_cos(
                client,
                bucket,
                obj_key,
                m4a_bytes,
                "audio/mp4",
                "public, max-age=5184000",
                max_attempts=1,
                deadline=ep_deadline,
                part_retries=2,
            )
        except TimeoutError as exc:
            return (
                audio_url,
                None,
                "budget_exceeded",
                f"{item.get('feedTitle')} | {item.get('title', '')[:45]}: {exc}",
            )
        except Exception as exc:
            return (
                audio_url,
                None,
                "cos_upload_failed",
                f"{item.get('feedTitle')} | {item.get('title', '')[:45]}: {exc}",
            )
        return (
            audio_url,
            cos_url,
            "ok",
            f"UPLOADED AUDIO (COS {bitrate}): {item.get('feedTitle')} | {obj_key} ({len(m4a_bytes) // 1024} KB vs {raw_size // 1024} KB raw)",
        )

    if to_process and ffmpeg_bin:
        consecutive_upload_failures = 0
        for idx_job, job in enumerate(to_process, 1):
            if _budget_exceeded(deadline):
                remaining = len(to_process) - idx_job + 1
                deferred += remaining
                log(f"Podcast Audio [COS]: time budget reached; deferring remaining {remaining} episodes.")
                break
            try:
                au, cos_url, status, msg = process_audio_job(job)
                if cos_url:
                    audio_map[au] = cos_url
                    uploaded += 1
                    consecutive_upload_failures = 0
                    if msg:
                        log(msg)
                elif status == "budget_exceeded":
                    deferred += 1
                    if msg:
                        log(f"WARN audio COS upload timeout: {msg}")
                        consecutive_upload_failures += 1
                elif status == "cos_upload_failed":
                    failed += 1
                    consecutive_upload_failures += 1
                    if msg:
                        log(f"WARN audio COS upload failed: {msg}")
                else:
                    failed += 1
                    if msg:
                        log(f"WARN {msg}")
            except Exception as exc:
                failed += 1
                log(f"WARN audio job exception: {exc}")

            if consecutive_upload_failures >= 2:
                remaining = len(to_process) - idx_job
                deferred += remaining
                log(
                    f"WARN Podcast Audio [COS]: circuit breaker tripped after {consecutive_upload_failures} "
                    f"consecutive COS upload failures; deferring remaining {remaining} episodes."
                )
                break

    for art in articles:
        au = (art.get("audioUrl") or "").strip()
        if au in audio_map:
            art["cosAudioUrl"] = audio_map[au]
        elif "cosAudioUrl" not in art:
            art["cosAudioUrl"] = ""

    log(
        f"Podcast Audio [COS]: total_selected={len(selected)}, reused={reused}, "
        f"uploaded={uploaded}, failed={failed}, deferred={deferred}"
    )


def sync_article_html_blobs(
    articles: List[Dict[str, Any]],
    client: Any,
    bucket: str,
    prefix: str,
    public_base: str,
    existing_keys: Set[str],
    dry_run: bool,
    deadline: Optional[float] = None,
) -> None:
    """Upload gzipped per-article HTML to articles/<guid20>.html and set contentUrl/hasContent."""
    jobs: List[Tuple[Dict[str, Any], str, str, bytes]] = []
    reused = 0
    for art in articles:
        html = (art.get("contentHtml") or "").strip()
        if not html:
            art["hasContent"] = False
            art["contentUrl"] = ""
            continue
        guid_seed = (art.get("guid") or art.get("link") or art.get("title") or "").encode("utf-8")
        guid20 = hashlib.sha256(guid_seed).hexdigest()[:20]
        rel_path = f"articles/{guid20}.html"
        obj_key = cos_object_key(prefix, rel_path)
        content_url = f"{public_base}/{rel_path}"
        if obj_key in existing_keys:
            art["hasContent"] = True
            art["contentUrl"] = content_url
            reused += 1
            continue
        art["hasContent"] = False
        art["contentUrl"] = ""
        gz = gzip.compress(html.encode("utf-8"), compresslevel=6)
        jobs.append((art, obj_key, content_url, gz))

    if dry_run:
        print(f"[DRY-RUN HTML] articles_with_html={reused + len(jobs)}, toUpload={len(jobs)}")
        return

    uploaded = 0
    failed = 0
    deferred = 0

    def upload_one(job: Tuple[Dict[str, Any], str, str, bytes]) -> Tuple[Dict[str, Any], Optional[str], str]:
        art, obj_key, content_url, gz = job
        if _budget_exceeded(deadline):
            return art, None, "deferred"
        upload_bytes_cos(
            client,
            bucket,
            obj_key,
            gz,
            "text/html; charset=utf-8",
            "public, max-age=86400",
            content_encoding="gzip",
            max_attempts=2,
            deadline=deadline,
        )
        return art, content_url, "uploaded"

    if jobs:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(upload_one, job) for job in jobs]
            for fut in as_completed(futs):
                try:
                    art, content_url, st = fut.result()
                    if content_url:
                        art["hasContent"] = True
                        art["contentUrl"] = content_url
                        uploaded += 1
                    elif st == "deferred":
                        deferred += 1
                    else:
                        failed += 1
                except Exception as exc:
                    failed += 1
                    log(f"WARN article HTML upload exception: {exc}")

    log(f"Article HTML [COS]: reused={reused}, uploaded={uploaded}, failed={failed}, deferred={deferred}")


_SNAPSHOT_AUDIO_EXT_RE = re.compile(r"\.(?:mp3|m4a|aac|ogg|wav|opus)(?:[?#].*)?$", re.IGNORECASE)
_SNAPSHOT_CHALLENGE_RE = re.compile(
    r"(?:just a moment|attention required|cf-browser-verification|verify you are human|access denied|enable cookies)",
    re.IGNORECASE,
)
_SNAPSHOT_BLOCKED_IFRAME_RE = re.compile(
    r"(?:youtube\.com|youtu\.be|vimeo\.com|spotify\.com|podcasts\.apple\.com|twitter\.com|x\.com|megaphone\.fm|transistor\.fm|simplecast\.com|doubleclick\.net|googlesyndication|googletagmanager)",
    re.IGNORECASE,
)
_SNAPSHOT_OVERLAY_RE = re.compile(
    r"(?:cookie|consent|gdpr|onetrust|cybot|subscribe-modal|paywall-modal|newsletter-popup)",
    re.IGNORECASE,
)
_SNAPSHOT_CSS_URL_RE = re.compile(r"""url\(\s*(['"]?)([^)'"]+)\1\s*\)""", re.IGNORECASE)
_SNAPSHOT_AT_RULE_RE = re.compile(
    r"""@(?:font-face\s*\{[^}]*\}|import\s+[^;]+;)""",
    re.IGNORECASE | re.DOTALL,
)


def _article_guid20(art: Dict[str, Any]) -> str:
    seed = (art.get("guid") or art.get("link") or art.get("title") or "").encode("utf-8")
    return hashlib.sha256(seed).hexdigest()[:20]


def _pick_snapshot_candidates(articles: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_feed: Dict[str, List[Dict[str, Any]]] = {}
    for art in articles:
        link = (art.get("link") or "").strip()
        if not link.startswith(("http://", "https://")) or _SNAPSHOT_AUDIO_EXT_RE.search(link):
            continue
        feed_title = (art.get("feedTitle") or "").strip() or "Feed"
        by_feed.setdefault(feed_title, []).append(art)
    for items in by_feed.values():
        items.sort(key=lambda x: int(x.get("pubTimeMs") or 0), reverse=True)
    ordered_feeds = sorted(by_feed.keys())
    selected: List[Dict[str, Any]] = []
    idx = 0
    while True:
        progressed = False
        for ft in ordered_feeds:
            items = by_feed[ft]
            if idx < len(items):
                progressed = True
                selected.append(items[idx])
        if not progressed:
            break
        idx += 1
    return selected


def _safe_urljoin(base: str, ref: str) -> str:
    from urllib.parse import urljoin

    try:
        return urljoin(base, ref)
    except Exception:
        return ""


def _inline_css_rules(raw_css: str, css_url: str) -> str:
    cleaned = _SNAPSHOT_AT_RULE_RE.sub("", raw_css)

    def repl(m: re.Match[str]) -> str:
        raw_ref = m.group(2).strip()
        if not raw_ref or raw_ref.startswith(("data:", "#", "about:")):
            return m.group(0)
        resolved = _safe_urljoin(css_url, raw_ref)
        return f'url("{resolved}")' if resolved else m.group(0)

    return _SNAPSHOT_CSS_URL_RE.sub(repl, cleaned)


def sync_origin_snapshots(
    articles: List[Dict[str, Any]],
    client: Any,
    bucket: str,
    prefix: str,
    public_base: str,
    existing_keys: Set[str],
    dry_run: bool,
    max_new_snapshots: int = 60,
    deadline: Optional[float] = None,
) -> None:
    """Fetch, sanitize, inline CSS & COS-mirror images for original webpages -> snapshots/<guid20>.html."""
    try:
        from bs4 import BeautifulSoup  # type: ignore
    except ImportError:
        print("WARN Origin Snapshots [COS]: bs4 not installed, skipping snapshots.")
        return

    from urllib.parse import urljoin

    ordered = _pick_snapshot_candidates(articles)
    pending: List[Tuple[Dict[str, Any], str, str, str, str]] = []
    reused = 0
    for art in ordered:
        link = (art.get("link") or "").strip()
        guid20 = _article_guid20(art)
        rel_path = f"snapshots/{guid20}.html"
        obj_key = cos_object_key(prefix, rel_path)
        snap_url = f"{public_base}/{rel_path}"
        if obj_key in existing_keys:
            art["snapshotUrl"] = snap_url
            reused += 1
            continue
        art["snapshotUrl"] = art.get("snapshotUrl", "")
        pending.append((art, link, rel_path, obj_key, snap_url))

    if dry_run:
        planned = min(len(pending), max(0, max_new_snapshots))
        print(
            f"[DRY-RUN SNAPSHOT] candidates={len(ordered)}, reused={reused}, "
            f"planned_new={planned}, deferred={max(0, len(pending) - planned)}"
        )
        return

    to_process = pending[: max(0, max_new_snapshots)]
    deferred = max(0, len(pending) - len(to_process))
    uploaded = 0
    skipped_quality = 0
    img_lock = threading.Lock()
    img_url_map: Dict[str, str] = {}

    def ensure_cos_image(orig_url: str, page_url: str) -> str:
        with img_lock:
            cached = img_url_map.get(orig_url)
        if cached is not None:
            return cached
        h = hashlib.sha256(orig_url.encode("utf-8")).hexdigest()[:16]
        rel_img = f"media/img/{h}.webp"
        img_key = cos_object_key(prefix, rel_img)
        cos_img = f"{public_base}/{rel_img}"
        if img_key in existing_keys:
            with img_lock:
                img_url_map[orig_url] = cos_img
            return cos_img
        cover_key = cos_object_key(prefix, f"media/covers/{h}.webp")
        if cover_key in existing_keys:
            cov_url = f"{public_base}/media/covers/{h}.webp"
            with img_lock:
                img_url_map[orig_url] = cov_url
            return cov_url
        raw_img = download_url_bytes(
            orig_url, max_bytes=8 * 1024 * 1024, timeout=6, referer=page_url, attempts=1
        )
        webp = transcode_image_to_webp(raw_img, 1000, 2000, quality=78, min_dim=48) if raw_img else None
        if not webp:
            with img_lock:
                img_url_map[orig_url] = ""
            return ""
        upload_bytes_cos(client, bucket, img_key, webp, "image/webp", "public, max-age=2592000", max_attempts=2, deadline=deadline)
        with img_lock:
            existing_keys.add(img_key)
            img_url_map[orig_url] = cos_img
        return cos_img

    def process_snapshot(job: Tuple[Dict[str, Any], str, str, str, str]) -> Tuple[Dict[str, Any], Optional[str], str]:
        art, page_url, _, obj_key, snap_url = job
        if _budget_exceeded(deadline):
            return art, None, "budget_exceeded"
        t0 = time.monotonic()
        html_bytes = download_url_bytes(page_url, max_bytes=2_500_000, timeout=10, attempts=1)
        if not html_bytes or len(html_bytes) < 400:
            return art, None, "download_failed"
        try:
            raw_html = html_bytes.decode("utf-8")
        except UnicodeDecodeError:
            raw_html = html_bytes.decode("latin-1", errors="ignore")

        try:
            soup = BeautifulSoup(raw_html, "lxml")
        except Exception:
            soup = BeautifulSoup(raw_html, "html.parser")

        title_text = (soup.title.string or "") if soup.title and soup.title.string else ""
        if _SNAPSHOT_CHALLENGE_RE.search(title_text):
            return art, None, "challenge_page"

        for tag in soup.find_all(["script", "noscript", "template"]):
            tag.decompose()

        for tag in list(soup.find_all(True)):
            if tag is None or getattr(tag, "attrs", None) is None:
                continue
            cls_attr = " ".join(tag.get("class") or []) if isinstance(tag.get("class"), list) else str(tag.get("class") or "")
            id_attr = str(tag.get("id") or "")
            if _SNAPSHOT_OVERLAY_RE.search(f"{cls_attr} {id_attr}") and tag.name not in ("html", "body", "main", "article"):
                tag.decompose()

        for ifr in list(soup.find_all("iframe")):
            src = (ifr.get("src") or ifr.get("data-src") or "").strip()
            if not src or _SNAPSHOT_BLOCKED_IFRAME_RE.search(src):
                ifr.decompose()

        visible_text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
        if len(visible_text) < 200 or _SNAPSHOT_CHALLENGE_RE.search(visible_text[:800]):
            return art, None, "short_or_blocked"

        if soup.head is None:
            head_tag = soup.new_tag("head")
            if soup.html is not None:
                soup.html.insert(0, head_tag)
            else:
                soup.insert(0, head_tag)
        if soup.body is None:
            return art, None, "missing_body"

        for a_tag in soup.find_all("a", href=True):
            href = (a_tag.get("href") or "").strip()
            if href and not href.startswith(("#", "mailto:", "tel:", "javascript:")):
                resolved_href = _safe_urljoin(page_url, href)
                if resolved_href:
                    a_tag["href"] = resolved_href

        # Inline up to 4 external stylesheets within 12s per-page budget
        css_links = [
            lnk for lnk in soup.find_all("link")
            if getattr(lnk, "attrs", None) is not None
            and any(str(r).lower() == "stylesheet" for r in (lnk.get("rel") or []))
            and (lnk.get("href") or "").strip()
        ]
        inlined_css = 0
        for lnk in css_links:
            href = _safe_urljoin(page_url, (lnk.get("href") or "").strip())
            if inlined_css < 4 and (time.monotonic() - t0) < 12.0 and not _budget_exceeded(deadline) and href.startswith(("http://", "https://")):
                css_raw = download_url_bytes(href, max_bytes=200 * 1024, timeout=4, referer=page_url, attempts=1)
                if css_raw:
                    css_text = _inline_css_rules(css_raw.decode("utf-8", errors="ignore"), href)
                    style_tag = soup.new_tag("style")
                    style_tag.string = css_text
                    lnk.replace_with(style_tag)
                    inlined_css += 1
                    continue
            lnk.decompose()

        # Mirror up to 8 visible images to COS WebP and remove overseas fallbacks
        mirrored_imgs = 0
        for img in soup.find_all("img"):
            if getattr(img, "attrs", None) is None:
                continue
            raw_src = (
                img.get("src")
                or img.get("data-src")
                or img.get("data-lazy-src")
                or img.get("data-original")
                or ""
            ).strip()
            if raw_src.startswith("data:image/"):
                continue
            abs_src = _safe_urljoin(page_url, raw_src) if raw_src else ""
            if abs_src.startswith(("http://", "https://")):
                low_src = abs_src.lower().split("?", 1)[0]
                if abs_src.startswith(public_base):
                    img["src"] = abs_src
                elif (
                    mirrored_imgs < 8
                    and (time.monotonic() - t0) < 12.0
                    and not _budget_exceeded(deadline)
                    and not low_src.endswith((".svg", ".ico"))
                ):
                    cos_img = ensure_cos_image(abs_src, page_url)
                    img["src"] = cos_img if cos_img else abs_src
                    if cos_img:
                        mirrored_imgs += 1
                else:
                    img["src"] = abs_src
            for attr in ("srcset", "data-src", "data-srcset", "data-lazy-src", "data-original"):
                if attr in img.attrs:
                    del img.attrs[attr]
            img["loading"] = "lazy"

        # Ensure UTF-8 & mobile viewport + overflow safety without breaking design
        if not soup.head.find("meta", attrs={"charset": True}):
            m_cs = soup.new_tag("meta", charset="utf-8")
            soup.head.insert(0, m_cs)
        if not soup.head.find("meta", attrs={"name": re.compile(r"^viewport$", re.IGNORECASE)}):
            m_vp = soup.new_tag("meta")
            m_vp["name"] = "viewport"
            m_vp["content"] = "width=device-width, initial-scale=1.0, maximum-scale=5.0"
            soup.head.append(m_vp)

        guard_style = soup.new_tag("style", id="prism-snapshot-guard")
        guard_style.string = (
            "html,body{max-width:100vw!important;overflow-x:hidden!important;}"
            "img,video,table,pre{max-width:100%!important;}"
            "img{height:auto!important;}"
        )
        soup.head.append(guard_style)
        soup.body["data-prism-snapshot"] = "1"

        out_bytes = str(soup).encode("utf-8")
        if len(out_bytes) > 1_200_000:
            return art, None, "too_large"

        if _budget_exceeded(deadline):
            return art, None, "budget_exceeded"
        gz = gzip.compress(out_bytes, compresslevel=6)
        upload_bytes_cos(
            client,
            bucket,
            obj_key,
            gz,
            "text/html; charset=utf-8",
            "public, max-age=86400",
            content_encoding="gzip",
            max_attempts=2,
            deadline=deadline,
        )
        return art, snap_url, f"ok({len(gz) // 1024}KB)"

    if to_process:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(process_snapshot, job) for job in to_process]
            for fut in as_completed(futs):
                try:
                    art, snap_url, status = fut.result()
                    if snap_url:
                        art["snapshotUrl"] = snap_url
                        uploaded += 1
                    elif status == "budget_exceeded":
                        deferred += 1
                    else:
                        skipped_quality += 1
                except Exception as exc:
                    skipped_quality += 1
                    log(f"WARN snapshot exception: {exc}")

    log(
        f"Origin Snapshots [COS]: candidates={len(ordered)}, reused={reused}, "
        f"uploaded={uploaded}, skipped={skipped_quality}, deferred={deferred}"
    )


def sync_to_cos(
    repo_root: Path,
    dry_run: bool,
    max_new_audio: int = 25,
    max_new_snapshots: int = 60,
    time_budget_sec: int = 900,
    verify_books_sha: bool = False,
) -> None:
    run_start = time.monotonic()
    enrichment_deadline: Optional[float] = None
    if time_budget_sec > 0:
        overall_deadline = run_start + time_budget_sec
        enrichment_deadline = max(run_start + 60.0, overall_deadline - 360.0)

    def stage_deadline(cap_sec: float) -> Optional[float]:
        if enrichment_deadline is None:
            return None
        return min(enrichment_deadline, time.monotonic() + cap_sec)

    configure_cos_no_proxy()
    cfg = resolve_cos_config(dry_run=dry_run)
    prefix = cfg["prefix"]
    public_base = cfg["public_base"]

    client = None
    existing_keys: Set[str] = set()
    existing_books_sizes: Dict[str, int] = {}
    if not dry_run:
        secret_id = os.environ.get("COS_SECRET_ID", "").strip()
        secret_key = os.environ.get("COS_SECRET_KEY", "").strip()
        if not secret_id or not secret_key:
            raise SystemExit("COS_SECRET_ID and COS_SECRET_KEY are required.")
        from qcloud_cos import CosConfig, CosS3Client  # type: ignore

        cos_cfg_kwargs: Dict[str, Any] = {
            "Region": cfg["region"],
            "SecretId": secret_id,
            "SecretKey": secret_key,
            "Timeout": 35,
        }
        if cfg.get("upload_endpoint"):
            cos_cfg_kwargs["Endpoint"] = cfg["upload_endpoint"]
        client = CosS3Client(CosConfig(**cos_cfg_kwargs))
        try:
            from requests.adapters import HTTPAdapter  # type: ignore

            adapter = HTTPAdapter(pool_connections=32, pool_maxsize=32)
            client._session.mount("https://", adapter)
            client._session.mount("http://", adapter)
        except Exception:
            pass
        try:
            import certifi  # type: ignore
            ca_bundle = certifi.where()
            if ca_bundle and os.path.exists(ca_bundle):
                client._session.trust_env = False
                client._session.verify = ca_bundle
        except Exception:
            pass

        log("Stage 0: ensure lifecycle & list existing COS keys...", run_start)
        ensure_cos_lifecycle(client, cfg["bucket"], prefix)
        media_prefix = cos_object_key(prefix, "media/")
        articles_prefix = cos_object_key(prefix, "articles/")
        snapshots_prefix = cos_object_key(prefix, "snapshots/")
        books_prefix = cos_object_key(prefix, "books/")
        existing_keys.update(list_existing_keys(client, cfg["bucket"], media_prefix))
        existing_keys.update(list_existing_keys(client, cfg["bucket"], articles_prefix))
        existing_keys.update(list_existing_keys(client, cfg["bucket"], snapshots_prefix))
        existing_books_sizes = list_existing_keys_with_size(client, cfg["bucket"], books_prefix)
        log(
            f"Existing COS cache objects: media/articles/snapshots={len(existing_keys)}, "
            f"books={len(existing_books_sizes)}",
            run_start,
        )

    # 1. Process curated_articles.json in-memory to accelerate covers, body imgs, hot HBR audio, and per-article HTML
    curated_path = repo_root / "curated_articles.json"
    rewritten_curated_bytes: Optional[bytes] = None
    rewritten_index_bytes: Optional[bytes] = None

    if curated_path.is_file():
        payload_obj = json.loads(curated_path.read_text(encoding="utf-8"))
        articles = payload_obj.get("articles") or []
        log("Stage 1: sync_media_images...", run_start)
        sync_media_images(
            articles,
            client,
            cfg["bucket"],
            prefix,
            public_base,
            existing_keys,
            dry_run,
            deadline=stage_deadline(150.0),
        )
        log("Stage 2: sync_hot_podcast_audio...", run_start)
        sync_hot_podcast_audio(
            articles,
            client,
            cfg["bucket"],
            prefix,
            public_base,
            existing_keys,
            dry_run,
            max_new_audio=max_new_audio,
            deadline=stage_deadline(240.0),
        )
        log("Stage 3: sync_article_html_blobs...", run_start)
        sync_article_html_blobs(
            articles,
            client,
            cfg["bucket"],
            prefix,
            public_base,
            existing_keys,
            dry_run,
            deadline=stage_deadline(150.0),
        )
        log("Stage 4: sync_origin_snapshots...", run_start)
        sync_origin_snapshots(
            articles,
            client,
            cfg["bucket"],
            prefix,
            public_base,
            existing_keys,
            dry_run,
            max_new_snapshots=max_new_snapshots,
            deadline=stage_deadline(180.0),
        )

        rewritten_curated_bytes = json.dumps(payload_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

        index_articles = []
        for item in articles:
            entry = {k: v for k, v in item.items() if k != "contentHtml"}
            entry["hasContent"] = bool(item.get("hasContent"))
            entry["contentUrl"] = item.get("contentUrl", "")
            entry["cosAudioUrl"] = item.get("cosAudioUrl", "")
            entry["snapshotUrl"] = item.get("snapshotUrl", "")
            index_articles.append(entry)
        sources_meta = []
        sources_cfg_path = repo_root / "scripts" / "relay_sources.json"
        if sources_cfg_path.is_file():
            try:
                cfg_sources = json.loads(sources_cfg_path.read_text(encoding="utf-8")).get("sources") or []
                for src in cfg_sources:
                    xml_u = (src.get("xmlUrl") or "").strip()
                    src_title = (src.get("title") or "").strip()
                    matched = [
                        a for a in index_articles
                        if (a.get("feedXmlUrl") or "").strip().rstrip("/").lower() == xml_u.rstrip("/").lower()
                        or (a.get("feedTitle") or "").strip().lower() == src_title.lower()
                    ]
                    matched.sort(key=lambda a: a.get("pubTimeMs", 0), reverse=True)
                    sources_meta.append({
                        "title": src_title,
                        "groupName": (src.get("groupName") or "").strip(),
                        "xmlUrl": xml_u,
                        "htmlUrl": (src.get("htmlUrl") or "").strip(),
                        "articleCount": len(matched),
                        "isPodcast": any(a.get("isPodcast") for a in matched) or (src.get("groupName") == "播客"),
                        "hasCosAudio": any(bool((a.get("cosAudioUrl") or "").strip()) for a in matched),
                        "hasOfflineCount": sum(1 for a in matched if a.get("hasContent")),
                        "latestTitle": matched[0].get("title", "") if matched else "",
                        "latestPubDate": matched[0].get("pubDate", "") if matched else "",
                    })
            except Exception:
                sources_meta = []

        index_obj = {
            "version": payload_obj.get("version", 1),
            "updatedAt": payload_obj.get("updatedAt", ""),
            "feedTitle": payload_obj.get("feedTitle", "PrismRead 文章中转"),
            "groupName": payload_obj.get("groupName", "文章中转"),
            "totalArticles": len(index_articles),
            "groups": payload_obj.get("groups") or [],
            "sources": sources_meta,
            "articles": index_articles,
        }
        rewritten_index_bytes = json.dumps(index_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    # 2. Upload root files and books/
    log("Stage 5: upload root JSON & books/...", run_start)
    raw_rel_paths = collect_sync_files(repo_root)
    priority_order = ["index.json", "manifest.json", "index.html", "books/catalog.json", "curated_articles.json"]
    rel_paths = [p for p in priority_order if p in raw_rel_paths] + [p for p in raw_rel_paths if p not in priority_order]
    uploaded = 0
    skipped = 0

    for rel_path in rel_paths:
        object_key = cos_object_key(prefix, rel_path)
        content_encoding: Optional[str] = None
        if rel_path == "curated_articles.json" and rewritten_curated_bytes is not None:
            payload = gzip.compress(rewritten_curated_bytes, compresslevel=6)
            content_encoding = "gzip"
        elif rel_path == "index.json" and rewritten_index_bytes is not None:
            payload = gzip.compress(rewritten_index_bytes, compresslevel=6)
            content_encoding = "gzip"
        else:
            payload, content_encoding = prepare_payload(repo_root, rel_path, public_base)

        sha256 = hashlib.sha256(payload).hexdigest()
        ctype, cache_ctrl = content_headers(rel_path)

        if dry_run:
            enc_info = f", {content_encoding}" if content_encoding else ""
            print(f"[DRY-RUN COS] {rel_path} -> {object_key} ({len(payload)} bytes, {ctype}{enc_info})")
            uploaded += 1
            continue

        assert client is not None
        if is_binary_asset(rel_path):
            if not verify_books_sha:
                if object_key in existing_books_sizes and existing_books_sizes[object_key] == len(payload):
                    skipped += 1
                    continue
            elif object_key in existing_books_sizes:
                try:
                    head = client.head_object(Bucket=cfg["bucket"], Key=object_key)
                    head_ci = {str(k).lower(): str(v) for k, v in head.items()}
                    remote_sha = head_ci.get("x-cos-meta-sha256", "").strip().lower()
                    if remote_sha == sha256:
                        skipped += 1
                        continue
                except Exception:
                    pass

        is_critical = rel_path in CRITICAL_ROOT_FILES
        upload_bytes_cos(
            client,
            cfg["bucket"],
            object_key,
            payload,
            ctype,
            cache_ctrl,
            content_encoding=content_encoding,
            sha256=sha256,
            max_attempts=3 if is_critical else 2,
            deadline=None,
            part_retries=4 if is_critical else 2,
        )
        log(f"UPLOADED (COS): {object_key} ({len(payload)} bytes)", run_start)
        uploaded += 1

    log(f"Summary [COS]: uploaded={uploaded}, skipped={skipped}", run_start)
    log(f"Index URL: {public_base}/index.json")
    log(f"Feed URL: {public_base}/curated_articles.json")
    log(f"Books Catalog URL: {public_base}/books/catalog.json")


def main() -> None:
    try:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(line_buffering=True)
    except Exception:
        pass
    parser = argparse.ArgumentParser(description="Sync PrismRead feed, media, audio, and books/ to OSS or COS.")
    parser.add_argument("--provider", choices=("oss", "cos"), required=True)
    parser.add_argument("--dry-run", action="store_true", help="Print planned uploads without calling cloud APIs.")
    parser.add_argument(
        "--max-new-audio",
        type=int,
        default=25,
        help="Max newly transcoded podcast episodes per run (default: 25).",
    )
    parser.add_argument(
        "--max-new-snapshots",
        type=int,
        default=60,
        help="Max newly archived original-webpage HTML snapshots per run (default: 60).",
    )
    parser.add_argument(
        "--time-budget-sec",
        type=int,
        default=900,
        help="Total COS sync time budget in seconds (0 disables budget; default: 900).",
    )
    parser.add_argument(
        "--verify-books-sha",
        action="store_true",
        help="Verify SHA-256 metadata via head_object for books/ assets instead of fast size check.",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    if args.provider == "oss":
        sync_to_oss(repo_root, args.dry_run)
    else:
        sync_to_cos(
            repo_root,
            args.dry_run,
            max_new_audio=args.max_new_audio,
            max_new_snapshots=args.max_new_snapshots,
            time_budget_sec=args.time_budget_sec,
            verify_books_sha=args.verify_books_sha,
        )


if __name__ == "__main__":
    main()
