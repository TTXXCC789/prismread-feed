#!/usr/bin/env python3
"""
PrismRead 文章中转抓取、正文清洗与全文补全脚本
将 RSS 与 Atom 源抓回并生成与 PrismRead 客户端同构的 curated_articles.json，
供自动化工作流中转分发。
"""

from __future__ import annotations

import argparse
import concurrent.futures
import email.utils
import hashlib
import html
import io
import json
import os
import posixpath
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup, Tag

USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Mobile Safari/537.36"
)

MAX_CONTENT_HTML_CHARS = 80_000
MAX_FULLTEXT_BACKFILL_PER_SOURCE = 8
MIN_FULLTEXT_WORDS_THRESHOLD = 140
MIN_NON_PODCAST_ADMISSION_WORDS = 100
MIN_EPUB_ARTICLE_WORDS = 120
DEFAULT_MEDIA_PUBLIC_BASE = "https://prismread-1475116911.cos.ap-shanghai.myqcloud.com/prismread"
DEFAULT_RSSHUB_BASE_URLS = (
    "https://rsshub.app",
    "https://rsshub.rssforever.com",
    "https://hub.slarker.me",
)
PAYWALL_MARKERS = (
    "this content is locked",
    "please login or become a member",
    "subscribe to continue reading",
    "sign in to continue reading",
    "this post is for paid subscribers",
    "this article is for subscribers",
    "become a paid subscriber to read",
    "keep reading with a",
    "upgrade to paid to read",
)
PAYWALL_TAIL_MARKERS = (
    "read the rest of this story",
    "this post is for paid subscribers",
    "become a paid subscriber",
    "subscribe to continue reading",
    "sign in to continue reading",
    "this article is for subscribers",
)
EPUB_SKIP_PATH_KEYWORDS = (
    "cover",
    "book_toc",
    "ad_page",
    "titlepage",
    "masthead",
    "copyright",
    "toc.xhtml",
    "toc.html",
)
EPUB_SKIP_TITLE_KEYWORDS = (
    "table of contents",
    "cover",
    "cartoon:",
    "copyright",
    "masthead",
)
EPUB_AD_IMAGE_KEYWORDS = (
    "en_dic",
    "duolingo",
    "notability",
    "masthead",
    "qrcode",
    "wechat",
    "awesome-english-ebooks",
    "static_images/cover",
    "ad_page",
)
EPUB_PROMO_TEXT_KEYWORDS = (
    "关注公众号",
    "微信公众号",
    "awesome-english-ebooks",
    "扫码关注",
    "仅供学习交流",
    "请勿用于商业",
)
ISSUE_DATE_RE = re.compile(r"(\d{4})[._-](\d{2})[._-](\d{2})")
MAGAZINE_TITLE_SUFFIX_RE = re.compile(
    r"\s*\|\s*(?:WIRED|The Economist|The New Yorker|The Atlantic)\s*$",
    re.IGNORECASE,
)

BLOCKED_IMAGE_SUBSTRINGS = (
    "/_/stat",
    "feedburner.com/~r/",
    "feedburner.com/~ff/",
    "feedsportal",
    "doubleclick",
    "google-analytics",
    "googletagmanager",
    "pixel",
    "spacer",
    "1x1",
    "beacon",
    "gravatar.com/avatar",
    "s.w.org/images/core/emoji",
    "twemoji",
    "wp-smiley",
    "facebook.com/tr",
    "scorecardresearch",
    "quantserve",
)

NON_IMAGE_MEDIA_RE = re.compile(
    r"\.(mp3|m4a|aac|ogg|wav|flac|mp4|mov|webm|m3u8)(\?.*)?$",
    re.IGNORECASE,
)
AUDIO_EXT_RE = re.compile(
    r"\.(mp3|m4a|aac|ogg|opus|wav|flac)(?:[?#].*)?$",
    re.IGNORECASE,
)
WORD_TOKEN_RE = re.compile(r"[A-Za-z0-9'’-]+")


def make_soup(markup: str) -> BeautifulSoup:
    for parser in ("lxml", "html.parser"):
        try:
            return BeautifulSoup(markup, parser)
        except Exception:
            continue
    return BeautifulSoup(markup, "html.parser")


def fetch_url_bytes(
    url: str,
    timeout: int = 30,
    extra_headers: dict[str, str] | None = None,
) -> bytes:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
    }
    parsed_host = urllib.parse.urlparse(url).netloc.lower()
    if parsed_host == "api.github.com":
        headers["Accept"] = "application/vnd.github+json"
        token = (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or "").strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def fetch_url_text(url: str, timeout: int = 20) -> str:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": (
                "application/rss+xml, application/atom+xml, application/xml, "
                "text/xml, text/html, application/xhtml+xml, */*"
            ),
            "Accept-Language": "en-US,en;q=0.9",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        charset = resp.headers.get_content_charset() or "utf-8"
        try:
            return raw.decode(charset, errors="replace")
        except LookupError:
            return raw.decode("utf-8", errors="replace")


def resolve_rsshub_base_urls(
    cfg_urls: list[str] | None = None,
    cli_urls: list[str] | None = None,
) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    env_raw = (os.environ.get("RSSHUB_BASE_URLS") or "").strip()
    candidates: list[str] = []
    if cli_urls:
        candidates.extend(cli_urls)
    if env_raw:
        candidates.extend(env_raw.split(","))
    if cfg_urls:
        candidates.extend(cfg_urls)
    candidates.extend(DEFAULT_RSSHUB_BASE_URLS)
    for item in candidates:
        clean = (item or "").strip().rstrip("/")
        if not clean or not clean.startswith(("http://", "https://")):
            continue
        if clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return ordered


def fetch_rsshub_xml(
    route: str,
    base_urls: list[str],
    timeout: int = 20,
) -> tuple[str, str]:
    clean_route = (route or "").strip()
    if not clean_route:
        raise ValueError("Empty RSSHub route")
    if not clean_route.startswith("/"):
        clean_route = "/" + clean_route
    errors: list[str] = []
    for base in base_urls:
        url = f"{base.rstrip('/')}{clean_route}"
        try:
            text = fetch_url_text(url, timeout=timeout)
            stripped = (text or "").lstrip()
            if stripped and (
                "<rss" in stripped[:600].lower()
                or "<feed" in stripped[:600].lower()
                or "<item" in stripped[:4000].lower()
                or "<entry" in stripped[:4000].lower()
            ):
                return text, url
            errors.append(f"{base}: invalid XML feed")
        except Exception as exc:
            errors.append(f"{base}: {str(exc)[:80]}")
    raise RuntimeError(f"All RSSHub instances failed for {clean_route}: {'; '.join(errors[:3])}")


def local_name(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[1].lower()
    if ":" in tag:
        return tag.rsplit(":", 1)[1].lower()
    return tag.lower()


def elem_text(el: Tag | ET.Element | None) -> str:
    if el is None:
        return ""
    if isinstance(el, ET.Element):
        return "".join(el.itertext()).strip()
    return el.get_text(" ", strip=True)


def clean_plain_text(raw_html: str) -> str:
    if not raw_html:
        return ""
    soup = make_soup(raw_html)
    text = soup.get_text(" ", strip=True)
    text = html.unescape(text)
    return re.sub(r"\s+", " ", text).strip()


def count_english_words(raw_html: str, fallback: str = "") -> int:
    plain = clean_plain_text(raw_html) or fallback
    if not plain:
        return 0
    return len(WORD_TOKEN_RE.findall(plain))


def resolve_url(raw_url: str, base_url: str) -> str:
    trimmed = (raw_url or "").strip()
    if not trimmed:
        return ""
    lower = trimmed.lower()
    if lower.startswith(("data:", "javascript:", "about:")):
        return ""
    if trimmed.startswith("//"):
        return "https:" + trimmed
    if trimmed.startswith(("http://", "https://")):
        return trimmed
    try:
        return urllib.parse.urljoin(base_url, trimmed)
    except Exception:
        return ""


def upgrade_image_url(url: str) -> str:
    return url or ""


def extract_same_host_link_from_html(raw_html: str, base_url: str) -> str:
    if not raw_html or not base_url:
        return ""
    host = urllib.parse.urlparse(base_url).netloc.lower().removeprefix("www.")
    if not host:
        return ""
    for cand in re.findall(r"https?://[^\s\"'<>\\\u2060]+", html.unescape(raw_html)):
        clean = cand.rstrip(".,;:)")
        if NON_IMAGE_MEDIA_RE.search(clean):
            continue
        c_host = urllib.parse.urlparse(clean).netloc.lower().removeprefix("www.")
        if c_host == host or c_host.endswith("." + host):
            return clean
    return ""


def is_valid_image_url(url: str, img_tag: Tag | None = None) -> bool:
    lower = url.lower()
    if not lower.startswith(("http://", "https://")):
        return False
    if NON_IMAGE_MEDIA_RE.search(lower):
        return False
    path_only = lower.split("?", 1)[0].split("#", 1)[0]
    if path_only.endswith((".ico", ".svg")):
        return False
    if any(sub in lower for sub in BLOCKED_IMAGE_SUBSTRINGS):
        return False
    if img_tag is not None:
        for attr in ("width", "height"):
            val = (img_tag.get(attr) or "").strip()
            m = re.match(r"^\d+", val)
            if m and int(m.group(0)) <= 48:
                return False
        style = (img_tag.get("style") or "").lower().replace(" ", "")
        if "display:none" in style or "width:1px" in style or "height:1px" in style:
            return False
    return True


def sanitize_html_fragment(raw_html: str, base_url: str) -> tuple[str, str]:
    if not raw_html or not raw_html.strip():
        return "", ""
    soup = make_soup(raw_html)

    for bad_tag in soup.find_all(["script", "style", "noscript", "iframe", "form", "svg", "button"]):
        bad_tag.decompose()

    # 移除分享栏、广告容器及无障碍隐藏节点
    for tag in list(soup.find_all(True)):
        if not isinstance(tag, Tag) or tag.attrs is None:
            continue
        cls = " ".join(tag.get("class") or []).lower()
        tid = (tag.get("id") or "").lower()
        if any(k in cls or k in tid for k in ("share", "social", "newsletter", "subscribe", "related-posts", "ad-container", "feedflare")):
            tag.decompose()

    first_img = ""
    for img in list(soup.find_all("img")):
        if not isinstance(img, Tag):
            continue
        cand = ""
        for attr in ("src", "data-src", "data-original", "data-lazy-src", "data-actualsrc", "data-url"):
            val = (img.get(attr) or "").strip()
            if val:
                cand = val
                break
        if not cand and img.get("srcset"):
            first_entry = str(img.get("srcset")).split(",")[0].strip()
            cand = first_entry.split()[0] if first_entry else ""

        resolved = resolve_url(cand, base_url)
        if not resolved or not is_valid_image_url(resolved, img):
            img.decompose()
            continue

        img["src"] = resolved
        img["loading"] = "lazy"
        for lazy_attr in ("data-src", "data-original", "data-lazy-src", "data-actualsrc", "srcset", "data-srcset"):
            if lazy_attr in img.attrs:
                del img.attrs[lazy_attr]
        if not first_img:
            first_img = resolved

    for a in soup.find_all("a"):
        href = (a.get("href") or "").strip()
        if href:
            resolved_href = resolve_url(href, base_url)
            if resolved_href:
                a["href"] = resolved_href

    body = soup.body
    cleaned = "".join(str(child) for child in (body.children if body else soup.children)).strip()
    if len(cleaned) > MAX_CONTENT_HTML_CHARS:
        cleaned = cleaned[:MAX_CONTENT_HTML_CHARS]
    return cleaned, first_img


def parse_pub_date(raw_date: str) -> tuple[str, int]:
    raw = (raw_date or "").strip()
    dt: datetime | None = None
    if raw:
        try:
            dt = email.utils.parsedate_to_datetime(raw)
        except Exception:
            dt = None
        if dt is None:
            iso_cand = raw.replace("Z", "+00:00")
            try:
                dt = datetime.fromisoformat(iso_cand)
            except Exception:
                dt = None
        if dt is None:
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%a, %d %b %Y %H:%M:%S %Z"):
                try:
                    dt = datetime.strptime(raw, fmt)
                    break
                except Exception:
                    continue

    if dt is None:
        dt = datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    epoch_ms = int(dt.timestamp() * 1000)
    date_str = dt.astimezone(timezone(offset=datetime.now().astimezone().utcoffset() or timezone.utc.utcoffset(None))).strftime("%Y-%m-%d %H:%M")
    return date_str, epoch_ms


def fetch_full_article_html(article_url: str, timeout: int = 12) -> tuple[str, str]:
    """当 RSS 仅提供短摘要时，抓取原文网页 <article>/<main> 正文段落回填。"""
    if not article_url.startswith(("http://", "https://")):
        return "", ""
    html_text = fetch_url_text(article_url, timeout=timeout)
    soup = make_soup(html_text)

    og_img = ""
    for selector in (
        'meta[property="og:image:secure_url"]',
        'meta[property="og:image"]',
        'meta[name="twitter:image"]',
    ):
        tag = soup.select_one(selector)
        if tag and tag.get("content"):
            resolved = resolve_url(str(tag["content"]), article_url)
            if resolved and is_valid_image_url(resolved):
                og_img = resolved
                break

    for noise in soup.find_all(["script", "style", "noscript", "nav", "header", "footer", "aside", "form", "svg"]):
        noise.decompose()

    container = soup.find("article") or soup.find("main")
    if container is None:
        best_div = None
        best_score = 0
        for div in soup.find_all(["div", "section"]):
            p_len = sum(len(p.get_text(strip=True)) for p in div.find_all("p", recursive=False))
            if p_len > best_score:
                best_score = p_len
                best_div = div
        container = best_div or soup.body

    if container is None:
        return "", og_img

    blocks: list[str] = []
    for node in container.find_all(["h2", "h3", "h4", "p", "blockquote", "ul", "ol", "figure"]):
        # 避免 nested tag 重复输出
        if node.find_parent(["blockquote", "ul", "ol", "figure"]) is not None:
            continue
        text = node.get_text(" ", strip=True)
        if node.name != "figure" and len(text) < 20 and node.name == "p":
            continue
        blocks.append(str(node))

    if not blocks:
        return "", og_img

    cleaned_html, body_img = sanitize_html_fragment("\n".join(blocks), article_url)
    return cleaned_html, (og_img or body_img)


def is_paywalled_or_locked_article(cleaned_html: str, word_count: int) -> bool:
    plain = clean_plain_text(cleaned_html).lower()
    if not plain:
        return True
    tail = plain[-280:]
    if any(marker in tail for marker in PAYWALL_TAIL_MARKERS):
        return True
    if word_count >= 300:
        return False
    return any(marker in plain for marker in PAYWALL_MARKERS)


def is_locked_entry(el: ET.Element) -> bool:
    if (el.attrib.get("locked") or "").lower() == "true":
        return True
    for child in el.iter():
        if local_name(child.tag) == "premium" and (child.attrib.get("locked") or "").lower() == "true":
            return True
    return False


def find_children_by_local(parent: ET.Element, name: str) -> list[ET.Element]:
    return [child for child in list(parent) if local_name(child.tag) == name]


def first_child_text(parent: ET.Element, names: tuple[str, ...]) -> str:
    for target in names:
        for child in list(parent):
            if local_name(child.tag) == target:
                txt = elem_text(child)
                if txt:
                    return txt
    return ""


def parse_feed_items(source: dict[str, Any], xml_text: str) -> list[dict[str, Any]]:
    root = ET.fromstring(xml_text.encode("utf-8") if isinstance(xml_text, str) else xml_text)
    max_items = int(source.get("maxItems") or 12)
    fetch_full = bool(source.get("fetchFullText", False))
    min_admission_words = int(source.get("minWords") or MIN_NON_PODCAST_ADMISSION_WORDS)
    feed_title = source["title"]
    group_name = source["groupName"]
    base_url = source.get("htmlUrl") or source["xmlUrl"]

    # 1. 提取频道图标/封面兜底
    channel_artwork = ""
    channel_el = next((c for c in root.iter() if local_name(c.tag) == "channel"), None)
    header_parent = channel_el if channel_el is not None else root
    for child in list(header_parent):
        ln = local_name(child.tag)
        if ln in ("item", "entry"):
            continue
        if ln == "image":
            href = child.attrib.get("href") or first_child_text(child, ("url",))
            resolved = resolve_url(href, base_url)
            if resolved and is_valid_image_url(resolved):
                channel_artwork = resolved
                break

    # 2. 解析 RSS <item> 或 Atom <entry>
    rss_items = [el for el in root.iter() if local_name(el.tag) == "item"]
    is_atom = False
    if not rss_items:
        rss_items = [el for el in root.iter() if local_name(el.tag) == "entry"]
        is_atom = True

    parsed_articles: list[dict[str, Any]] = []
    backfill_used = 0

    for item in rss_items:
        if len(parsed_articles) >= max_items:
            break
        if is_locked_entry(item):
            continue

        title = clean_plain_text(first_child_text(item, ("title",))) or "(Untitled)"
        link = ""
        audio_url = ""
        item_image = ""
        is_podcast = "播客" in feed_title or "podcast" in feed_title.lower() or "hbr" in group_name.lower()

        if is_atom:
            for link_el in find_children_by_local(item, "link"):
                rel = (link_el.attrib.get("rel") or "alternate").lower()
                href = (link_el.attrib.get("href") or "").strip()
                ltype = (link_el.attrib.get("type") or "").lower()
                if rel == "enclosure":
                    if ltype.startswith("audio/") or (
                        not ltype.startswith("video/") and AUDIO_EXT_RE.search(href)
                    ):
                        audio_url = audio_url or resolve_url(href, base_url)
                        is_podcast = True
                    elif ltype.startswith("image/") and not item_image:
                        cand = resolve_url(href, base_url)
                        if cand and is_valid_image_url(cand):
                            item_image = cand
                elif rel in ("alternate", "") and href and not link:
                    link = resolve_url(href, base_url)
            raw_content = first_child_text(item, ("content", "encoded", "summary"))
            raw_summary = first_child_text(item, ("summary", "content"))
            raw_date = first_child_text(item, ("published", "updated"))
            raw_guid = first_child_text(item, ("id",)) or link
        else:
            link = resolve_url(first_child_text(item, ("link",)), base_url)
            for enc in find_children_by_local(item, "enclosure"):
                enc_url = (enc.attrib.get("url") or "").strip()
                enc_type = (enc.attrib.get("type") or "").lower()
                if enc_type.startswith("audio/") or (
                    not enc_type.startswith("video/") and AUDIO_EXT_RE.search(enc_url)
                ):
                    audio_url = audio_url or resolve_url(enc_url, base_url)
                    is_podcast = True
                elif enc_type.startswith("image/") and not item_image:
                    cand = resolve_url(enc_url, base_url)
                    if cand and is_valid_image_url(cand):
                        item_image = cand
            raw_content = first_child_text(item, ("encoded", "description"))
            raw_summary = first_child_text(item, ("description", "encoded"))
            raw_date = first_child_text(item, ("pubdate", "date"))
            raw_guid = first_child_text(item, ("guid",)) or link

        for child in item.iter():
            ln = local_name(child.tag)
            if ln in ("thumbnail", "content") and "media" in child.tag.lower():
                m_url = (child.attrib.get("url") or "").strip()
                m_type = (child.attrib.get("type") or "").lower()
                if m_type.startswith("audio/") or (
                    not m_type.startswith("video/") and AUDIO_EXT_RE.search(m_url)
                ):
                    audio_url = audio_url or resolve_url(m_url, base_url)
                    is_podcast = True
                elif not item_image and m_url:
                    cand = resolve_url(m_url, base_url)
                    if cand and is_valid_image_url(cand):
                        item_image = cand
            elif ln == "image" and "itunes" in child.tag.lower():
                href = (child.attrib.get("href") or "").strip()
                if not item_image and href:
                    cand = resolve_url(href, base_url)
                    if cand and is_valid_image_url(cand):
                        item_image = cand

        if not link:
            link = extract_same_host_link_from_html(raw_content or raw_summary, base_url)
        if not link and audio_url:
            link = audio_url

        guid = (raw_guid or "").strip()
        if not guid:
            guid = hashlib.sha256(f"{source['xmlUrl']}|{title}".encode("utf-8")).hexdigest()[:24]

        article_base = link or base_url
        cleaned_html, first_body_img = sanitize_html_fragment(raw_content, article_base)
        summary_plain = clean_plain_text(raw_summary or cleaned_html)[:280]
        word_count = count_english_words(cleaned_html, summary_plain)

        if (
            fetch_full
            and not is_podcast
            and word_count < MIN_FULLTEXT_WORDS_THRESHOLD
            and link.startswith(("http://", "https://"))
            and backfill_used < MAX_FULLTEXT_BACKFILL_PER_SOURCE
        ):
            backfill_used += 1
            try:
                full_html, og_img = fetch_full_article_html(link, timeout=12)
                if count_english_words(full_html) > word_count:
                    cleaned_html = full_html
                    word_count = count_english_words(cleaned_html, summary_plain)
                if og_img and not item_image:
                    item_image = og_img
            except Exception:
                pass

        if not cleaned_html and summary_plain:
            cleaned_html = f"<p>{html.escape(summary_plain)}</p>"

        if not (cleaned_html or "").strip() and not audio_url:
            continue
        if not is_podcast and not audio_url:
            final_words = count_english_words(cleaned_html, summary_plain)
            if is_paywalled_or_locked_article(cleaned_html, final_words) or final_words < min_admission_words:
                continue

        final_image = upgrade_image_url(item_image or first_body_img or channel_artwork)
        pub_date_text, pub_time_ms = parse_pub_date(raw_date)

        parsed_articles.append(
            {
                "guid": guid,
                "feedXmlUrl": source["xmlUrl"],
                "feedTitle": feed_title,
                "groupName": group_name,
                "title": title,
                "link": link or guid,
                "summary": summary_plain,
                "contentHtml": cleaned_html,
                "pubDate": pub_date_text,
                "pubTimeMs": pub_time_ms,
                "imageUrl": final_image,
                "isPodcast": bool(is_podcast or audio_url),
                "audioUrl": audio_url,
                "wordCount": word_count,
            }
        )

    return parsed_articles


def _extract_issue_date(issue_name: str) -> datetime | None:
    m = ISSUE_DATE_RE.search(issue_name or "")
    if not m:
        return None
    try:
        return datetime(
            int(m.group(1)),
            int(m.group(2)),
            int(m.group(3)),
            8,
            0,
            tzinfo=timezone.utc,
        )
    except ValueError:
        return None


def _convert_image_to_webp_bytes(raw_bytes: bytes, max_width: int = 800) -> bytes | None:
    if not raw_bytes or len(raw_bytes) < 1024:
        return None
    try:
        from PIL import Image  # type: ignore

        with Image.open(io.BytesIO(raw_bytes)) as img:
            img = img.convert("RGB")
            if img.width > max_width:
                ratio = max_width / img.width
                img = img.resize((max_width, max(1, int(img.height * ratio))), Image.LANCZOS)
            out = io.BytesIO()
            img.save(out, "WEBP", quality=78, method=5)
            return out.getvalue()
    except Exception:
        return None


def _write_magazine_webp(
    raw_bytes: bytes,
    out_dir: Path | None,
    media_public_base: str,
) -> tuple[str, str]:
    """Convert raw image bytes to WebP, persist under <out_dir>/magazine_media/, return (public_url, local_rel)."""
    webp_bytes = _convert_image_to_webp_bytes(raw_bytes)
    if not webp_bytes:
        return "", ""
    sha16 = hashlib.sha256(webp_bytes).hexdigest()[:16]
    filename = f"{sha16}.webp"
    local_rel = f"magazine_media/{filename}"
    if out_dir is not None:
        media_dir = out_dir / "magazine_media"
        media_dir.mkdir(parents=True, exist_ok=True)
        dest = media_dir / filename
        if not dest.is_file():
            dest.write_bytes(webp_bytes)
    public_base = (media_public_base or DEFAULT_MEDIA_PUBLIC_BASE).rstrip("/")
    return f"{public_base}/media/covers/{filename}", local_rel


def _normalize_zip_member(base_dir: str, rel_href: str, name_map: dict[str, str]) -> str:
    clean_href = urllib.parse.unquote((rel_href or "").split("#", 1)[0].split("?", 1)[0]).strip()
    if not clean_href or clean_href.startswith(("http://", "https://", "data:", "mailto:")):
        return ""
    candidates: list[str] = []
    if clean_href.startswith("/"):
        candidates.append(posixpath.normpath(clean_href.lstrip("/")))
    elif base_dir:
        candidates.append(posixpath.normpath(posixpath.join(base_dir, clean_href)))
    candidates.append(posixpath.normpath(clean_href))
    for cand in candidates:
        low = cand.lower()
        if low in name_map:
            return name_map[low]
    return ""


def _collect_ncx_leaf_entries(ncx_bytes: bytes, ncx_path: str, name_map: dict[str, str]) -> list[tuple[str, str, str]]:
    """Return list of (section, title, zip_member_path) from leaf <navPoint> entries."""
    ncx_dir = posixpath.dirname(ncx_path)
    root = ET.fromstring(ncx_bytes)
    entries: list[tuple[str, str, str]] = []

    def walk(node: ET.Element, ancestors: list[str]) -> None:
        child_nps = [c for c in list(node) if local_name(c.tag) == "navpoint"]
        if local_name(node.tag) != "navpoint":
            for child in child_nps:
                walk(child, ancestors)
            return

        label = ""
        src = ""
        for child in list(node):
            ln = local_name(child.tag)
            if ln == "navlabel":
                label = re.sub(r"\s+", " ", "".join(child.itertext())).strip()
            elif ln == "content":
                src = (child.attrib.get("src") or "").strip()

        if child_nps:
            next_ancestors = ancestors + ([label] if label else [])
            for child in child_nps:
                walk(child, next_ancestors)
        else:
            member = _normalize_zip_member(ncx_dir, src, name_map)
            section = ancestors[-1] if ancestors else ""
            if member and label:
                entries.append((section, label, member))

    nav_map = next((el for el in root.iter() if local_name(el.tag) == "navmap"), root)
    walk(nav_map, [])
    return entries


def _collect_opf_spine_entries(opf_bytes: bytes, opf_path: str, name_map: dict[str, str]) -> list[tuple[str, str, str]]:
    opf_dir = posixpath.dirname(opf_path)
    root = ET.fromstring(opf_bytes)
    manifest: dict[str, str] = {}
    for item in root.iter():
        if local_name(item.tag) == "item":
            iid = item.attrib.get("id") or ""
            href = item.attrib.get("href") or ""
            mtype = (item.attrib.get("media-type") or "").lower()
            if iid and href and ("html" in mtype or href.lower().endswith((".html", ".xhtml", ".htm"))):
                manifest[iid] = href
    entries: list[tuple[str, str, str]] = []
    for ref in root.iter():
        if local_name(ref.tag) == "itemref":
            idref = ref.attrib.get("idref") or ""
            href = manifest.get(idref) or ""
            member = _normalize_zip_member(opf_dir, href, name_map)
            if member:
                entries.append(("", "", member))
    return entries


def _should_skip_epub_entry(member_path: str, title: str) -> bool:
    low_path = member_path.lower()
    low_title = (title or "").strip().lower()
    if any(k in low_path for k in EPUB_SKIP_PATH_KEYWORDS):
        return True
    if any(k in low_title for k in EPUB_SKIP_TITLE_KEYWORDS):
        return True
    return False


def _clean_magazine_title(raw_title: str) -> str:
    cleaned = re.sub(r"\s+", " ", html.unescape(raw_title or "")).strip()
    cleaned = MAGAZINE_TITLE_SUFFIX_RE.sub("", cleaned).strip()
    return cleaned


def _find_epub_cover_bytes(zf: zipfile.ZipFile, names: list[str]) -> bytes:
    cover_candidates = [
        n for n in names
        if n.lower().endswith((".jpg", ".jpeg", ".png", ".webp"))
        and "cover" in posixpath.basename(n).lower()
    ]
    if cover_candidates:
        cover_candidates.sort(key=lambda n: (len(n), n.lower()))
        try:
            data = zf.read(cover_candidates[0])
            if len(data) >= 4096:
                return data
        except Exception:
            pass
    return b""


def _clean_epub_article_html(
    raw_html: str,
    article_title: str,
    member_path: str,
    zf: zipfile.ZipFile,
    name_map: dict[str, str],
    out_dir: Path | None,
    media_public_base: str,
    strip_external_links: bool = False,
) -> tuple[str, str, str]:
    """Clean one EPUB article HTML. Returns (cleaned_html, hero_img_url, hero_local_rel)."""
    soup = make_soup(raw_html)
    for bad in soup.find_all(["script", "style", "noscript", "nav", "header", "footer", "form", "svg", "button", "iframe"]):
        bad.decompose()

    # Remove Calibre navigation/feed/toc chrome containers
    for tag in list(soup.find_all(True)):
        if not isinstance(tag, Tag) or tag.attrs is None:
            continue
        cls = " ".join(tag.get("class") or []).lower()
        tid = (tag.get("id") or "").lower()
        if any(k in cls or k in tid for k in ("calibre_navbar", "calibre_feed", "calibre_toc", "navbar", "share", "social", "newsletter", "subscribe", "ad-container")):
            tag.decompose()

    # Remove duplicate leading h1/h2 matching the article title
    norm_title = re.sub(r"[^a-z0-9]+", "", (article_title or "").lower())
    container = soup.body or soup
    first_heading = container.find(["h1", "h2"])
    if first_heading is not None and norm_title:
        norm_h = re.sub(r"[^a-z0-9]+", "", first_heading.get_text(" ", strip=True).lower())
        if norm_h and (norm_h == norm_title or norm_h.startswith(norm_title) or norm_title.startswith(norm_h)):
            first_heading.decompose()

    # Remove promotional paragraphs
    for p in list(container.find_all(["p", "div", "span"])):
        if not isinstance(p, Tag) or p.attrs is None:
            continue
        txt = p.get_text(" ", strip=True).lower()
        if txt and len(txt) < 200 and any(kw in txt for kw in EPUB_PROMO_TEXT_KEYWORDS):
            if p.name == "p" or len(list(p.find_all("p"))) == 0:
                p.decompose()

    # Process images: keep first real article image (>= 12 KB) uploaded as WebP, strip ads & unuploaded relative images
    member_dir = posixpath.dirname(member_path)
    hero_url = ""
    hero_local_rel = ""
    for img in list(container.find_all("img")):
        if not isinstance(img, Tag):
            continue
        src = (img.get("src") or "").strip()
        low_src = src.lower()
        if not src or any(kw in low_src for kw in EPUB_AD_IMAGE_KEYWORDS):
            img.decompose()
            continue
        if src.startswith(("http://", "https://")):
            if not is_valid_image_url(src, img):
                img.decompose()
                continue
            if not hero_url:
                hero_url = src
            else:
                img.decompose()
            continue

        # Internal EPUB relative image
        if hero_url:
            img.decompose()
            continue
        img_member = _normalize_zip_member(member_dir, src, name_map)
        if not img_member or any(kw in img_member.lower() for kw in EPUB_AD_IMAGE_KEYWORDS):
            img.decompose()
            continue
        try:
            img_bytes = zf.read(img_member)
        except Exception:
            img.decompose()
            continue
        if len(img_bytes) < 12 * 1024:
            img.decompose()
            continue
        pub_url, local_rel = _write_magazine_webp(img_bytes, out_dir, media_public_base)
        if not pub_url:
            img.decompose()
            continue
        hero_url = pub_url
        hero_local_rel = local_rel
        img["src"] = pub_url
        img["loading"] = "lazy"
        for attr in ("data-src", "data-original", "data-lazy-src", "srcset", "data-srcset", "style", "width", "height"):
            if attr in img.attrs:
                del img.attrs[attr]

    # Strip dead internal anchor hrefs (keep text), and optionally unwrap external magazine paywall links
    for a in list(container.find_all("a")):
        if not isinstance(a, Tag):
            continue
        href = (a.get("href") or "").strip()
        if not href:
            continue
        if not href.startswith(("http://", "https://", "mailto:")):
            del a.attrs["href"]
        elif strip_external_links and href.startswith(("http://", "https://")):
            a.unwrap()

    cleaned_html = "".join(str(ch) for ch in container.children).strip()
    if len(cleaned_html) > MAX_CONTENT_HTML_CHARS:
        cleaned_html = cleaned_html[:MAX_CONTENT_HTML_CHARS]
    return cleaned_html, hero_url, hero_local_rel


def parse_epub_magazine_articles(
    source: dict[str, Any],
    epub_bytes: bytes,
    issue_dir: str,
    out_dir: Path | None = None,
    media_public_base: str = DEFAULT_MEDIA_PUBLIC_BASE,
) -> list[dict[str, Any]]:
    max_items = int(source.get("maxItems") or 18)
    github_dir = (source.get("githubDir") or "magazine").strip()
    feed_title = source["title"]
    group_name = source["groupName"]
    xml_url = source["xmlUrl"]

    now_utc = datetime.now(timezone.utc)
    issue_dt = _extract_issue_date(issue_dir) or now_utc
    if issue_dt > now_utc:
        issue_dt = now_utc
    issue_date_label = issue_dt.strftime("%Y-%m-%d")

    articles: list[dict[str, Any]] = []
    seen_members: set[str] = set()

    with zipfile.ZipFile(io.BytesIO(epub_bytes)) as zf:
        names = zf.namelist()
        name_map = {n.lower(): n for n in names}

        cover_url = ""
        cover_bytes = _find_epub_cover_bytes(zf, names)
        if cover_bytes:
            cover_url, _ = _write_magazine_webp(cover_bytes, out_dir, media_public_base)

        ncx_paths = [n for n in names if n.lower().endswith(".ncx")]
        opf_paths = [n for n in names if n.lower().endswith(".opf")]
        raw_entries: list[tuple[str, str, str]] = []
        if ncx_paths:
            try:
                raw_entries = _collect_ncx_leaf_entries(zf.read(ncx_paths[0]), ncx_paths[0], name_map)
            except Exception:
                raw_entries = []
        if not raw_entries and opf_paths:
            try:
                raw_entries = _collect_opf_spine_entries(zf.read(opf_paths[0]), opf_paths[0], name_map)
            except Exception:
                raw_entries = []

        priority_keywords = [
            str(s).strip().lower()
            for s in (source.get("prioritySections") or [])
            if str(s).strip()
        ]
        skip_section_keywords = [
            str(s).strip().lower()
            for s in (source.get("skipSections") or [])
            if str(s).strip()
        ]
        strip_external_links = bool(source.get("stripExternalLinks", True))

        if skip_section_keywords:
            raw_entries = [
                (sec, ttl, mp)
                for (sec, ttl, mp) in raw_entries
                if not any(kw in (sec or "").lower() for kw in skip_section_keywords)
            ]

        if priority_keywords:
            def _section_rank(sec_name: str) -> int:
                low = (sec_name or "").strip().lower()
                for idx, kw in enumerate(priority_keywords):
                    if kw in low:
                        return idx
                return len(priority_keywords)

            raw_entries = [
                entry
                for _, entry in sorted(
                    enumerate(raw_entries),
                    key=lambda pair: (_section_rank(pair[1][0]), pair[0]),
                )
            ]

        for section, nav_title, member_path in raw_entries:
            if len(articles) >= max_items:
                break
            if member_path in seen_members:
                continue
            seen_members.add(member_path)
            if _should_skip_epub_entry(member_path, nav_title):
                continue

            try:
                raw_html = zf.read(member_path).decode("utf-8", errors="replace")
            except Exception:
                continue

            title = _clean_magazine_title(nav_title)
            if not title:
                t_soup = make_soup(raw_html)
                t_tag = t_soup.find("title") or t_soup.find("h1")
                title = _clean_magazine_title(elem_text(t_tag))
            if not title or _should_skip_epub_entry(member_path, title):
                continue

            cleaned_html, hero_url, _ = _clean_epub_article_html(
                raw_html=raw_html,
                article_title=title,
                member_path=member_path,
                zf=zf,
                name_map=name_map,
                out_dir=out_dir,
                media_public_base=media_public_base,
                strip_external_links=strip_external_links,
            )
            plain = clean_plain_text(cleaned_html)
            word_count = len(WORD_TOKEN_RE.findall(plain))
            if word_count < MIN_EPUB_ARTICLE_WORDS:
                continue

            sha12 = hashlib.sha256(f"{github_dir}|{issue_dir}|{member_path}|{title}".encode("utf-8")).hexdigest()[:12]
            prefix = f"[{issue_date_label} · {section}] " if section else f"[{issue_date_label}] "
            summary = (prefix + plain)[:280]
            art_dt = issue_dt - timedelta(minutes=len(articles))
            local_tz = datetime.now().astimezone().tzinfo or timezone.utc
            pub_date_text = art_dt.astimezone(local_tz).strftime("%Y-%m-%d %H:%M")
            pub_time_ms = int(art_dt.timestamp() * 1000)

            articles.append(
                {
                    "guid": f"awesome-ebooks:{github_dir}:{issue_dir}:{sha12}",
                    "feedXmlUrl": xml_url,
                    "feedTitle": feed_title,
                    "groupName": group_name,
                    "title": title,
                    "link": f"https://prismread.local/magazine/{github_dir}/{issue_dir}/{sha12}",
                    "summary": summary,
                    "contentHtml": cleaned_html,
                    "pubDate": pub_date_text,
                    "pubTimeMs": pub_time_ms,
                    "imageUrl": hero_url or cover_url,
                    "isPodcast": False,
                    "audioUrl": "",
                    "wordCount": word_count,
                    "requiresOfflineHtml": True,
                    "sourceOrigin": "awesome-english-ebooks",
                    "issue": issue_dir,
                }
            )

    return articles


def _fetch_latest_github_epub(
    repo: str,
    branch: str,
    github_dir: str,
) -> tuple[bytes, str]:
    api_base = f"https://api.github.com/repos/{repo}/contents"
    listing_raw = fetch_url_bytes(f"{api_base}/{github_dir}?ref={branch}", timeout=25)
    entries = json.loads(listing_raw.decode("utf-8"))
    if not isinstance(entries, list):
        raise RuntimeError(f"Unexpected GitHub listing for {github_dir}")

    dirs = [e for e in entries if isinstance(e, dict) and e.get("type") == "dir" and e.get("name")]
    dirs.sort(
        key=lambda e: (_extract_issue_date(str(e["name"])) or datetime(1970, 1, 1, tzinfo=timezone.utc), str(e["name"])),
        reverse=True,
    )
    if not dirs:
        raise RuntimeError(f"No issue directories found in {repo}/{github_dir}")

    last_err = ""
    for d in dirs[:5]:
        issue_name = str(d["name"])
        try:
            sub_raw = fetch_url_bytes(f"{api_base}/{github_dir}/{issue_name}?ref={branch}", timeout=25)
            files = json.loads(sub_raw.decode("utf-8"))
            if not isinstance(files, list):
                continue
            epub_item = next(
                (f for f in files if isinstance(f, dict) and str(f.get("name") or "").lower().endswith(".epub")),
                None,
            )
            if not epub_item:
                continue
            rel_path = str(epub_item.get("path") or f"{github_dir}/{issue_name}/{epub_item['name']}")
            dl_candidates = [
                str(epub_item.get("download_url") or "").strip(),
                f"https://raw.githubusercontent.com/{repo}/{branch}/{rel_path}",
                f"https://fastly.jsdelivr.net/gh/{repo}@{branch}/{rel_path}",
            ]
            for url in dl_candidates:
                if not url:
                    continue
                try:
                    data = fetch_url_bytes(url, timeout=90)
                    if len(data) >= 32 * 1024 and data[:2] == b"PK":
                        return data, issue_name
                except Exception as exc:
                    last_err = f"{url}: {str(exc)[:100]}"
        except Exception as exc:
            last_err = f"{issue_name}: {str(exc)[:100]}"
    raise RuntimeError(f"No downloadable EPUB found for {repo}/{github_dir} ({last_err})")


def process_github_epub_magazine_source(
    source: dict[str, Any],
    out_dir: Path | None,
    media_public_base: str,
    rsshub_base_urls: list[str],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    started = time.time()
    title = source["title"]
    xml_url = source["xmlUrl"]
    repo = (source.get("githubRepo") or "hehonghui/awesome-english-ebooks").strip()
    branch = (source.get("githubBranch") or "master").strip()
    github_dir = (source.get("githubDir") or "").strip()
    rsshub_route = (source.get("rsshubRoute") or "").strip()

    try:
        epub_bytes, issue_dir = _fetch_latest_github_epub(repo, branch, github_dir)
        articles = parse_epub_magazine_articles(
            source=source,
            epub_bytes=epub_bytes,
            issue_dir=issue_dir,
            out_dir=out_dir,
            media_public_base=media_public_base,
        )
        if not articles:
            raise RuntimeError(f"Parsed 0 articles from {github_dir}/{issue_dir}")
        elapsed_ms = int((time.time() - started) * 1000)
        return (
            {
                "title": title,
                "groupName": source["groupName"],
                "xmlUrl": xml_url,
                "ok": True,
                "count": len(articles),
                "elapsedMs": elapsed_ms,
                "error": "",
                "sourceOrigin": "awesome-english-ebooks",
                "issue": issue_dir,
            },
            articles,
        )
    except Exception as epub_exc:
        if rsshub_route and rsshub_base_urls:
            try:
                xml_text, used_url = fetch_rsshub_xml(rsshub_route, rsshub_base_urls, timeout=20)
                articles = parse_feed_items(source, xml_text)
                for art in articles:
                    art["requiresOfflineHtml"] = True
                    art["sourceOrigin"] = "rsshub"
                elapsed_ms = int((time.time() - started) * 1000)
                return (
                    {
                        "title": title,
                        "groupName": source["groupName"],
                        "xmlUrl": xml_url,
                        "ok": True,
                        "count": len(articles),
                        "elapsedMs": elapsed_ms,
                        "error": f"EPUB fallback to RSSHub ({used_url}): {str(epub_exc)[:80]}",
                        "sourceOrigin": "rsshub",
                    },
                    articles,
                )
            except Exception as rh_exc:
                elapsed_ms = int((time.time() - started) * 1000)
                return (
                    {
                        "title": title,
                        "groupName": source["groupName"],
                        "xmlUrl": xml_url,
                        "ok": False,
                        "count": 0,
                        "elapsedMs": elapsed_ms,
                        "error": f"EPUB: {str(epub_exc)[:90]} | RSSHub: {str(rh_exc)[:80]}",
                    },
                    [],
                )
        elapsed_ms = int((time.time() - started) * 1000)
        return (
            {
                "title": title,
                "groupName": source["groupName"],
                "xmlUrl": xml_url,
                "ok": False,
                "count": 0,
                "elapsedMs": elapsed_ms,
                "error": str(epub_exc)[:180],
            },
            [],
        )


def process_single_source(
    source: dict[str, Any],
    out_dir: Path | None = None,
    media_public_base: str = DEFAULT_MEDIA_PUBLIC_BASE,
    rsshub_base_urls: list[str] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    source_type = (source.get("sourceType") or "").strip().lower()
    active_rsshub = rsshub_base_urls if rsshub_base_urls is not None else list(DEFAULT_RSSHUB_BASE_URLS)
    if source_type == "github_epub_magazine":
        return process_github_epub_magazine_source(
            source=source,
            out_dir=out_dir,
            media_public_base=media_public_base,
            rsshub_base_urls=active_rsshub,
        )

    started = time.time()
    title = source["title"]
    xml_url = source["xmlUrl"]
    try:
        if source_type == "rsshub":
            route = (source.get("rsshubRoute") or "").strip()
            xml_text, _ = fetch_rsshub_xml(route, active_rsshub, timeout=20)
        else:
            xml_text = fetch_url_text(xml_url, timeout=20)
        articles = parse_feed_items(source, xml_text)
        elapsed_ms = int((time.time() - started) * 1000)
        return (
            {
                "title": title,
                "groupName": source["groupName"],
                "xmlUrl": xml_url,
                "ok": True,
                "count": len(articles),
                "elapsedMs": elapsed_ms,
                "error": "",
            },
            articles,
        )
    except Exception as exc:
        elapsed_ms = int((time.time() - started) * 1000)
        return (
            {
                "title": title,
                "groupName": source["groupName"],
                "xmlUrl": xml_url,
                "ok": False,
                "count": 0,
                "elapsedMs": elapsed_ms,
                "error": str(exc)[:180],
            },
            [],
        )


def build_status_html(manifest: dict[str, Any]) -> str:
    rows = []
    for s in manifest["sources"]:
        badge = "✅ OK" if s["ok"] else f"⚠️ FAIL ({html.escape(s['error'])})"
        rows.append(
            f"<tr><td>{html.escape(s['groupName'])}</td>"
            f"<td>{html.escape(s['title'])}</td>"
            f"<td>{s['count']}</td>"
            f"<td>{s['elapsedMs']} ms</td>"
            f"<td>{badge}</td></tr>"
        )
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>PrismRead 文章中转站状态</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, sans-serif; max-width: 960px; margin: 40px auto; padding: 0 20px; color: #1f2937; }}
  h1 {{ font-size: 22px; }}
  .meta {{ color: #6b7280; margin-bottom: 20px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ border-bottom: 1px solid #e5e7eb; padding: 8px 10px; text-align: left; }}
  th {{ background: #f9fafb; }}
</style>
</head>
<body>
  <h1>PrismRead 文章中转</h1>
  <div class="meta">更新时间：{html.escape(manifest['updatedAt'])} · 成功源 {manifest['succeededSources']}/{manifest['totalSources']} · 总文章数 {manifest['totalArticles']} · <a href="curated_articles.json">curated_articles.json</a></div>
  <table>
    <thead><tr><th>分组</th><th>来源</th><th>文章数</th><th>耗时</th><th>状态</th></tr></thead>
    <tbody>{''.join(rows)}</tbody>
  </table>
</body>
</html>
"""


def build_auto_curation_payload(cfg: dict[str, Any], sources: list[dict[str, Any]]) -> dict[str, Any] | None:
    raw_cfg = cfg.get("autoCuration")
    if not isinstance(raw_cfg, dict):
        return None
    rule_version = int(raw_cfg.get("ruleVersion") or 0)
    if rule_version <= 0:
        return None
    ensure_feeds: list[dict[str, Any]] = []
    for src in sources:
        if not src.get("autoSubscribe"):
            continue
        xml_u = (src.get("xmlUrl") or "").strip()
        title = (src.get("title") or "").strip()
        if not xml_u or not title:
            continue
        ensure_feeds.append({
            "title": title,
            "groupName": (src.get("groupName") or "商业").strip(),
            "xmlUrl": xml_u,
            "htmlUrl": (src.get("htmlUrl") or "").strip(),
            "restoreIfDeleted": bool(src.get("restoreIfDeleted", False)),
        })
    remove_urls = [
        str(u).strip()
        for u in (raw_cfg.get("removeIfUnreadAndUnbookmarked") or [])
        if str(u).strip()
    ]
    return {
        "ruleVersion": rule_version,
        "label": str(raw_cfg.get("label") or "").strip(),
        "ensureFeeds": ensure_feeds,
        "removeIfUnreadAndUnbookmarked": remove_urls,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="PrismRead Curated Article Relay Builder")
    parser.add_argument("--sources", default="scripts/relay_sources.json", help="Path to relay_sources.json")
    parser.add_argument("--out-dir", default="relay_dist", help="Output directory")
    parser.add_argument(
        "--media-public-base",
        default=DEFAULT_MEDIA_PUBLIC_BASE,
        help="Public COS/CDN base URL for extracted magazine covers & inline images",
    )
    parser.add_argument(
        "--rsshub-base-urls",
        default="",
        help="Comma-separated RSSHub instance base URLs overriding defaults",
    )
    args = parser.parse_args()

    cfg_path = Path(args.sources)
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    sources = cfg.get("sources") or []
    max_total = int(cfg.get("maxTotalArticles") or 260)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    cli_rsshub = [u.strip() for u in (args.rsshub_base_urls or "").split(",") if u.strip()]
    rsshub_base_urls = resolve_rsshub_base_urls(cfg.get("rsshubBaseUrls") or [], cli_rsshub)

    reports: list[dict[str, Any]] = []
    all_articles: list[dict[str, Any]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = [
            pool.submit(
                process_single_source,
                src,
                out_dir,
                args.media_public_base,
                rsshub_base_urls,
            )
            for src in sources
        ]
        for fut in concurrent.futures.as_completed(futures):
            rep, arts = fut.result()
            reports.append(rep)
            all_articles.extend(arts)

    # 按 guid 去重并按发布时间倒序
    seen_guids: set[str] = set()
    deduped: list[dict[str, Any]] = []
    all_articles.sort(key=lambda a: a.get("pubTimeMs", 0), reverse=True)
    for art in all_articles:
        g = art["guid"]
        if g in seen_guids:
            continue
        seen_guids.add(g)
        deduped.append(art)
        if len(deduped) >= max_total:
            break

    group_counts: dict[str, int] = {}
    for art in deduped:
        grp = art.get("groupName") or "默认精选"
        group_counts[grp] = group_counts.get(grp, 0) + 1

    auto_curation = build_auto_curation_payload(cfg, sources)

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    payload = {
        "version": cfg.get("version", 1),
        "updatedAt": now_str,
        "feedTitle": cfg.get("feedTitle", "PrismRead 文章中转"),
        "groupName": cfg.get("groupName", "文章中转"),
        "totalArticles": len(deduped),
        "groups": list(group_counts.keys()),
        "articles": deduped,
    }
    if auto_curation is not None:
        payload["autoCuration"] = auto_curation

    reports.sort(key=lambda r: (not r["ok"], r["groupName"], r["title"]))
    ok_count = sum(1 for r in reports if r["ok"])
    manifest = {
        "updatedAt": now_str,
        "totalSources": len(reports),
        "succeededSources": ok_count,
        "totalArticles": len(deduped),
        "groupCounts": group_counts,
        "sources": reports,
    }

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "curated_articles.json").write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )

    index_articles = []
    for item in deduped:
        entry = {k: v for k, v in item.items() if k != "contentHtml"}
        entry["hasContent"] = bool((item.get("contentHtml") or "").strip())
        entry["contentUrl"] = item.get("contentUrl", "")
        entry["cosAudioUrl"] = item.get("cosAudioUrl", "")
        entry["snapshotUrl"] = item.get("snapshotUrl", "")
        if item.get("requiresOfflineHtml"):
            entry["requiresOfflineHtml"] = True
        if item.get("issue"):
            entry["issue"] = item["issue"]
        if item.get("sourceOrigin"):
            entry["sourceOrigin"] = item["sourceOrigin"]
        index_articles.append(entry)

    sources_meta = []
    for src in sources:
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

    index_payload = {
        "version": cfg.get("version", 1),
        "updatedAt": now_str,
        "feedTitle": cfg.get("feedTitle", "PrismRead 文章中转"),
        "groupName": cfg.get("groupName", "文章中转"),
        "totalArticles": len(index_articles),
        "groups": list(group_counts.keys()),
        "sources": sources_meta,
        "articles": index_articles,
    }
    if auto_curation is not None:
        index_payload["autoCuration"] = auto_curation
    (out_dir / "index.json").write_text(
        json.dumps(index_payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (out_dir / "index.html").write_text(build_status_html(manifest), encoding="utf-8")

    print(f"[Relay] Succeeded {ok_count}/{len(reports)} sources, total {len(deduped)} articles -> {out_dir}")
    for rep in reports:
        status = "OK" if rep["ok"] else f"FAIL: {rep['error']}"
        print(f"  - [{rep['groupName']}] {rep['title']}: {rep['count']} items ({status})")

    return 0 if len(deduped) > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
