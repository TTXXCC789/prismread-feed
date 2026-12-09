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
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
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


def process_single_source(source: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    started = time.time()
    title = source["title"]
    xml_url = source["xmlUrl"]
    try:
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


def main() -> int:
    parser = argparse.ArgumentParser(description="PrismRead Curated Article Relay Builder")
    parser.add_argument("--sources", default="scripts/relay_sources.json", help="Path to relay_sources.json")
    parser.add_argument("--out-dir", default="relay_dist", help="Output directory")
    args = parser.parse_args()

    cfg_path = Path(args.sources)
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    sources = cfg.get("sources") or []
    max_total = int(cfg.get("maxTotalArticles") or 260)

    reports: list[dict[str, Any]] = []
    all_articles: list[dict[str, Any]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(process_single_source, src) for src in sources]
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
