"""通用 RSS/Atom/RDF 适配器：Eurosurveillance、EID、ECDC、PLOS NTDs、CDC Weekly；亦可 inbox（如台 CDC）。"""
from __future__ import annotations

import os
import re
from datetime import date, timedelta
from pathlib import Path

import feedparser

from ..util import parse_iso, strip_html, doi_from_url, normalize_doi, struct_time_to_iso
from .base import from_inbox, make_record


def _summary(entry) -> str | None:
    text = entry.get("summary") or ""
    if not text and entry.get("content"):
        text = entry["content"][0].get("value", "")
    # PLOS 摘要第一段是作者列表 "<p>by A, B</p>"；EID 摘要只有 "X et al."，都去掉
    text = re.sub(r"^\s*<p>\s*by [^<]*</p>", "", text)
    if re.fullmatch(r"\s*[^<]{0,80}\bet al\.?\s*", text):
        return None
    return text


def _entry_doi(entry) -> str | None:
    """条目自带的 DOI：PRISM <prism:doi>、<dc:identifier>doi:...</dc:identifier>，或 id 本身就是 DOI。"""
    for value in (entry.get("prism_doi"), entry.get("dc_identifier"), entry.get("id")):
        if not value:
            continue
        value = value.strip()
        if value.lower().startswith(("10.", "doi:", "https://doi.org/", "http://dx.doi.org/")):
            doi = normalize_doi(value)
            if doi:
                return doi
    return None


def _native_keywords(entry) -> list[str]:
    return [t.get("term") for t in entry.get("tags") or [] if t.get("term")]


def parse(payload: bytes, cfg: dict, fetched_at: str, feed_category: str | None = None) -> list[dict]:
    feed = feedparser.parse(payload)
    if feed.bozo and not feed.entries:
        raise ValueError(f"feed parse error: {feed.bozo_exception!r}")
    if not feed.entries and not feed.get("version"):
        # 合法的空 feed（如 CDC HAN 常年无新条目）feedparser 能认出版本（rss20 / atom10 / rss10）；
        # 认不出版本又没有条目 = 返回的不是 feed（200 的维护页 / WAF 页面 / 空响应），不能当「空 feed 成功」
        raise ValueError("response is not an RSS/Atom/RDF feed (no entries, unknown format)")
    records = []
    for entry in feed.entries[: cfg.get("max_items", 50)]:
        url = entry.get("link") or entry.get("id")
        title = entry.get("title")
        if not url or not title:
            continue
        base = cfg.get("url_origin") or cfg.get("link_base")
        if base and url.startswith("/"):
            url = base.rstrip("/") + url
        doi = _entry_doi(entry)
        if not doi and cfg.get("doi_from_url", True):
            doi = doi_from_url(url)
        published = struct_time_to_iso(entry.get("published_parsed") or entry.get("updated_parsed"))
        native = _native_keywords(entry)
        rec = make_record(
            cfg,
            title=title,
            url=url,
            published_at=published,
            fetched_at=fetched_at,
            doi=doi,
            # feed_summary: false —— feed 的描述不是摘要（如 CDC Weekly 只有卷期页码），丢弃
            summary=_summary(entry) if cfg.get("feed_summary", True) else None,
            native_keywords=native,
        )
        if feed_category:
            # 子 feed 的栏目名（如 ECDC 的 Risk assessment）作为 RSS category 放在首位
            rest = [k for k in rec["keywords"] if k.lower() != feed_category.lower()]
            rec["keywords"] = [feed_category] + rest[:5]
        records.append(rec)
    return records


def _from_inbox(path: Path, cfg: dict) -> list[dict]:
    return from_inbox(path, cfg)


def _recent_crossref(cfg: dict, http, now: str) -> list[dict]:
    # backfill 也使用 RSS 解析器，在这里导入避免循环依赖。
    from ..backfill import crossref_record

    conf = cfg["backfill"]
    end = date.fromisoformat(now[:10])
    start = end - timedelta(days=28)
    params = {"filter": f"from-pub-date:{start},until-pub-date:{end},type:journal-article",
              "sort": "published", "order": "desc", "rows": str(cfg["max_items"])}
    url = conf["url"].format(issn=conf["issn"])
    data = http.get(url, params=params).json()["message"]
    if data["total-results"] != len(data["items"]):
        raise ValueError("incomplete Crossref window")
    records = []
    for item in data["items"]:
        if conf["issn"] not in item.get("ISSN", []) or item.get("type") != "journal-article":
            raise ValueError("unexpected Crossref journal or type")
        rec = crossref_record(item, cfg, conf, now)
        if not rec or not rec["doi"] or not rec["published_at"] or not str(start) <= rec["published_at"][:10] <= str(end):
            raise ValueError("invalid Crossref metadata")
        records.append(rec)
    if not records or max(r["published_at"][:10] for r in records) < str(end - timedelta(days=14)):
        raise ValueError("no recent Crossref articles")
    return records


def _public_events(payload: bytes, cfg: dict, now: str) -> list[dict]:
    """ECDC 已把 CDTR 周报归档。每日事件的同一日期可有多个独立事件。"""
    records = []
    cards = re.split(r'<p\b[^>]*class="[^"]*\becdc-card__title\b[^"]*"[^>]*>', payload.decode("utf-8"))
    for card in cards[1:]:
        link = re.search(r'<a\b[^>]*href="(/en/public-health-events/[\w-]+/(\d{4}-\d{2}-\d{2}))"[^>]*>(.*?)</a>', card, re.S)
        stamp = re.search(r'<time\b[^>]*datetime="([^"]+)"', card)
        if not link:
            continue
        published = parse_iso(stamp[1]) if stamp else None
        if not published or published[:10] != link[2] or published[:10] > now[:10] or not strip_html(link[3]):
            raise ValueError("invalid ECDC event title/date")
        rec = make_record(cfg, title=link[3], url="https://www.ecdc.europa.eu" + link[1],
                          published_at=published, fetched_at=now, meta={"feed_url": cfg["public_events_url"]})
        rec["keywords"] = ["Public health event"] + rec["keywords"][:5]
        records.append(rec)
    if not records:
        raise ValueError("no ECDC event cards")
    return records[:cfg["max_items"]]


def fetch(cfg: dict, http, fetched_at: str) -> list[dict]:
    inbox = cfg.get("inbox")
    if inbox and not os.environ.get("HS_DIRECT_FETCH") and Path(inbox).exists():
        return _from_inbox(Path(inbox), cfg)
    feeds = cfg.get("feeds") or [{"url": cfg["url"]}]
    records: list[dict] = []
    errors: list[str] = []
    for f in feeds:
        try:
            payload = http.get(f["url"]).content
            records.extend(parse(payload, cfg, fetched_at, f.get("category")))
        except Exception as exc:  # 单个子 feed 失败不影响同来源其他 feed
            errors.append(f"{f['url']}: {exc}")
    if url := cfg.get("public_events_url"):
        try:
            records.extend(_public_events(http.get(url).content, cfg, fetched_at))
        except Exception as exc:
            errors.append(f"{url}: {exc}")
    if not records and cfg.get("fallback") == "crossref":
        errors = errors or ["empty RSS feed"]
        try:
            records = _recent_crossref(cfg, http, fetched_at)
        except Exception as exc:
            raise RuntimeError(f"{'; '.join(errors)}; Crossref: {exc}") from exc
        errors.append(f"Crossref fallback: {len(records)} articles")
    if errors and not records:
        raise RuntimeError("; ".join(errors))
    if errors:
        cfg.setdefault("_warnings", []).extend(errors)
    return records
