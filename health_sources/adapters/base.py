"""适配器共用的记录构造函数，以及收件箱（GitHub Actions 代抓 → 服务器 inbox）读取。"""
from __future__ import annotations

import json
import time
from pathlib import Path

from .. import keywords as kw
from .. import tags as tagmod
from ..util import clean_summary, make_id, normalize_doi, normalize_url, strip_html


def _is_boilerplate(summary: str | None, cfg: dict) -> bool:
    s = strip_html(summary)
    return any(s == strip_html(b) for b in cfg.get("ignore_summaries", []))


def make_record(
    cfg: dict,
    *,
    title: str,
    url: str,
    published_at: str | None,
    fetched_at: str,
    doi: str | None = None,
    summary: str | None = None,
    native_keywords: list[str] | None = None,
    license: str | None = None,
    figures_allowed: bool | None = None,
    lang: str | None = None,
    meta: dict | None = None,
) -> dict:
    # license 为 per_record 的来源只认每篇自己的许可，不回落到来源默认值
    per_record = cfg.get("license") == "per_record"
    doi = normalize_doi(doi)
    url = normalize_url(url)
    title = strip_html(title)
    rec = {
        # id_from: url 的来源用规范化 URL 做 id（DOI 可能晚到时避免同一篇变两条）
        "id": make_id(None if cfg.get("id_from") == "url" else doi, url),
        "source": cfg["id"],
        "kind": cfg["kind"],
        "title": title,
        "lang": lang or cfg.get("lang", "en"),
        "published_at": published_at,
        "url": url,
        "doi": doi,
        "summary": None if _is_boilerplate(summary, cfg) else clean_summary(summary),
        "keywords": kw.pick(native_keywords, title, cfg.get("ignore_categories")),
        "license": license if per_record or license is not None else cfg.get("license"),
        "figures_allowed": bool(figures_allowed) if per_record or figures_allowed is not None
        else bool(cfg.get("figures_allowed", False)),
        "fetched_at": fetched_at,
        "status": "ok",
        # 以下三项由 enrich 步骤（按 DOI 回查 Europe PMC）填写，采集时一律为空
        "pmcid": None,
        "enriched_at": None,
        "enrich_source": None,
        "disease_tags": [],
        "country_iso3": [],
        **_meta(meta),
    }
    return tagmod.apply_tags(rec)


META_FIELDS = ("journal", "volume", "issue", "pages", "article_type", "authors", "issue_order", "feed_url")


def _meta(meta: dict | None) -> dict:
    """卷期等可选字段：空字符串 / 空列表一律存 null。"""
    out = {}
    for f in META_FIELDS:
        v = (meta or {}).get(f)
        if isinstance(v, str):
            v = v.strip() or None
        elif isinstance(v, list):
            v = [str(a).strip() for a in v if str(a).strip()] or None
        elif isinstance(v, (int, float)) and f in ("volume", "issue"):
            v = str(int(v))
        out[f] = v
    return out


def from_inbox(path: Path, cfg: dict) -> list[dict]:
    """读 Actions 推来的 JSONL（已是统一字段）。超过 inbox_max_age_hours → 抛错（runner 标 stale，不造数据）；
    超过 inbox_warn_age_hours（默认 30）→ 照常使用，但记 warning，status.json 里能看出收件箱迟到。"""
    age_h = (time.time() - path.stat().st_mtime) / 3600
    max_age = float(cfg.get("inbox_max_age_hours", 72))
    if age_h > max_age:
        raise RuntimeError(f"inbox {path.name} is {age_h:.0f} h old (> {max_age:.0f} h); last push from Actions missing")
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        if rec.get("source") != cfg["id"]:
            raise ValueError(f"inbox record from source {rec.get('source')!r}, expected {cfg['id']!r}")
        out.append(rec)
    if not out:
        raise RuntimeError(f"inbox {path.name} is empty")
    warn_h = float(cfg.get("inbox_warn_age_hours", 30))
    if age_h > warn_h:
        cfg.setdefault("_warnings", []).append(f"inbox {path.name} is {age_h:.0f} h old (Actions delivery late)")
    return out
