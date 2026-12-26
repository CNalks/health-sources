"""按开放档案入库日发现指定期刊，正式在线发表日用于归周。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import re
import time

from .base import make_record

API = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
JOURNAL = "PLOS Glob Public Health"
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def _record(cfg, doc, uid, now):
    ids = {row["idtype"]: row["value"] for row in doc["articleids"]}
    if doc.get("source") != JOURNAL or ids.get("pmcid") != "PMC" + uid:
        raise ValueError("NLM journal or identifier mismatch")
    doi = ids.get("doi", "").lower()
    title = doc.get("title", "").strip()
    if not re.fullmatch(r"10\.1371/journal\.pgph\.\d+", doi) or not title:
        return None
    if re.match(r"^(correction|retraction|expression of concern|erratum)\b", title, re.I):
        return None
    parts = (doc.get("epubdate") or "").split()
    if len(parts) != 3 or parts[1] not in MONTHS:
        return None
    published = datetime(int(parts[0]), MONTHS.index(parts[1])+1, int(parts[2]), tzinfo=timezone.utc)
    if published.date() > datetime.fromisoformat(now.replace("Z", "+00:00")).date():
        return None
    result = make_record(cfg, title=title, doi=doi, fetched_at=now,
                         url="https://journals.plos.org/globalpublichealth/article?id=" + doi,
                         published_at=published.isoformat(), meta={"journal": JOURNAL})
    result["pmcid"] = ids["pmcid"]
    return result


def fetch(cfg, http, now):
    if cfg["id"] != "plos_gph" or cfg["kind"] != "article":
        raise ValueError("unexpected NLM source")
    end = datetime.fromisoformat(now.replace("Z", "+00:00")).astimezone(timezone.utc).date()
    start = end - timedelta(days=27)
    term = f'"{JOURNAL}"[journal] AND {start:%Y/%m/%d}:{end:%Y/%m/%d}[edat] AND open access[filter]'

    def query(name, **params):
        return http.get(API + name + ".fcgi", params=dict(
            db="pmc", retmode="json", tool="health_sources", **params)).json()

    search = query("esearch", term=term, retmax=500)["esearchresult"]
    ids = search["idlist"]
    if (not ids or len(ids) != int(search["count"]) or len(set(ids)) != len(ids)
            or any((search.get("errorlist") or {}).values())
            or (search.get("warninglist") or {}).get("quotedphrasesnotfound")
            or not all(re.fullmatch(r"[0-9]+", uid) for uid in ids)):
        raise ValueError("incomplete NLM discovery")
    rows = []
    for off in range(0, len(ids), 100):
        page = ids[off:off+100]
        time.sleep(0.55)
        result = query("esummary", id=",".join(page))["result"]
        for uid in page:
            rec = _record(cfg, result[uid], uid, now)
            if rec:
                rows.append(rec)
    if not rows:
        raise ValueError("no usable NLM records")
    return rows
