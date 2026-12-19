"""只补全已入选的官方通报。正文取不到时保留原记录，不把标题/侧栏当摘要。"""
from __future__ import annotations

import re
import time
import unicodedata
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser

import requests

from .util import strip_html

ECDC = re.compile(r"https://www\.ecdc\.europa\.eu/en/public-health-events/[a-zA-Z0-9-]+/(\d{4}-\d\d-\d\d)")
CHP = re.compile(r"https://www\.chp\.gov\.hk/en/media/116/\d+\.html")
HKG = re.compile(r"https://www\.info\.gov\.hk/gia/general/(\d{6})/(\d\d)/P(\d{8})\d+\.htm")
LIMIT = 1_500_000
HKT = timezone(timedelta(hours=8))


def _normalized(s):
    return "".join(c for c in unicodedata.normalize("NFKC", s).casefold() if c.isalnum())


def _download(http, url):
    # 禁止任意跳转。香港卫生署的静态跳转页须由下面的白名单再核对一次。
    with http.session.get(url, timeout=(3, 6), allow_redirects=False, stream=True) as response:
        if response.status_code != 200 or response.headers.get("Content-Type", "").split(";")[0].strip().lower() != "text/html":
            raise ValueError("expected official HTML")
        buf = bytearray()
        for part in response.iter_content(32_768):
            buf.extend(part)
            if len(buf) > LIMIT:
                raise ValueError("official HTML too large")
        return buf.decode("utf-8-sig")


class _Page(HTMLParser):
    """ECDC 取事件正文，不取同名旧更新；香港只取标题和发布稿正文。"""

    def __init__(self, body):
        super().__init__()
        self.canonical = self.stamp = self.section = ""
        self.redirects = []
        self.fields = {k: [] for k in ("title", "heading", "press", "overview", "assessment", "actions")}
        self.active = None
        self.skip = 0
        self.spans = 0
        self.feed(body)
        self.close()

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        ident = a.get("id", "")
        if tag in ("script", "style", "svg", "noscript", "template"):
            self.skip += 1
        if self.skip:
            return
        if tag == "link" and a.get("rel") == "canonical":
            self.canonical = a.get("href")
        if tag == "meta" and (a.get("http-equiv") or "").lower() == "refresh":
            self.redirects.append(a.get("content") or "")
        if tag == "h1":
            self.active = "title"
        if tag == "time" and self.fields["title"] and not self.stamp:
            self.stamp = (a.get("datetime") or "")[:10]
        if tag == "h2":
            self.section = (ident or "").removeprefix("section-")
        if tag == "span":
            if ident in ("PRHeadlineSpan", "pressrelease"):
                self.active = "press" if ident == "pressrelease" else "heading"
                self.spans = 1
            elif self.active in ("press", "heading"):
                self.spans += 1
        if tag in ("p", "li") and self.section in ("overview", "assessment", "actions"):
            self.active = self.section
        if tag in ("p", "br", "li", "div") and self.active:
            self.fields[self.active].append(" ")

    def handle_endtag(self, tag):
        if tag in ("script", "style", "svg", "noscript", "template"):
            self.skip = max(0, self.skip - 1)
            return
        if self.skip:
            return
        if tag == "span" and self.active in ("press", "heading"):
            self.spans -= 1
            if not self.spans:
                self.active = None
        if tag == "h1" or (tag in ("p", "li", "h2") and self.active in ("overview", "assessment", "actions")):
            self.active = None

    def handle_data(self, data):
        if self.active and not self.skip:
            self.fields[self.active].append(data)

    def field(self, key):
        return " ".join("".join(self.fields[key]).split())


def _excerpt(text, limit):
    # 在句末停下。避免截断“未发现”“尚不能”等改变证据方向的限定词。
    text = strip_html(text)
    if len(text) <= limit:
        return text
    ends = [x.end() for x in re.finditer(r"[.!?](?=\s|$)", text) if x.end() <= limit]
    return text[:ends[-1]] if ends else ""


def _press_excerpt(text):
    # 多病种合发的周通报常先写几段通用提醒，直接截取开头会丢掉第二节的当周数据。
    sections = re.split(r"(?<=[.!?])\s+(?=[A-Z][A-Za-z ,()-]{2,75}\s+-{4,}\s+)", text)
    if len(sections) >= 3:
        lead = _excerpt(sections[0], 265)
        excerpts = []
        for section in sections[1:]:
            title, _, body = re.split(r"(\s+-{4,}\s+)", section, maxsplit=1)
            lines = re.split(r"(?<=[.!?])\s+", body)
            if not re.search(r"\bcases?\b", lines[0], re.I) or len(lines[0]) > 260:
                continue
            if not re.search(r"\b(announced|reported|recorded|confirmed|notified|detected)\b", lines[0], re.I):
                continue
            totals = [s for s in lines[1:6] if re.match(r"Hong Kong (?:has )?recorded\b", s)
                      and len(s) <= 180 and re.search(r"\bthis year\b", s)]
            excerpts.append(" ".join([title, lines[0], *totals[:1]]))
        selected = " ".join(filter(None, [lead, *excerpts]))
        if len(excerpts) >= 2 and len(selected) <= 1100:
            return selected
    return _excerpt(text, 1100)


def official_excerpt(row, http):
    url = row["url"]
    source = row["source"]
    if row.get("kind") != "news" or not row.get("license") or not row.get("published_at"):
        return None
    when = datetime.fromisoformat(row["published_at"].replace("Z", "+00:00"))
    if when.tzinfo is None:
        return None
    if source == "ecdc" and (link := ECDC.fullmatch(url)):
        day = when.astimezone(timezone.utc).date().isoformat()
        if day != link[1]:
            return None
        page = _Page(_download(http, url))
        if page.canonical != url or page.stamp != day or page.redirects:
            return None
        title = page.field("title")
        assessment = _excerpt(page.field("assessment"), 330)
        main = _excerpt(page.field("overview"), 1149 - len(assessment))
        if not main:
            return None
        excerpt = " ".join(p for p in (main, assessment) if p and p != title)
    elif source == "hk_chp" and CHP.fullmatch(url):
        jump = _Page(_download(http, url))
        if len(jump.redirects) != 1:
            return None
        match = re.fullmatch(r"0\s*;\s*(?i:url)\s*=\s*(\S+)", jump.redirects[0].strip())
        # 部分同日官方跳转附固定字号参数。只去掉这一项，再严格匹配无查询串的原稿地址。
        target = match and HKG.fullmatch(match[1].removesuffix("?fontSize=1"))
        day = when.astimezone(HKT).strftime("%Y%m%d")
        if not target or target[1] + target[2] != day or target[3] != day:
            return None
        page = _Page(_download(http, target[0]))
        if page.redirects or (page.canonical and page.canonical != target[0]):
            return None
        title = page.field("heading")
        excerpt = _press_excerpt(page.field("press"))
    else:
        return None
    if not title or _normalized(title) != _normalized(row["title"]):
        return None
    if len(excerpt) < 90 or _normalized(excerpt) == _normalized(title):
        return None
    return excerpt


def fill_notices(rows, store, http, now, *, budget=40):
    """优先补新通报。旧记录每来源每次至多重审一条，避免一次使已审中文全部失效。"""
    if not rows or rows[0]["source"] not in ("ecdc", "hk_chp"):
        return []
    cutoff = (datetime.fromisoformat(now.replace("Z", "+00:00")) - timedelta(days=7)).date().isoformat()
    known = {r["id"]: r for r in store.iter_records(since=cutoff, source=rows[0]["source"])}
    missing = [r for r in rows if not r.get("summary") and (r.get("published_at") or "")[:10] >= cutoff
               and (ECDC.fullmatch(r["url"]) or CHP.fullmatch(r["url"]))]
    candidates = [r for r in missing if r["id"] not in known]
    candidates += [r for r in missing if r["id"] in known and not known[r["id"]].get("summary")][:1]
    start = time.monotonic()
    warnings = []
    for i, r in enumerate(candidates):
        if i >= 12 or time.monotonic() - start >= budget:
            warnings.append(f"official notice detail deferred: {len(candidates)-i}")
            break
        if i:
            time.sleep(0.4)
        try:
            excerpt = official_excerpt(r, http)
        except (ValueError, requests.RequestException, OSError):
            excerpt = None
        if excerpt:
            r["summary"] = excerpt
        else:
            warnings.append("official notice body not verified: " + r["id"])
    return warnings
