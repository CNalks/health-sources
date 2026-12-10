"""MMWR：feed 很大（2000+ 条、约 2MB），只流式读取最新 N 条；
链接是 tools.cdc.gov 的下载跳转，解析成 cdc.gov/mmwr 原文地址并推出 DOI。

跳转没解析出来的条目**不入库**（记 warning，下次运行再试）：它的链接还是下载跳转地址，推不出 DOI，
只能按 URL 算 id；等下次解析成功又会按 DOI 算出另一个 id，同一篇就永久变成两条（URL 版既不能补全、
也不会被 backfill_dois 合并，因为下载跳转地址里没有 DOI）。"""
from __future__ import annotations

import re
import time
from urllib.parse import urlsplit

from . import rss

DOWNLOADER_HOST = "tools.cdc.gov"


def is_downloader_link(url: str) -> bool:
    parts = urlsplit(url or "")
    return parts.netloc.lower() == DOWNLOADER_HOST and "/downloader/" in parts.path.lower()


def truncate_feed(payload: bytes, max_items: int) -> bytes:
    """只保留前 max_items 个 <item>，补上闭合标签。"""
    pos = 0
    for _ in range(max_items):
        nxt = payload.find(b"</item>", pos)
        if nxt < 0:
            return payload
        pos = nxt + len(b"</item>")
    return payload[:pos] + b"\n</channel>\n</rss>\n"


def parse(payload: bytes, cfg: dict, fetched_at: str, resolved: dict[str, str] | None = None) -> list[dict]:
    """resolved 为 None：纯解析（不过滤，兼容旧调用）；给了 resolved（哪怕是空 dict）且 resolve_links 开着：
    丢掉仍是下载跳转地址的条目。"""
    payload = truncate_feed(payload, cfg.get("max_items", 30))
    if resolved:
        def sub(m: re.Match) -> bytes:
            raw = m.group(1).decode("utf-8").replace("&amp;", "&")
            target = resolved.get(raw)
            return b"<link>" + (target or raw).replace("&", "&amp;").encode() + b"</link>"
        payload = re.sub(rb"<link>([^<]+)</link>", sub, payload)
    recs = rss.parse(payload, cfg, fetched_at)
    if resolved is not None and cfg.get("resolve_links", True):
        recs = [r for r in recs if not is_downloader_link(r["url"])]
    return recs


def fetch(cfg: dict, http, fetched_at: str) -> list[dict]:
    n = cfg.get("max_items", 30)
    payload = truncate_feed(http.get_text_head(cfg["url"], n), n)
    resolved: dict[str, str] = {}
    unresolved: list[str] = []
    if cfg.get("resolve_links", True):
        retry_delay = float(cfg.get("resolve_retry_delay_seconds", 1.0))
        for m in re.finditer(rb"<item>.*?<link>([^<]+)</link>", payload, re.S):
            raw = m.group(1).decode("utf-8").replace("&amp;", "&")
            if not is_downloader_link(raw):
                continue                      # 已经是原文地址，不用解析
            target = http.resolve_redirect(raw)
            if not target:                    # 偶发超时：隔一会儿再试一次
                if retry_delay:
                    time.sleep(retry_delay)
                target = http.resolve_redirect(raw)
            if target and not is_downloader_link(target):
                resolved[raw] = target
            else:
                unresolved.append(raw)
    recs = parse(payload, cfg, fetched_at, resolved if cfg.get("resolve_links", True) else None)
    if unresolved:
        cfg.setdefault("_warnings", []).append(
            f"{len(unresolved)} item(s) skipped: download link did not resolve to cdc.gov/mmwr (retry next run)")
    return recs
