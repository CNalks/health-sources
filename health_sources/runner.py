"""采集主流程：清理已停用来源 → 逐个来源抓取 → 校验 → 写 SQLite → 按 DOI 回查补全 → 导出当日快照。
任何一个来源失败都不影响其他来源：失败来源沿用上次数据并标为 stale。补全步骤失败也不影响采集和导出。

导出期间持有 <data_dir>/.export.lock 排他锁（audit/cross-repo.md X-09）：下游只读导出（CDC-Weekly-Digest
ops/aliyun/hs-export-read）对同一文件加共享锁，拿到的 status.json 与 by-source/*.jsonl 是同一次导出的一致快照。
导出临时文件写在 <data_dir>/.tmp/（HS-03），by-source/ 里只会出现 <id>.jsonl。

run() / run_backfill() / export() 接受可选的 now（ISO 字符串），测试据此固定「当前时间」，不受真实日期影响。
"""
from __future__ import annotations

import contextlib
import json
import logging
import os
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

try:                      # Linux 服务器 / CI 都有；没有 fcntl 的平台（Windows 本地开发）导出不加锁
    import fcntl
except ImportError:       # pragma: no cover
    fcntl = None

from . import enrich as enrich_mod
from .adapters import ADAPTERS
from .http import Http
from .notice_body import fill_notices
from . import tags as tagmod
from .schema import validate
from .store import Store
from .util import now_iso

log = logging.getLogger("health_sources")
BEIJING = timezone(timedelta(hours=8))
TMP_DIR = ".tmp"                 # 导出临时文件放这里（与数据目录同一文件系统，os.replace 仍是原子的）
RUN_MAX_SECONDS = 18 * 60        # 整次采集的时间预算（systemd TimeoutStartSec 要更大），超了就把剩下的来源标失败、照常导出
STALE_FEED_DAYS = 90             # 抓取成功但最新条目早于这么多天：记 warning（feed 可能已停更，如 WHO AFRO 停在 2025-09）
EXPORT_LOCK = ".export.lock"     # 导出排他锁；hs-export-read 以共享锁读（锁文件 0644，hs-reader 只读打开即可加锁）


def load_config(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    defaults = cfg.get("defaults", {})
    ids = set()
    for src in cfg["sources"]:
        if src["id"] in ids:
            raise ValueError(f"duplicate source id {src['id']}")
        ids.add(src["id"])
        if src["adapter"] not in ADAPTERS:
            raise ValueError(f"unknown adapter {src['adapter']} for {src['id']}")
        if src["kind"] not in ("article", "news"):
            raise ValueError(f"bad kind for {src['id']}")
        for k, v in defaults.items():
            src.setdefault(k, v)
    retired = cfg.get("retired_sources") or []
    if ids & set(retired):
        raise ValueError(f"source listed as both active and retired: {sorted(ids & set(retired))}")
    return cfg


def purge_retired(cfg: dict, store: Store, now: str | None = None) -> dict[str, int]:
    """已停用来源（sources.yaml 的 retired_sources）：删除库里的记录，不再导出。"""
    out = {}
    for sid in cfg.get("retired_sources") or []:
        n = store.purge_source(sid, now)
        if n:
            log.info("retired source %s: deleted %d records", sid, n)
        out[sid] = n
    return out


def backfill_dois(cfg: dict, store: Store, now: str | None = None) -> dict:
    """旧记录（如 v0.1 时 MMWR 提前发布 / 增刊没推出 DOI）补 DOI，避免同一篇按 URL、按 DOI 各算一条。"""
    from .util import doi_from_url
    ids = [s["id"] for s in cfg["sources"] if s["kind"] == "article" and s.get("doi_from_url", True)
           and s.get("id_from") != "url"]
    out = store.backfill_dois(ids, doi_from_url, now)
    if out["rekeyed"] or out["merged"]:
        log.info("backfilled DOIs from URL: %s", out)
    return out


MMWR_DOWNLOADER_PREFIX = "https://tools.cdc.gov/api/embed/downloader/"


def merge_mmwr_aliases(cfg: dict, store: Store, now: str | None = None) -> int:
    """旧版本在 MMWR 下载跳转解析失败时按跳转地址入库，与之后按 DOI 入库的同一篇成了两条
    （公卫前沿 2026-w45 / w46 周选里出现过 doi=null 的 tools.cdc.gov 链接）。每次运行把能按标题配上 DOI 记录的删掉。"""
    n = 0
    for s in cfg["sources"]:
        if s.get("adapter") == "mmwr":
            n += store.merge_url_aliases(s["id"], MMWR_DOWNLOADER_PREFIX, now)
    if n:
        log.info("merged %d MMWR downloader-URL duplicates into their DOI records", n)
    return n


def run_enrich(cfg: dict, store: Store, now: str, http: Http | None = None, only: list[str] | None = None,
               overrides: dict | None = None) -> dict:
    conf = {**enrich_mod.DEFAULTS, **(cfg.get("enrich") or {}), **(overrides or {})}
    d = cfg.get("defaults", {})
    http = http or Http(d.get("user_agent", "health-sources/0.1"), conf.get("timeout", 20), conf.get("retries", 1))
    sources = {s["id"]: s for s in cfg["sources"] if not only or s["id"] in only}
    try:
        return enrich_mod.run(store, http, conf, sources, now)
    except Exception as exc:  # noqa: BLE001 —— 补全失败不影响主流程
        log.warning("enrich step FAILED: %s: %s", type(exc).__name__, exc)
        return {"enabled": True, "error": f"{type(exc).__name__}: {exc}"}


def collect_source(src: dict, http: Http, store: Store, now: str) -> dict:
    adapter = ADAPTERS[src["adapter"]]
    try:
        raw = adapter.fetch(src, http, now)
        good, bad = [], []
        for rec in raw:
            rec.setdefault("disease_tags", [])
            rec.setdefault("country_iso3", [])
            tagmod.apply_tags(rec)
            errs = validate(rec)
            (bad if errs else good).append((rec, errs))
        records = [r for r, _ in good]
        # 同一批里重复 id 只保留第一条
        seen, deduped = set(), []
        for r in records:
            if r["id"] not in seen:
                seen.add(r["id"])
                deduped.append(r)
        if not deduped:
            if src.get("allow_empty") and len(bad) == 0:
                warnings = list(src.pop("_warnings", []))
                store.mark_source_ok(src["id"], now, 0, warnings)
                log.info("%s ok: 0 records (empty feed allowed)", src["id"])
                return {"source": src["id"], "ok": True, "count": 0, "invalid": 0,
                        "latest": None, "warnings": warnings, "new": 0, "updated": 0, "unchanged": 0}
            raise RuntimeError(f"no valid records (raw={len(raw)}, invalid={len(bad)})")
        warnings = list(src.pop("_warnings", []))
        warnings += [f"invalid record {r.get('url')}: {e}" for r, e in bad[:5]]
        latest = max((r["published_at"] for r in deduped if r["published_at"]), default=None)
        stale_days = _age_days(latest, now)
        if stale_days is not None and stale_days > float(src.get("stale_feed_days", STALE_FEED_DAYS)):
            warnings.append(f"newest item is {stale_days:.0f} days old (feed may have stopped updating)")
        if src['id'] in ('ecdc', 'hk_chp'):
            warnings.extend(fill_notices(deduped, store, http, now))
        stats = store.upsert(deduped, now)
        store.mark_source_ok(src["id"], now, len(deduped), warnings)
        log.info("%s ok: %d records (new %d, updated %d), invalid %d, latest %s",
                 src["id"], len(deduped), stats["new"], stats["updated"], len(bad), latest)
        return {"source": src["id"], "ok": True, "count": len(deduped), "invalid": len(bad),
                "latest": latest, "warnings": warnings, **stats}
    except Exception as exc:  # noqa: BLE001 —— 隔离单个来源的任何错误
        src.pop("_warnings", None)
        msg = f"{type(exc).__name__}: {exc}"
        n = store.mark_source_failed(src["id"], now, msg)
        log.warning("%s FAILED (%s); kept %d previous records as stale", src["id"], msg, n)
        return {"source": src["id"], "ok": False, "error": msg, "stale": n}


def _age_days(iso: str | None, now: str) -> float | None:
    if not iso:
        return None
    try:
        return (datetime.fromisoformat(now) - datetime.fromisoformat(iso)).total_seconds() / 86400
    except (TypeError, ValueError):
        return None


def _mkstemp(path: Path, tmp_dir: Path | None) -> tuple[int, str]:
    """临时文件默认建在 tmp_dir（数据目录/.tmp）而不是目标目录：下游 hs-export-read 会把整个 by-source/ 打 tar，
    hs-sync 只接受 by-source/<id>.jsonl，目标目录里出现 .xxx.jsonl.abcd 临时文件（导出进行中，或进程被
    TimeoutStartSec / OOM / 断电杀掉后残留）会让公卫前沿的同步整包拒收。"""
    d = Path(tmp_dir) if tmp_dir else path.parent
    d.mkdir(parents=True, exist_ok=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    return tempfile.mkstemp(dir=d, prefix=f".{path.name}.")


def _atomic_write(path: Path, text: str, tmp_dir: Path | None = None) -> None:
    fd, tmp = _mkstemp(path, tmp_dir)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def _atomic_write_lines(path: Path, lines, tmp_dir: Path | None = None) -> tuple[int, int]:
    """逐行写临时文件再原子替换；返回 (行数, 字节数)。"""
    fd, tmp = _mkstemp(path, tmp_dir)
    n = size = 0
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            for line in lines:
                fh.write(line)
                n += 1
        os.chmod(tmp, 0o644)
        size = os.path.getsize(tmp)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return n, size


def _cleanup_tmp(data_dir: Path, max_age_seconds: float = 600) -> None:
    """清掉旧版本留在 by-source/、exports/ 里的隐藏临时文件，以及 .tmp/ 里的陈旧文件（被杀掉的进程留下的）。"""
    cutoff = time.time() - max_age_seconds
    for pattern in ("by-source/.*", "exports/.*", f"{TMP_DIR}/.*"):
        for f in data_dir.glob(pattern):
            try:
                if f.is_file() and f.stat().st_mtime < cutoff:
                    f.unlink()
            except OSError:
                pass


def _jsonl(records):
    for r in records:
        yield json.dumps(r, ensure_ascii=False, sort_keys=False) + "\n"


@contextlib.contextmanager
def export_lock(data_dir: Path):
    """导出期间的排他锁（下游 hs-export-read 用 flock -s 共享锁读）。"""
    data_dir.mkdir(parents=True, exist_ok=True)
    if fcntl is None:
        yield
        return
    fd = os.open(data_dir / EXPORT_LOCK, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        os.fchmod(fd, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _as_datetime(now: str | datetime | None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    if isinstance(now, str):
        now = datetime.fromisoformat(now.replace("Z", "+00:00"))
    return now if now.tzinfo else now.replace(tzinfo=timezone.utc)


def export(store: Store, data_dir: Path, window_days: int = 30, keep_days: int = 90, results: list | None = None,
           enrich_stats: dict | None = None, retired: dict | None = None, by_source_days: int = 400,
           now: str | datetime | None = None) -> dict:
    data_dir = Path(data_dir)
    with export_lock(data_dir):
        return _export(store, data_dir, window_days, keep_days, results, enrich_stats, retired, by_source_days,
                       _as_datetime(now))


def _export(store: Store, data_dir: Path, window_days: int, keep_days: int, results: list | None,
            enrich_stats: dict | None, retired: dict | None, by_source_days: int, now: datetime) -> dict:
    since = (now - timedelta(days=window_days)).isoformat()
    day = now.astimezone(BEIJING).date().isoformat()
    exports = data_dir / "exports"
    tmp_dir = data_dir / TMP_DIR
    _cleanup_tmp(data_dir)
    total, _ = _atomic_write_lines(exports / f"{day}.jsonl", _jsonl(store.iter_records(since=since)), tmp_dir)
    _atomic_write_lines(data_dir / "latest.jsonl", _jsonl(store.iter_records(since=since)), tmp_dir)
    # 按来源的长窗口导出：按期组织的下游（如公卫前沿取 CDC Weekly 卷期篇目）读这里
    bs_since = (now - timedelta(days=by_source_days)).isoformat()
    by_source = {}
    present = store.sources_present()
    for sid in present:
        n, size = _atomic_write_lines(data_dir / "by-source" / f"{sid}.jsonl",
                                      _jsonl(store.iter_records(since=bs_since, source=sid)), tmp_dir)
        by_source[sid] = {"records": n, "bytes": size, "path": f"by-source/{sid}.jsonl"}
    for f in (data_dir / "by-source").glob("*.jsonl"):
        if f.stem not in present:
            f.unlink()
    status = {
        "generated_at": now.replace(microsecond=0).isoformat(),
        "window_days": window_days,
        "by_source_days": by_source_days,
        "total": total,
        "sources": store.source_summary(),
        "runs": store.source_runs(),
        "by_source": by_source,
        "last_run": results or [],
        "last_enrich": enrich_stats or {},
        "enrich_attempts": store.enrich_summary(),
        "retired_sources": retired or {},
    }
    _atomic_write(data_dir / "status.json", json.dumps(status, ensure_ascii=False, indent=2) + "\n", tmp_dir)
    cutoff = (now - timedelta(days=keep_days)).astimezone(BEIJING).date().isoformat()
    for f in exports.glob("*.jsonl"):
        if f.stem < cutoff:
            f.unlink()
    return status


def export_opts(cfg: dict) -> dict:
    e = cfg.get("export") or {}
    return {"window_days": int(e.get("window_days", 30)), "by_source_days": int(e.get("by_source_days", 400))}


def run(config_path: str | Path, data_dir: str | Path, only: list[str] | None = None,
        do_enrich: bool = True, enrich_http: Http | None = None, now: str | None = None) -> list[dict]:
    cfg = load_config(config_path)
    data_dir = Path(data_dir)
    d = cfg.get("defaults", {})
    http = Http(d.get("user_agent", "health-sources/0.1"), d.get("timeout", 40), d.get("retries", 2))
    store = Store(data_dir / "health_sources.sqlite")
    fixed_now = now                # 只有调用方显式给了 now（测试）才固定导出时间；生产里 generated_at 仍是导出时刻
    now = now or now_iso()
    results = []
    budget = float((cfg.get("run") or {}).get("max_seconds", RUN_MAX_SECONDS))
    started = time.monotonic()
    try:
        retired = purge_retired(cfg, store, now)
        backfill_dois(cfg, store, now)
        merge_mmwr_aliases(cfg, store, now)
        for src in cfg["sources"]:
            if only and src["id"] not in only:
                continue
            if time.monotonic() - started > budget:
                # 某个来源拖得太久时，宁可剩下的来源这次标 stale，也要保证导出和 status.json 照常写出
                msg = f"skipped: run time budget ({budget:.0f}s) exhausted"
                n = store.mark_source_failed(src["id"], now, msg)
                log.warning("%s %s; kept %d previous records as stale", src["id"], msg, n)
                results.append({"source": src["id"], "ok": False, "error": msg, "stale": n})
                continue
            results.append(collect_source(src, http, store, now))
        if do_enrich:
            remaining = max(0.0, budget - (time.monotonic() - started))
            conf_max = float({**enrich_mod.DEFAULTS, **(cfg.get("enrich") or {})}.get("max_seconds", 300))
            over = {"max_seconds": remaining} if remaining < conf_max else None
            enrich_stats = run_enrich(cfg, store, now, enrich_http, only, overrides=over)
        else:
            enrich_stats = {"enabled": False}
        export(store, data_dir, results=results, enrich_stats=enrich_stats, retired=retired, now=fixed_now,
               **export_opts(cfg))
    finally:
        store.close()
    return results


def run_backfill(config_path: str | Path, data_dir: str | Path, sources: list[str], since: str,
                 opts: dict | None = None, http: Http | None = None, sleep=None, now: str | None = None) -> list[dict]:
    """往期回补指定来源（见 health_sources/backfill.py），之后重新导出。不改 source_runs。"""
    from . import backfill as bf
    cfg = load_config(config_path)
    data_dir = Path(data_dir)
    d = cfg.get("defaults", {})
    http = http or Http(d.get("user_agent", "health-sources/0.1"), d.get("timeout", 40), d.get("retries", 2))
    store = Store(data_dir / "health_sources.sqlite")
    fixed_now = now
    now = now or now_iso()
    out = []
    try:
        for src in cfg["sources"]:
            if sources and src["id"] not in sources:
                continue
            kw = {"sleep": sleep} if sleep else {}
            res = bf.backfill_source(src, store, http, now, since, opts, **kw)
            bf.write_report(data_dir, res)
            out.append(res)
        export(store, data_dir, now=fixed_now, **export_opts(cfg))
    finally:
        store.close()
    return out
