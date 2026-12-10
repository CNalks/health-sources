"""向下游订阅方单向、增量推送（阿里云 → 订阅方）。

通用：订阅方配置放 /etc/health-sources/subscribers/<name>.toml（不进仓库），密钥文件单独存放（root 0600，
systemd 用 LoadCredential 交给服务进程）。公卫前沿的订阅方叫 cdc；GHS 以后加一个文件即可。

协议（订阅方实现，见 CDC-Weekly-Digest cloudfunctions/hs-ingest；统一设计见 audit/DECISIONS.md D1–D3）：
  {action:"capabilities", subscriber}         → {ok, capabilities:[...]}（或 {ok, data:{capabilities}}）
                                                 无副作用；旧版返回 unknown action → 视为空能力
  {action:"cursor"}                           → {ok, data:{records:{updatedAt,id}|null, deleted:{deletedAt,id}|null}}
  {action:"upsert", records, deleted, cursor} → {ok, data:{written, skipped, deleted, rejected?:[{id, reason}]}}
                                                 （cursor 省略 = 补推，不动游标；逐条拒收时整批仍 ok，游标照常推进）
  {action:"heartbeat", exportGeneratedAt, runStatus, stats} → {ok}
                                                 runStatus 只有本轮把游标推到末尾时才是 "ok"，否则 "partial" / "failed"
  {action:"reconcile", subscriber, windowSince, manifestAsOf, idRange:{from,to}, part, parts, manifest:[[id, hash]...]}
                                              → {ok, data:{missing:[id], changed:[id], markedDeleted}}
     reconcile v2（订阅方声明 "reconcile.idRange" 时）：清单按 id 升序切片，每个请求体（含信封）≤ max_body_bytes − 1024；
     from 含、to 不含；第一片 from=""，最后一片 to=null，第 k 片的 to = 第 k+1 片第一个 id（区间首尾相接、覆盖全 id 空间）。
     每片独立无状态；某片失败即停，后续片不发。manifestAsOf = 生成清单前读到的库内最大 updated_at：
     订阅方不得软删除 hs_updated_at > manifestAsOf 的条目（防对账与增量推送并发误删）。
     订阅方没有该能力时：清单整体放得进一个请求 → 旧的单请求 reconcile（不带 idRange）；放不下 → 不发、记 warning、非 0 退出
     （旧版会忽略 idRange，把本片以外的窗口内条目全部标删，所以绝不能给旧版发分片）。

游标以订阅方回执为准：每次运行先问订阅方「最后确认到哪」，所以本机状态丢了也能续传；每批写完才推进，
失败就停，下一次从游标继续。fetched_at、status 不推（每天都变，选篇也不用），避免持续写入。
单条记录超过订阅方上限（默认 16 KB）时只在推送载荷里截短作者列表；仍放不下就跳过这一条但游标越过它（skippedOversize）。
"""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import secrets
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .store import Store

log = logging.getLogger(__name__)

SKIP_FIELDS = ("fetched_at", "status")
DEFAULT_CONFIG_DIR = "/etc/health-sources/subscribers"
# 订阅方单条上限（CloudBase hs-ingest MAX_RECORD_BYTES = 16 KB，按 JSON.stringify 紧凑格式计）
DEFAULT_MAX_RECORD_BYTES = 16 * 1024
_HASH_FIELD_BYTES = 90                  # ,"content_hash":"<64 hex>" 约 82 字节，留余量
# 每个请求体给信封（action / subscriber / cursor / idRange / 括号等）预留的字节数（D1：≤ max_body_bytes − 1024）
ENVELOPE_BYTES = 1024
CAP_ID_RANGE = "reconcile.idRange"
# 网络抖动（连接错误、5xx、429）对同一请求最多重试的次数（D2），指数退避，每次重新生成时间戳与 nonce
RETRIES = 3
RETRY_BACKOFF_SECONDS = 2.0


# ---------------- 记录整形 ----------------

def content_hash(rec: dict, drop: tuple[str, ...] = ()) -> str:
    """对推送内容字段（不含 hs_updated_at / sort_key / content_hash 本身）做规范化 sha256。"""
    skip = set(SKIP_FIELDS) | set(drop) | {"hs_updated_at", "sort_key", "content_hash"}
    body = {k: v for k, v in rec.items() if k not in skip}
    raw = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _compact_len(obj) -> int:
    return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def _shrink(out: dict, limit: int) -> dict | None:
    """单条超过订阅方上限时，只在推送载荷里截短作者列表（库和 JSONL 不变）；仍超限返回 None（这条跳过）。"""
    if _compact_len(out) <= limit:
        return out
    authors = out.get("authors") or []
    if isinstance(authors, list) and len(authors) > 1:
        lo, hi, best = 1, len(authors) - 1, 0
        while lo <= hi:                       # 二分找能放下的最多作者数
            mid = (lo + hi) // 2
            if _compact_len({**out, "authors": authors[:mid]}) <= limit:
                best, lo = mid, mid + 1
            else:
                hi = mid - 1
        if best:
            return {**out, "authors": authors[:best]}
    return None


def to_push(rec: dict, drop: list[str] | tuple[str, ...] | None = None,
            max_record_bytes: int | None = None) -> dict | None:
    """推送载荷。给了 max_record_bytes 时保证（含 content_hash 在内）不超过上限，放不下返回 None。
    没超限的记录与旧版逐字节相同（content_hash 不变）。对账用同一个函数，截短过的记录不会被反复当成「内容不同」。"""
    drop_t = tuple(drop or ())
    skip = set(SKIP_FIELDS) | set(drop_t)
    out = {k: v for k, v in rec.items() if k not in skip}
    if max_record_bytes:
        out = _shrink(out, max_record_bytes - _HASH_FIELD_BYTES)
        if out is None:
            return None
    out["content_hash"] = content_hash(out, drop_t)
    return out


# ---------------- 配置 ----------------

@dataclass
class Subscriber:
    name: str
    transport: str                      # tencent-scf-invoke | https-hmac
    window_days: int = 400
    batch_size: int = 100
    max_requests_per_run: int = 20
    max_body_bytes: int = 900_000       # 单次请求体上限（含 deleted 与信封）；CloudBase HTTP 网关 100 KB，见 cdc.toml.example
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES   # 单条上限（订阅方 16 KB）
    # 仅推这些 source（与 CloudBase hs-ingest SOURCES 对齐）；空 = 不限。新闻源等不得进 cdc。
    allowed_sources: list[str] = field(default_factory=list)
    # 额外丢掉的字段（CloudBase FIELDS 不含 tags）；fetched_at/status 仍由 SKIP_FIELDS 处理
    drop_fields: list[str] = field(default_factory=list)
    options: dict = field(default_factory=dict)
    credentials: dict = field(default_factory=dict)


def _read_kv(path: Path) -> dict:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def _toml_loads(text: str) -> dict:
    """tomllib 是 3.11+ 标准库；3.10 回退到 tomli（requirements.txt 按 python_version 安装）。延迟导入：dry-run 等不读 toml 的路径不受影响。"""
    try:
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - 只在 3.10 上走到
        import tomli as tomllib  # type: ignore[no-redef]
    return tomllib.loads(text)


def load_subscriber(name: str, config_dir: str | Path = DEFAULT_CONFIG_DIR) -> Subscriber:
    cfg = _toml_loads((Path(config_dir) / f"{name}.toml").read_text(encoding="utf-8"))
    sub = Subscriber(
        name=name, transport=cfg["transport"],
        window_days=int(cfg.get("window_days", 400)), batch_size=int(cfg.get("batch_size", 100)),
        max_requests_per_run=int(cfg.get("max_requests_per_run", 20)),
        max_body_bytes=int(cfg.get("max_body_bytes", 900_000)),
        max_record_bytes=int(cfg.get("max_record_bytes", DEFAULT_MAX_RECORD_BYTES)),
        allowed_sources=list(cfg.get("allowed_sources") or []),
        drop_fields=list(cfg.get("drop_fields") or []),
        options=dict(cfg.get(cfg["transport"], {})),
    )
    # 密钥：优先 systemd LoadCredential（$CREDENTIALS_DIRECTORY/<name>.secret），否则 toml 里的 credentials_file
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY")
    cred = Path(cred_dir) / f"{name}.secret" if cred_dir else None
    if not (cred and cred.exists()):
        cred = Path(cfg["credentials_file"]) if cfg.get("credentials_file") else None
    if cred:
        sub.credentials = _read_kv(cred)
    return sub


# ---------------- 通道 ----------------

class TransportError(RuntimeError):
    pass


class ScfInvokeTransport:
    """A3：腾讯云 CAM 子用户密钥（只允许对一个函数 scf:InvokeFunction）+ TC3 签名直接调用云函数。无公网路由。"""
    host = "scf.tencentcloudapi.com"
    service = "scf"
    version = "2018-04-16"

    def __init__(self, secret_id: str, secret_key: str, namespace: str, function: str,
                 region: str = "ap-shanghai", token: str | None = None, session=None, clock=time.time):
        if not secret_id or not secret_key:
            raise TransportError("missing SCF credentials")
        self._id, self._key = secret_id, secret_key
        self.namespace, self.function, self.region, self.token = namespace, function, region, token
        self.clock = clock
        if session is None:
            import requests
            session = requests.Session()
        self.session = session

    def _headers(self, action: str, payload: str) -> dict:
        ts = int(self.clock())
        date = datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")
        sha = lambda s: hashlib.sha256(s.encode("utf-8")).hexdigest()  # noqa: E731
        canon = "\n".join(["POST", "/", "", f"content-type:application/json\nhost:{self.host}\n",
                           "content-type;host", sha(payload)])
        scope = f"{date}/{self.service}/tc3_request"
        sts = "\n".join(["TC3-HMAC-SHA256", str(ts), scope, sha(canon)])
        k = lambda key, msg: hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()  # noqa: E731
        signing = k(k(k(("TC3" + self._key).encode("utf-8"), date), self.service), "tc3_request")
        sig = hmac.new(signing, sts.encode("utf-8"), hashlib.sha256).hexdigest()
        return {
            "Authorization": f"TC3-HMAC-SHA256 Credential={self._id}/{scope}, SignedHeaders=content-type;host, Signature={sig}",
            "Content-Type": "application/json", "Host": self.host, "X-TC-Action": action,
            "X-TC-Timestamp": str(ts), "X-TC-Version": self.version, "X-TC-Region": self.region,
        }

    def call(self, body: dict) -> dict:
        if self.token:
            body = {**body, "token": self.token}
        payload = json.dumps({
            "FunctionName": self.function, "Namespace": self.namespace, "Qualifier": "$LATEST",
            "InvocationType": "RequestResponse", "ClientContext": json.dumps(body, ensure_ascii=False),
        }, ensure_ascii=False)
        resp = self.session.post(f"https://{self.host}/", data=payload.encode("utf-8"),
                                 headers=self._headers("Invoke", payload), timeout=60)
        r = resp.json().get("Response", {})
        if r.get("Error"):
            raise TransportError(f"Invoke: {r['Error'].get('Code')} {r['Error'].get('Message')}")
        result = r.get("Result") or {}
        if result.get("InvokeResult", 0) != 0 or result.get("ErrMsg"):
            raise TransportError(f"function error: {str(result.get('ErrMsg'))[:300]}")
        return _check(json.loads(result.get("RetMsg") or "null"))


class HmacHttpsTransport:
    """A1：HTTP 路由 + HMAC-SHA256。签名串 = "<unix 秒>.<nonce 32 位十六进制>.<原始请求体>"，
    头 X-HS-Timestamp / X-HS-Nonce / X-HS-Signature。订阅方要求时间差 ≤300 秒、nonce 不可重用。

    网络抖动（连接错误 / 超时、HTTP 5xx、429）对同一请求最多重试 retries 次，指数退避；**每次尝试都重新取时间戳和
    nonce**。网关业务错误（如 413 EXCEED_MAX_PAYLOAD_SIZE）和 hs-ingest 的 4xx 拒收不重试。
    cursor / upsert / heartbeat / reconcile 都是幂等的（订阅方游标只进不退），重放无害。"""

    def __init__(self, url: str, secret: str, session=None, clock=time.time, nonce=None,
                 retries: int = RETRIES, backoff: float = RETRY_BACKOFF_SECONDS, sleep=time.sleep):
        if not url.startswith("https://") or not secret:
            raise TransportError("https-hmac needs an https url and a secret")
        self.url, self._secret, self.clock = url, secret.encode("utf-8"), clock
        self.nonce = nonce or (lambda: secrets.token_hex(16))
        self.retries, self.backoff, self.sleep = max(0, int(retries)), float(backoff), sleep
        if session is None:
            import requests
            session = requests.Session()
        self.session = session

    def _post_once(self, raw: bytes):
        ts = str(int(self.clock()))
        nonce = self.nonce()
        sig = hmac.new(self._secret, ts.encode() + b"." + nonce.encode() + b"." + raw, hashlib.sha256).hexdigest()
        return self.session.post(self.url, data=raw, timeout=60, headers={
            "Content-Type": "application/json", "X-HS-Timestamp": ts, "X-HS-Nonce": nonce, "X-HS-Signature": sig})

    def call(self, body: dict) -> dict:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        last: TransportError | None = None
        for attempt in range(self.retries + 1):
            if attempt:
                self.sleep(self.backoff * (2 ** (attempt - 1)))
            try:
                resp = self._post_once(raw)
            except OSError as exc:            # requests.RequestException 是 OSError 子类：连接失败 / 超时
                last = TransportError(f"network error: {type(exc).__name__}")
                log.warning("subscriber call %s attempt %d/%d: %s", body.get("action"), attempt + 1,
                            self.retries + 1, last)
                continue
            status = int(getattr(resp, "status_code", 200) or 200)
            retryable = status == 429 or status >= 500
            try:
                data = resp.json()
            except ValueError:
                last = TransportError(f"subscriber returned non-JSON (HTTP {status})")
                if retryable:
                    continue
                raise last from None
            if isinstance(data, dict) and "ok" not in data and data.get("code"):
                # 网关自身的错误（如 EXCEED_MAX_PAYLOAD_SIZE），不是 hs-ingest 的返回
                last = TransportError(f"gateway HTTP {status}: {str(data.get('code'))[:80]}")
                if retryable:
                    continue
                raise last
            if retryable and not (isinstance(data, dict) and data.get("ok")):
                try:
                    _check(data)
                except TransportError as exc:
                    last = TransportError(f"HTTP {status}: {exc}")
                continue
            return _check(data)
        assert last is not None
        raise last


def _check(res) -> dict:
    if not isinstance(res, dict) or not res.get("ok"):
        err = (res or {}).get("error") if isinstance(res, dict) else res
        raise TransportError(f"subscriber rejected: {json.dumps(err, ensure_ascii=False)[:300]}")
    data = res.get("data")
    data = dict(data) if isinstance(data, dict) else {}
    # D1 文本把 capabilities / rejected 写在顶层（{ok, capabilities}），hs-ingest 现行信封放在 data 里：两种都认
    for k, v in res.items():
        if k not in ("ok", "data", "error") and k not in data:
            data[k] = v
    return data


def make_transport(sub: Subscriber):
    o, c = sub.options, sub.credentials
    if sub.transport == "tencent-scf-invoke":
        return ScfInvokeTransport(c.get("TENCENTCLOUD_SECRETID", ""), c.get("TENCENTCLOUD_SECRETKEY", ""),
                                  namespace=o["namespace"], function=o.get("function", "hs-ingest"),
                                  region=o.get("region", "ap-shanghai"), token=c.get("HS_INGEST_TOKEN") or None)
    if sub.transport == "https-hmac":
        return HmacHttpsTransport(o["url"], c.get("HS_INGEST_SECRET", ""))
    raise TransportError(f"unknown transport {sub.transport}")


# ---------------- 推送 / 对账 ----------------

def window_since(now: datetime, days: int) -> str:
    return (now - timedelta(days=days)).replace(microsecond=0).isoformat()


def _size(it) -> int:
    """与请求体相同口径（json.dumps 默认分隔符、UTF-8）的字节数。"""
    return len(json.dumps(it, ensure_ascii=False).encode("utf-8"))


def _fit(items: list, max_bytes: int) -> list:
    """按请求体预算截断（至少保留 1 条）。每条另计 2 字节分隔符（", "）。"""
    out, size = [], 0
    for it in items:
        n = _size(it) + 2
        if out and size + n > max_bytes:
            break
        out.append(it)
        size += n
    return out


def _deleted_payload(dels: list[dict]) -> list[dict]:
    return [{"id": d["id"], "source": d["source"], "deletedAt": d["deleted_at"], "reason": d["reason"]} for d in dels]


def _note_rejected(sub: Subscriber, res: dict) -> int:
    rejected = res.get("rejected") or []
    if not isinstance(rejected, list):
        return 0
    for r in rejected[:20]:
        r = r if isinstance(r, dict) else {"id": r}
        log.warning("subscriber %s rejected record %s: %s", sub.name, str(r.get("id"))[:32], str(r.get("reason"))[:200])
    if len(rejected) > 20:
        log.warning("subscriber %s rejected %d more record(s)", sub.name, len(rejected) - 20)
    return len(rejected)


HEARTBEAT_STATS = ("records", "deleted", "written", "skipped", "rejected", "skippedOversize", "complete")


def _heartbeat(transport, sub: Subscriber, export_generated_at: str | None, run_status: str, stats: dict) -> None:
    transport.call({"action": "heartbeat", "subscriber": sub.name, "exportGeneratedAt": export_generated_at,
                    "runStatus": run_status, "stats": {k: stats.get(k) for k in HEARTBEAT_STATS}})


def push(store: Store, transport, sub: Subscriber, export_generated_at: str | None = None,
         now: datetime | None = None, run_status: str = "ok") -> dict:
    now = now or datetime.now(timezone.utc)
    since = window_since(now, sub.window_days)
    sources = sub.allowed_sources or None
    drop = sub.drop_fields or []
    max_rec = getattr(sub, "max_record_bytes", None)
    rc = dc = None
    stats = {"requests": 0, "records": 0, "deleted": 0, "written": 0, "skipped": 0, "rejected": 0,
             "skippedOversize": 0, "complete": False, "cursorBefore": None}
    try:
        cur = transport.call({"action": "cursor"})
        stats["requests"] += 1
        rc, dc = cur.get("records"), cur.get("deleted")
        stats["cursorBefore"] = {"records": rc, "deleted": dc}
        for _ in range(sub.max_requests_per_run):
            raw_dels = store.tombstones_since(dc, sub.batch_size, sources=sources)
            # 墓碑先占预算（最多一半），剩下的才给 records；信封另留 ENVELOPE_BYTES（HS-09 / X-05）
            dels = _fit(_deleted_payload(raw_dels), max(sub.max_body_bytes // 2, 1)) if raw_dels else []
            budget = sub.max_body_bytes - ENVELOPE_BYTES - _size(dels)
            raw = store.changed_since(rc, since, sub.batch_size, sources=sources)
            recs, size, last_raw = [], 0, None
            for r in raw:
                p = to_push(r, drop, max_rec)
                if p is None:                 # 单条放不下：跳过但游标照样越过它，免得整条推送卡死（HS-04）
                    stats["skippedOversize"] += 1
                    log.warning("push %s: record %s exceeds %s bytes even after trimming authors; skipped",
                                sub.name, r["id"], max_rec)
                    last_raw = r
                    continue
                n = _size(p) + 2
                if recs and size + n > budget:
                    break
                recs.append(p)
                size += n
                last_raw = r
            if last_raw is None and not dels:
                stats["complete"] = True
                break
            nrc = {"updatedAt": last_raw["hs_updated_at"], "id": last_raw["id"]} if last_raw else rc
            ndc = {"deletedAt": dels[-1]["deletedAt"], "id": dels[-1]["id"]} if dels else dc
            res = transport.call({
                "action": "upsert", "subscriber": sub.name, "records": recs, "deleted": dels,
                "cursor": {"records": nrc, "deleted": ndc},
            })
            stats["requests"] += 1
            stats["records"] += len(recs)
            stats["deleted"] += len(dels)
            stats["written"] += int(res.get("written", 0) or 0)
            stats["skipped"] += int(res.get("skipped", 0) or 0)
            # 逐条拒收（D2）：整批仍 ok，游标照常推进；拒收明细进日志与心跳 stats，周对账会再报 missing
            stats["rejected"] += _note_rejected(sub, res)
            rc, dc = nrc, ndc              # 订阅方确认后才推进
    except Exception:
        stats["cursorAfter"] = {"records": rc, "deleted": dc}
        # HS-28 / D3：失败也发心跳（runStatus=failed，不声明导出时间），订阅方看得到；心跳本身失败不掩盖原异常
        try:
            _heartbeat(transport, sub, None, "failed", stats)
            stats["requests"] += 1
        except Exception as hb_exc:  # noqa: BLE001
            log.warning("push %s: failed-heartbeat not delivered: %s", sub.name, hb_exc)
        raise
    stats["cursorAfter"] = {"records": rc, "deleted": dc}
    if stats["rejected"]:
        log.warning("push %s: subscriber rejected %d record(s) this run", sub.name, stats["rejected"])
    # 心跳：每次运行结束都发（订阅方据此判断导出是否已更新），不含条目。
    # runStatus 只有本轮把游标推到末尾（complete）时才是 ok；订阅方只在 ok 时记 lastCompleteExportGeneratedAt（D3）。
    _heartbeat(transport, sub, export_generated_at, run_status if stats["complete"] else "partial", stats)
    stats["requests"] += 1
    return stats


def get_capabilities(transport, sub: Subscriber) -> set[str]:
    """D1：先问订阅方支持什么。调用失败或旧版返回 unknown action → 空能力。"""
    try:
        res = transport.call({"action": "capabilities", "subscriber": sub.name})
    except TransportError as exc:
        log.info("subscriber %s: no capabilities (%s); assuming legacy protocol", sub.name, exc)
        return set()
    caps = res.get("capabilities") if isinstance(res, dict) else None
    return {c for c in caps if isinstance(c, str)} if isinstance(caps, list) else set()


def _reconcile_envelope(sub: Subscriber, since: str, as_of: str | None) -> dict:
    return {"action": "reconcile", "subscriber": sub.name, "windowSince": since, "manifestAsOf": as_of}


def manifest_parts(manifest: list, max_body_bytes: int, envelope: dict) -> list[dict]:
    """把按 id 升序的 [[id, hash], ...] 切成若干片，返回每片的 {idRange, part, parts, manifest}。
    每片请求体（含信封）≤ max_body_bytes − ENVELOPE_BYTES；区间首尾相接：第一片 from=""，最后一片 to=null，
    第 k 片的 to = 第 k+1 片第一个 id。空清单 = 一片（from="", to=null, manifest=[]）。"""
    probe = {**envelope, "idRange": {"from": "f" * 16, "to": "f" * 16}, "part": 999999, "parts": 999999, "manifest": []}
    limit = max_body_bytes - ENVELOPE_BYTES - _size(probe)
    chunks: list[list] = []
    cur: list = []
    size = 0
    for m in manifest:
        n = _size(m) + 2
        if cur and size + n > limit:
            chunks.append(cur)
            cur, size = [], 0
        cur.append(m)
        size += n
    if cur or not chunks:
        chunks.append(cur)
    parts = []
    for k, chunk in enumerate(chunks):
        lo = "" if k == 0 else chunk[0][0]
        hi = chunks[k + 1][0][0] if k + 1 < len(chunks) else None
        parts.append({"idRange": {"from": lo, "to": hi}, "part": k, "parts": len(chunks), "manifest": chunk})
    return parts


def reconcile(store: Store, transport, sub: Subscriber, now: datetime | None = None) -> dict:
    """每周对账（reconcile v2，D1）：发窗口内全部 id + content_hash，订阅方回「缺失 / hash 不同」，这里补推（不动游标）；
    区间内清单里没有、订阅方还没标删除、且 hs_updated_at ≤ manifestAsOf 的，由订阅方标 deleted（reason=reconcile）。
    返回 stats；stats["complete"] 为 False 时 CLI 以非 0 退出。"""
    now = now or datetime.now(timezone.utc)
    since = window_since(now, sub.window_days)
    sources = sub.allowed_sources or None
    drop = sub.drop_fields or []
    max_rec = getattr(sub, "max_record_bytes", None)
    # manifestAsOf 必须在读清单**之前**取：之后提交的写入（HS-01 严格递增戳）都 > 它，订阅方不会误删
    as_of = store.max_updated_at() or now.astimezone(timezone.utc).replace(microsecond=0).isoformat()
    by_id: dict[str, dict] = {}
    manifest: list[list[str]] = []
    oversized = 0
    for r in store.window_records(since, sources=sources):
        p = to_push(r, drop, max_rec)
        if p is None:
            oversized += 1
            continue
        manifest.append([p["id"], p["content_hash"]])
        by_id[p["id"]] = p
    manifest.sort(key=lambda m: m[0])         # window_records 已 ORDER BY id；这里再保证一次（码点序 = SQLite/JS 序）
    stats = {"manifest": len(manifest), "manifestAsOf": as_of, "parts": 0, "partsDone": 0, "missing": 0,
             "changed": 0, "resent": 0, "rejected": 0, "leftover": 0, "markedDeleted": 0, "requests": 0,
             "skippedOversize": oversized, "capabilities": [], "complete": False, "error": None}
    if not manifest:
        # 空清单会让订阅方把窗口内全部条目标删（例如数据目录指错）：不发
        stats["error"] = "empty manifest: refusing to reconcile (would mark everything deleted)"
        log.warning("reconcile %s: %s", sub.name, stats["error"])
        return stats
    caps = get_capabilities(transport, sub)
    stats["requests"] += 1
    stats["capabilities"] = sorted(caps)
    env = _reconcile_envelope(sub, since, as_of)
    if CAP_ID_RANGE in caps:
        bodies = [{**env, **part} for part in manifest_parts(manifest, sub.max_body_bytes, env)]
    else:
        body = {**env, "manifest": manifest}          # 旧协议：单请求、不带 idRange（旧版忽略 manifestAsOf）
        if _size(body) > sub.max_body_bytes - ENVELOPE_BYTES:
            stats["error"] = (f"manifest of {len(manifest)} entries ({_size(body)} bytes) does not fit one request "
                              f"(limit {sub.max_body_bytes - ENVELOPE_BYTES}) and subscriber lacks {CAP_ID_RANGE}; "
                              "not sent (deploy the subscriber's reconcile v2 first)")
            log.warning("reconcile %s: %s", sub.name, stats["error"])
            return stats
        bodies = [body]
    stats["parts"] = len(bodies)
    missing: list[str] = []
    changed: list[str] = []
    for body in bodies:
        try:
            res = transport.call(body)
        except TransportError as exc:
            # 某片失败即停，后续片不发；已完成的片在订阅方各自自洽
            stats["error"] = f"part {body.get('part', 0)}/{len(bodies)} failed: {exc}"
            log.warning("reconcile %s: %s", sub.name, stats["error"])
            break
        stats["requests"] += 1
        stats["partsDone"] += 1
        missing += [i for i in res.get("missing", []) if isinstance(i, str)]
        changed += [i for i in res.get("changed", []) if isinstance(i, str)]
        stats["markedDeleted"] += int(res.get("markedDeleted", 0) or 0)
    stats["missing"], stats["changed"] = len(missing), len(changed)
    todo = [by_id[i] for i in dict.fromkeys([*missing, *changed]) if i in by_id]
    budget = sub.max_body_bytes - ENVELOPE_BYTES - _size([])
    resend_requests = 0
    while todo and resend_requests < sub.max_requests_per_run:
        chunk = _fit(todo[:sub.batch_size], budget)
        res = transport.call({"action": "upsert", "subscriber": sub.name, "records": chunk, "deleted": []})
        stats["rejected"] += _note_rejected(sub, res)
        todo = todo[len(chunk):]
        stats["resent"] += len(chunk)
        resend_requests += 1
    stats["requests"] += resend_requests
    stats["leftover"] = len(todo)
    if todo:
        log.warning("reconcile %s: %d record(s) left to resend (max_requests_per_run)", sub.name, len(todo))
    stats["complete"] = stats["error"] is None
    return stats


DRY_RUN_CAPABILITIES = ("reconcile.idRange", "upsert.rejected", "heartbeat.complete")


class DryRunTransport:
    """不联网：游标为空（等于首次全量），统计会发多少。默认按 reconcile v2 订阅方统计分片。"""

    def __init__(self, capabilities: tuple[str, ...] | list[str] | None = DRY_RUN_CAPABILITIES):
        self.calls: list[dict] = []
        self.capabilities = list(capabilities) if capabilities is not None else None

    def call(self, body: dict) -> dict:
        self.calls.append({"action": body["action"], "records": len(body.get("records") or []),
                           "deleted": len(body.get("deleted") or []),
                           "manifest": len(body.get("manifest") or []),
                           "bytes": _size(body)})
        if body["action"] == "capabilities":
            if self.capabilities is None:
                raise TransportError("subscriber rejected: unknown action")
            return {"capabilities": list(self.capabilities)}
        if body["action"] == "cursor":
            return {"records": None, "deleted": None}
        if body["action"] == "reconcile":
            return {"missing": [m[0] for m in body["manifest"]], "changed": [], "markedDeleted": 0}
        return {"written": len(body.get("records") or []), "skipped": 0}


def read_export_generated_at(data_dir: Path) -> str | None:
    try:
        return json.loads((Path(data_dir) / "status.json").read_text(encoding="utf-8")).get("generated_at")
    except (OSError, ValueError):
        return None


__all__ = ["push", "reconcile", "get_capabilities", "manifest_parts", "load_subscriber", "make_transport",
           "DryRunTransport", "ScfInvokeTransport", "HmacHttpsTransport", "content_hash", "to_push", "TransportError"]
