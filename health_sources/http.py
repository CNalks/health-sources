"""极简 HTTP 客户端：超时、重试、统一 UA。"""
from __future__ import annotations

import time
from urllib.parse import urljoin

import requests

# 这些 4xx 是暂时性的，值得重试；其余 4xx（403/404/410…）重试也不会变，直接失败，避免白等 backoff
RETRYABLE_4XX = (408, 425, 429)


class Http:
    def __init__(self, user_agent: str, timeout: float = 40, retries: int = 2, backoff: float = 3.0):
        self.session = requests.Session()
        self.session.headers["User-Agent"] = user_agent
        self.timeout = timeout
        self.retries = retries
        self.backoff = backoff

    @staticmethod
    def _check(resp: requests.Response) -> None:
        if resp.status_code >= 500 or resp.status_code in RETRYABLE_4XX:
            raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
        resp.raise_for_status()

    def get(self, url: str, params: dict | None = None, stream: bool = False) -> requests.Response:
        last: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout, stream=stream)
                self._check(resp)
                return resp
            except requests.HTTPError as exc:
                code = exc.response.status_code if exc.response is not None else None
                if code is not None and 400 <= code < 500 and code not in RETRYABLE_4XX:
                    raise                      # 403/404 等：不重试
                last = exc
            except requests.RequestException as exc:  # noqa: PERF203
                last = exc
            if attempt < self.retries:
                time.sleep(self.backoff * (attempt + 1))
        assert last is not None
        raise last

    def get_once(self, url: str, params: dict | None = None, timeout: float | None = None) -> requests.Response:
        """单次请求、不重试（可选更短的超时），给「拿不到也无妨」的辅助请求用（如 PAHO 详情页 meta description）。"""
        resp = self.session.get(url, params=params, timeout=timeout or self.timeout)
        self._check(resp)
        return resp

    def get_text_head(self, url: str, max_items: int, end_tag: bytes = b"</item>", max_bytes: int = 8_000_000) -> bytes:
        """流式读取大 feed，读够 max_items 个条目就停止，避免整份 2MB+ 文件进内存解析。"""
        resp = self.get(url, stream=True)
        buf = bytearray()
        try:
            for chunk in resp.iter_content(64 * 1024):
                buf.extend(chunk)
                if buf.count(end_tag) >= max_items or len(buf) > max_bytes:
                    break
        finally:
            resp.close()
        return bytes(buf)

    def resolve_redirect(self, url: str, timeout: float = 15) -> str | None:
        """HEAD 一次，返回跳转目标（相对 Location 按请求 URL 补全成绝对地址）；拿不到返回 None。"""
        try:
            resp = self.session.head(url, allow_redirects=False, timeout=min(self.timeout, timeout))
        except requests.RequestException:
            return None
        loc = resp.headers.get("Location")
        return urljoin(url, loc.strip()) if resp.is_redirect and loc else None
