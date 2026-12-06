"""
金融事件采集进程（独立单实例，不下单）：官方日历和新闻 → 事件库 → 控制快照（给交易执行者读）。

来源（只接免费官方 HTTPS 地址，白名单域名，重定向后重新检查域名）：
  · BLS 发布日程页（非农、CPI）+ 发布后的新闻稿页面
  · 美联储 FOMC 日历 + 货币政策新闻 RSS + 决议声明页面
  · BEA 发布日程（PCE、GDP）+ BEA 官方新闻 RSS（找到当次发布页，采集 PCE 价格指数 / GDP 公布值；本期只观察，不进保护）
  · 白宫新闻 RSS、总统行动 RSS（两个源重叠：按规范 URL 合并，不算两个独立来源；各 feed 分别记住上次内容）
  · 美联储官员讲话 RSS；SEC 新闻稿 RSS、SEC 声明 / 讲话 RSS
本期不做 X / 推特或任何社交平台、收费数据源；记者会不做音视频转写。

节奏（工程默认值，不是到达时效承诺）：新闻 60 秒、白宫 300 秒；日历每天 06:00（新加坡）+ 事件前 60 / 10 分钟复核；
发布后 0~120 秒每 5 秒检查一次已知发布入口，之后降频；取得有效结果后 1 分钟、5 分钟各复查一次，之后每 10 分钟到 6 小时（更正 / 补齐字段）。
条件请求（ETag / Last-Modified）、同域名最少间隔、Retry-After（秒数或 HTTP 日期）和 Cache-Control / Expires 优先、
失败指数退避（最长 15 分钟），没有重试风暴。
心跳和可选新闻解耦：正式运行时新闻在单独线程轮询（独立的库连接），必需工作（日历、定时发布）每次请求前都先按需写控制快照，
单个请求最长 10 秒，所以可选新闻超时不会让控制快照过期。控制快照只有主线程（必需工作）一个发布者：新闻线程从不写它，
必需工作出错时就没有新快照（执行者看到过期）；临时文件名按进程 / 线程区分，不会互相覆盖。
新闻正文：RSS 只有摘要或部分内容时，另抓官方链接页（同样的白名单 / 大小 / 超时 / 退避），存原文快照并提取正文文字；
抓不到的明确标「仅 RSS 内容，原文未采集」和原因。
"""
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

import events_rules as R
from common import BASE_DIR
from events_store import Store

# 官方数据源（SEC 等）要求 User-Agent 里写明联系方式：请用环境变量 OKX_EVENTS_UA 换成你自己的
UA = os.environ.get("OKX_EVENTS_UA") or "okx-grid-bot-event-monitor/1.0 (official data monitor; contact: you@example.com)"
MAX_BYTES = 4 * 1024 * 1024
TIMEOUT = 10                       # 单个请求上限：保证两次控制快照之间最多被一个请求耽误（< 30 秒有效期）
BEAT_S = 5                         # 控制快照最短写入间隔
RECHECK_MS = (60_000, 300_000, 600_000)   # 取得有效结果后的复查间隔（更正 / 补齐字段），直到公布后 6 小时
CACHE_MAX_S = 6 * 3600             # 来源要求的缓存 / 退避时间上限（防止异常头部让来源永远不再检查）
BODY_PER_ROUND = 4                 # 每轮最多补抓几篇新闻原文（冷启动的历史条目慢慢补，不集中请求）
BODY_EVERY_S = 20                  # 两轮原文补抓之间至少隔多久（约每秒 0.2 个请求，冷启动 100 条约 8 分钟补完）
HOST_GAP = {"www.bls.gov": 4.0, "api.bls.gov": 10.0, "www.bea.gov": 5.0}
CTRL_DIR = os.path.join(BASE_DIR, "data", "control")
DATA_DIR = os.path.join(BASE_DIR, "data", "events")

FEEDS = {      # 名称: (地址, 普通检查间隔秒)
    "whitehouse_news": ("https://www.whitehouse.gov/news/feed/", 300),
    "whitehouse_actions": ("https://www.whitehouse.gov/presidential-actions/feed/", 300),
    "fed_monetary": ("https://www.federalreserve.gov/feeds/press_monetary.xml", 60),
    "fed_speeches": ("https://www.federalreserve.gov/feeds/speeches.xml", 300),
    "sec_press": ("https://www.sec.gov/news/pressreleases.rss", 60),
    "sec_statements": ("https://www.sec.gov/news/statements.rss", 300),
    "bea_news": (R.BEA_RSS, 300),
}
CALENDARS = {
    "bls_nfp": ("https://www.bls.gov/schedule/news_release/empsit.htm", lambda h, now: R.parse_bls_schedule(h, "nfp")),
    "bls_cpi": ("https://www.bls.gov/schedule/news_release/cpi.htm", lambda h, now: R.parse_bls_schedule(h, "cpi")),
    "fomc_calendar": ("https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
                      lambda h, now: R.parse_fomc_calendar(h)),
    "bea_schedule": ("https://www.bea.gov/news/schedule", lambda h, now: R.parse_bea_schedule(h, now)),
}


class FetchError(Exception):
    def __init__(self, msg, retry_after=None, status=None):
        super().__init__(msg)
        self.retry_after, self.status = retry_after, status


class _Redirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        host = urllib.parse.urlparse(newurl).hostname
        if urllib.parse.urlparse(newurl).scheme != "https" or host not in R.ALLOWED_HOSTS:
            raise FetchError(f"重定向到非白名单地址 {newurl}，已拒绝")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def retry_after_s(v, now=None):
    """Retry-After：秒数或 HTTP 日期都认；认不出返回 None。"""
    if not v:
        return None
    v = str(v).strip()
    if v.isdigit():
        return float(v)
    try:
        from email.utils import parsedate_to_datetime
        return max(0.0, parsedate_to_datetime(v).timestamp() - (time.time() if now is None else now))
    except (TypeError, ValueError, IndexError, OverflowError):
        return None


def cache_s(headers, now=None):
    """Cache-Control max-age / no-cache / Expires → 来源要求的最短再检查间隔（秒）。没有要求返回 None。"""
    if not headers:
        return None
    cc = (headers.get("Cache-Control") or "").lower()
    if "no-store" in cc or "no-cache" in cc:
        return None
    m = re.search(r"(?:s-maxage|max-age)\s*=\s*(\d+)", cc)
    if m:
        return float(m.group(1))
    if headers.get("Expires"):
        t = retry_after_s(headers.get("Expires"), now)
        return t if t else None
    return None


class Fetcher:
    """HTTPS GET：白名单、条件请求、大小 / 超时上限、同域名最少间隔。
    返回 (状态码, 内容, 新 etag, 新 last-modified, {"cache_s": 来源要求的缓存秒数})。"""

    def __init__(self):
        self.opener = urllib.request.build_opener(_Redirect())
        self.last_host = {}

    def get(self, url, etag=None, last_modified=None):
        u = urllib.parse.urlparse(url)
        if u.scheme != "https" or u.hostname not in R.ALLOWED_HOSTS:
            raise FetchError(f"不在官方白名单里：{url}")
        gap = HOST_GAP.get(u.hostname, 1.0) - (time.monotonic() - self.last_host.get(u.hostname, -1e9))
        if gap > 0:
            time.sleep(min(gap, 10))
        self.last_host[u.hostname] = time.monotonic()
        h = {"User-Agent": UA, "Accept": "text/html,application/xml,application/rss+xml,text/xml,*/*"}
        if etag:
            h["If-None-Match"] = etag
        if last_modified:
            h["If-Modified-Since"] = last_modified
        try:
            with self.opener.open(urllib.request.Request(url, headers=h), timeout=TIMEOUT) as r:
                body = r.read(MAX_BYTES + 1)
                if len(body) > MAX_BYTES:
                    raise FetchError(f"响应超过 {MAX_BYTES // 1024 // 1024} MB 上限")
                return r.status, body, r.headers.get("ETag"), r.headers.get("Last-Modified"), \
                    {"cache_s": cache_s(r.headers)}
        except urllib.error.HTTPError as e:
            if e.code == 304:
                return 304, b"", etag, last_modified, {"cache_s": cache_s(e.headers)}
            ra = e.headers.get("Retry-After") if e.headers else None
            raise FetchError(f"HTTP {e.code}", retry_after=retry_after_s(ra), status=e.code)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise FetchError(f"网络错误：{str(e)[:120]}")


def stale_after_s(name):
    """来源健康：最近一次成功检查超过这个秒数就显示「过期」（页面和控制台共用，集中在这里定义）。
    定时发布 / 原文补抓是按需请求，没有固定节奏，返回 None。"""
    if name in FEEDS:
        return max(900, 3 * FEEDS[name][1])
    if name in CALENDARS:
        return 26 * 3600
    return None             # 定时发布页、新闻原文补抓（news_bodies）：按需请求


CAL_SOURCE = {"bls_nfp": "bls_schedule", "bls_cpi": "bls_schedule", "fomc_calendar": "fomc_calendar",
              "bea_schedule": "bea_schedule"}


def fed_cal_id(it):
    """美联储货币政策新闻 → 日历里的当次会议 / 纪要（只按官方地址和标题的固定格式关联，认不出返回 None）。"""
    m = re.search(r"/monetary(\d{4})(\d{2})(\d{2})a\.htm$", it.get("url") or "")
    if not m:
        return None
    day = f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    t = (it.get("title") or "").lower()
    if "issues fomc statement" in t:
        return f"fomc_decision:{day}"
    if t.startswith("minutes of the federal open market committee"):
        return f"fomc_minutes:{day}"
    return None


class Worker:
    def __init__(self, data_dir=DATA_DIR, ctrl_dir=CTRL_DIR, fetcher=None, clock=time.time):
        self.data_dir = data_dir
        self.store = Store(os.path.join(data_dir, "events.sqlite"))
        self.ctrl_dir = ctrl_dir
        self.fetcher = fetcher or Fetcher()
        self.clock = clock
        self.next_cal = 0
        self.watch = {}             # cal_id -> {"next": 毫秒, "tries": n}
        self.last_heartbeat = 0
        self.db_ok = True
        self.optional_inline = True     # 测试 / 单步：新闻在 tick 里轮询；正式运行（run）改到单独线程
        self._cursor = {}
        self._body_backoff = {}         # 原文补抓：域名 -> 退避到（毫秒）

    def now_ms(self):
        return int(self.clock() * 1000)

    # ---------------- 心跳：必需工作的每个请求之前按需写一次（可选新闻在另一线程，不会拖住这里）
    def beat(self, force=False):
        if not self.db_ok and not force:
            return
        if force or self.clock() - self.last_heartbeat >= BEAT_S:
            self.write_control()
            self.last_heartbeat = self.clock()

    # ---------------- 通用：带退避的抓取。游标（ETag / Last-Modified）不在这里提交：内容落库之后才提交
    def _fetch(self, name, url, conditional=True, store=None):
        store = store or self.store
        st = store.source(name)
        now = self.clock()
        if st.get("backoff_until") and now * 1000 < st["backoff_until"]:
            return None, "backoff"
        try:
            res = self.fetcher.get(url, st.get("etag") if conditional else None,
                                   st.get("last_modified") if conditional else None)
        except FetchError as e:
            fails = (st.get("fails") or 0) + 1
            wait = e.retry_after if e.retry_after is not None else min(900, 15 * 2 ** min(fails, 6))
            wait = min(float(wait), CACHE_MAX_S)
            store.update_source(name, url=url, state="failed", error=str(e), fails=fails, last_check=self.now_ms(),
                                backoff_until=self.now_ms() + int(wait * 1000))
            return None, "failed"
        code, body, etag, lm = res[:4]
        hdr = res[4] if len(res) > 4 and isinstance(res[4], dict) else {}
        self._cursor[name] = {"etag": etag or st.get("etag"), "last_modified": lm or st.get("last_modified"),
                              "cache_s": hdr.get("cache_s"), "recv": self.now_ms()}
        upd = dict(url=url, last_ok=self.now_ms(), last_check=self.now_ms(), fails=0, error=None, backoff_until=None)
        if code == 304:
            store.update_source(name, state="ok_no_new", **upd)      # 304 只更新检查成功时间，不伪造新内容
            return None, "not_modified"
        store.update_source(name, **upd)
        return body, "ok"

    def _commit_cursor(self, name, store=None, **extra):
        c = self._cursor.get(name) or {}
        (store or self.store).update_source(name, etag=c.get("etag"), last_modified=c.get("last_modified"), **extra)

    def _next_every(self, name, every):
        cs = (self._cursor.get(name) or {}).get("cache_s")
        return max(every, min(cs or 0, CACHE_MAX_S))

    # ---------------- 日历
    def calendar_due(self, now_ms):
        if now_ms >= self.next_cal:
            return True
        for e in self.store.calendar():
            if R.EVENT_TYPES.get(e["type"], {}).get("protectable") and e["status"] != "canceled":
                for lead in (3600_000, 600_000):              # 事件前 60 / 10 分钟复核
                    if 0 <= e["scheduled_at"] - now_ms <= lead and self.store.meta(f"cal_check:{e['cal_id']}:{lead}") is None:
                        self.store.set_meta(f"cal_check:{e['cal_id']}:{lead}", now_ms)
                        return True
        return False

    def sync_calendar(self):
        now_ms = self.now_ms()
        fixed = self.store.meta("calendar_parser_version", {}) or {}
        for name, (url, parse) in CALENDARS.items():
            self.beat()
            body, st = self._fetch(name, url, conditional=False)
            if body is None:
                continue
            html = body.decode("utf-8", "replace")
            try:
                rows = parse(html, now_ms)
            except Exception as e:
                self.store.update_source(name, state="parse_failed", error=f"解析失败：{str(e)[:120]}")
                continue
            if not rows:
                self.store.update_source(name, state="parse_failed", error="页面里没有解析出任何日程（结构可能变了）")
                continue
            old = [e for e in self.store.calendar() if e["source"] == CAL_SOURCE[name]
                   and e["type"] in {r["type"] for r in rows}]
            merged, changes = R.merge_calendar(old, rows, now_ms, rows[0]["source"])
            if name == "bea_schedule" and (fixed.get(name) or 1) < R.PARSER_VERSION:
                # 升级后第一次用新 BEA 解析：只有「库里旧时间 = 旧解析规则在同一页面上得出的时间」才能确定差别来自旧解析错位；
                # 其他变化（旧解析本来就对、页面上真的改了）照常记为改期
                try:
                    v1 = {x["cal_id"]: x["scheduled_at"] for x in R._parse_bea_schedule_v1(html, now_ms)}
                except Exception:
                    v1 = {}
                oldmap = {x["cal_id"]: x for x in old}
                fixes = {cid for k, cid in changes if k == "rescheduled" and cid in oldmap
                         and v1.get(cid) == oldmap[cid]["scheduled_at"]}
                merged = [dict(e, status="scheduled", original_at=None,
                               reason="按新解析规则更正（旧版本解析错位，已用旧规则在同一页面上复核），不是官方改期")
                          if e["cal_id"] in fixes else e for e in merged]
                changes = [(k, cid) for k, cid in changes if cid not in fixes]
            fixed[name] = R.PARSER_VERSION
            with self.store.tx():
                self.store.save_calendar(merged, now_ms, name)
                self.store.set_meta("calendar_parser_version", fixed)
                self.store.update_source(name, state="ok_new" if changes else "ok_no_new",
                                         last_new=now_ms if changes else self.store.source(name).get("last_new"))
        # 下一次例行同步：明天 06:00 新加坡时间
        sg = datetime.fromtimestamp(self.clock(), R.tz(R.SG_TZ))
        nxt = sg.replace(hour=6, minute=0, second=0, microsecond=0)
        if nxt <= sg:
            nxt += timedelta(days=1)
        self.next_cal = int(nxt.timestamp() * 1000)

    # ---------------- 新闻 RSS
    def poll_feeds(self, store=None):
        store = store or self.store
        for name, (url, every) in FEEDS.items():
            now_ms = self.now_ms()
            st = store.source(name)
            if st.get("next_check") and now_ms < st["next_check"]:
                continue
            if store is self.store:
                self.beat()
            # 只有确认上次完整落库过（已初始化、并且是本版本完整抓过的）才发条件请求；
            # 旧版本留下的「有 ETag 但内容没存」的游标在这里被忽略，强制拿一次完整内容
            full_done = store.meta(f"feed_full_v2:{name}") is not None
            body, res = self._fetch(name, url, store=store, conditional=bool(st.get("initialized")) and full_done)
            recv = (self._cursor.get(name) or {}).get("recv") or self.now_ms()   # 这个 feed 实际收到响应的时间
            nxt = recv + int(self._next_every(name, every) * 1000)
            if body is None:
                store.update_source(name, next_check=nxt if res != "failed" else now_ms + every * 1000)
                continue
            t0 = time.monotonic()
            try:
                items = R.parse_rss(body, name)
            except Exception as e:
                store.update_source(name, state="parse_failed", error=f"RSS 解析失败：{str(e)[:120]}", next_check=nxt)
                continue
            backfill = not st.get("initialized")             # 冷启动：最近条目只作为历史基线，不当作刚发布
            ref = store.save_raw(body, R.content_hash(body))
            new = 0
            src = "whitehouse" if name.startswith("whitehouse") else name
            legacy_cache = {}
            # 同一事务：全部事件 + ETag 游标 + 已初始化标记。写库失败 → 游标不前进，下次仍拿完整内容补存
            with store.tx():
                for it in items:
                    cls = R.classify(it["title"], it["summary"], name, it.get("categories_raw"))
                    sid = it["url"] or it["guid"]                # 白宫两个源重叠：规范 URL 作为同一事件标识
                    parsed = self.now_ms()
                    migration = None
                    old = store.latest_event(src, sid)
                    if old and (old.get("parser_version") or 0) < 2 and store.seen(src, sid, name) is None:
                        # 升级前采集的记录（旧的内容哈希只含标题 / 摘要 / 地址）：用它保存的原文算出可比的新哈希再判断
                        prev = self._legacy_hash(store, old, sid, legacy_cache)
                        if prev == it["full_hash"] and old.get("doc_type") == cls["doc_type"]:
                            store.mark_seen(src, sid, name, it["full_hash"])     # 内容和分类都没变：只做新哈希基线
                            continue
                        if prev == it["full_hash"]:
                            migration = "内容未变，按新规则重新分类（升级迁移，不是新发布）"
                        elif prev is None:
                            migration = "升级前的原文无法比对，以本次收到的内容为准（无法确定之前是否已有变化）"
                    fields = {"summary": it["summary"], "feed": name, "categories_raw": it.get("categories_raw") or []}
                    if migration:
                        fields["migration"] = migration
                    _, _, status = store.upsert_event({
                        "source": src, "source_event_id": sid, "canonical_url": it["url"], "content_hash": it["full_hash"],
                        "title": it["title"], "kind": "news", "categories": cls["categories"], "doc_type": cls["doc_type"],
                        "cal_id": fed_cal_id(it) if name == "fed_monetary" else None,
                        "source_published_at": it["source_published_at"], "first_received_at": recv, "parsed_at": parsed,
                        "available_at": parsed, "is_backfill": 1 if (backfill or migration) else 0,
                        "parser_version": R.PARSER_VERSION, "valid": 1, "fields": fields, "raw_ref": ref,
                        "latency": {"parse_ms": round((time.monotonic() - t0) * 1000, 2),
                                    "pubdate_to_receive_ms": recv - it["source_published_at"]
                                    if it["source_published_at"] and not backfill else None,
                                    "source_time": "rss_pubdate" if it["source_published_at"] else "unknown"}}, feed=name)
                    new += status in ("new", "revision") and not backfill and not migration
                store.set_meta(f"feed_full_v2:{name}", recv)
                self._commit_cursor(name, store, initialized=1, state="ok_new" if new else "ok_no_new",
                                    last_new=recv if new else st.get("last_new"), next_check=nxt)

    @staticmethod
    def _legacy_hash(store, old, sid, cache):
        """旧记录保存的 RSS 原文里同一条目的新式内容哈希；原文不在 / 解析不了返回 None（无法比对）。"""
        ref = old.get("raw_ref")
        if not ref:
            return None
        if ref not in cache:
            raw = store.read_raw(ref)
            try:
                cache[ref] = {(i["url"] or i["guid"]): i["full_hash"] for i in R.parse_rss(raw, "legacy")} if raw else {}
            except Exception:
                cache[ref] = {}
        return cache[ref].get(sid)

    # ---------------- 新闻正文（官方链接页）
    def fetch_bodies(self, store=None, limit=BODY_PER_ROUND):
        """补抓新闻的官方链接页原文：只抓白名单 HTTPS 地址；存原文快照，提取正文文字；失败记原因并退避重试（最多 3 次）。
        正文按新闻修订各存一份。正在退避的域名在查询时就排除，名额按域名轮流分配，一个机构故障不挡住其他机构。"""
        store = store or self.store
        now = self.now_ms()
        if now - getattr(self, "_body_t", -10 ** 15) < BODY_EVERY_S * 1000:
            return
        self._body_t = now
        backing = sorted(h for h, until in self._body_backoff.items() if now < until)
        by_host = {}
        for b in store.body_todo(now, limit, exclude_hosts=backing, scan=limit * 10):
            by_host.setdefault(urllib.parse.urlparse(b["canonical_url"]).hostname or "", []).append(b)
        todo = []
        while len(todo) < limit and any(by_host.values()):       # 按域名轮流（各域名内仍是最新的优先）
            for h in list(by_host):
                if by_host[h] and len(todo) < limit:
                    todo.append(by_host[h].pop(0))
        for b in todo:
            url = b["canonical_url"]
            host = urllib.parse.urlparse(url).hostname or ""
            key = (b["source"], b["source_event_id"], b["revision"], b["content_hash"])
            if urllib.parse.urlparse(url).scheme != "https" or host not in R.ALLOWED_HOSTS:
                store.save_body(*key, url, "skipped", error="链接不在官方白名单，不抓取")
                continue
            if now < self._body_backoff.get(host, 0):
                continue                                      # 本轮中途进入退避的域名：下轮再试，不计失败次数
            try:
                res = self.fetcher.get(url, None, None)
            except FetchError as e:
                # 单篇页面 404 / 410 只记这一篇失败；限流、5xx、断网才让整个域名退避（遵守 Retry-After）
                if e.status in (404, 410, 403):
                    store.save_body(*key, url, "failed", error=str(e)[:200], next_try=now + 3600_000)
                else:
                    wait = e.retry_after if e.retry_after is not None else 120
                    self._body_backoff[host] = now + int(min(float(wait), CACHE_MAX_S) * 1000)
                    store.save_body(*key, url, "failed", error=str(e)[:200], next_try=now + 600_000)
                store.update_source("news_bodies", last_check=now, state="failed", error=f"{host}：{str(e)[:120]}")
                continue
            body = res[1] if res and res[0] == 200 else None
            if not body:
                store.save_body(*key, url, "failed", error=f"HTTP {res[0] if res else '?'}，没有内容", next_try=now + 600_000)
                continue
            store.update_source("news_bodies", url="（新闻原文补抓）", last_ok=now, last_check=now, state="ok_new",
                                error=None, last_new=now)
            text, found = R.article_text(body)
            ref = store.save_raw(body, R.content_hash(body))
            store.save_body(*key, url, "ok" if text else "empty", raw_ref=ref, chars=len(text), extracted=found,
                            error=None if found else "没认出正文区域，保存的是整页文字")

    # ---------------- 定时发布
    def _release_body(self, e):
        """当次发布的原文。BEA：先读官方新闻 RSS，按标题 + 参考期找到发布页，再读发布页。返回 (原文, 地址)。"""
        url = R.release_url(e)
        if e["type"] not in R.OBSERVE_RELEASES:
            self.beat()
            body, _ = self._fetch(f"release_{e['type']}", url)
            return body, url
        rss = self._bea_rss_fresh()                       # 共享资源：来源给的有效期内，所有报告共用已核验的那一份
        if rss is None:
            self.beat()
            rss = self._bea_rss(url)
        if rss is None:
            return None, url
        try:
            link = R.bea_release_link(rss, e)
        except Exception as ex:
            self.store.update_source("release_bea_rss", state="parse_failed", error=f"BEA RSS 解析失败：{str(ex)[:120]}")
            return None, url
        if not link:
            return None, url                                     # 还没发布：继续等
        self.beat()
        body, _ = self._fetch(f"release_{e['type']}", link)
        return body, link

    def _bea_rss_fresh(self):
        """BEA RSS 还在来源要求的缓存期内（max-age / Expires）且落盘副本完整：直接用，不再请求。"""
        c = self._cursor.get("release_bea_rss") or {}
        if not c.get("cache_s") or self.now_ms() >= c.get("recv", 0) + int(min(c["cache_s"], CACHE_MAX_S) * 1000):
            return None
        ref = self.store.meta("bea_rss_raw")
        return self.store.read_raw(ref) if ref else None

    def _bea_rss(self, url):
        """BEA 新闻 RSS（GDP / PCE 共用，只用来发现发布页链接）。200：先把原文落盘、记下引用，再提交条件请求游标；
        304：用落盘的那份 RSS 继续找链接（同一份 RSS 供所有待发布事件用，不会因为别的事件先读过就漏掉）。
        落盘的那份读不到时，马上不带条件重取一次。"""
        rss, how = self._fetch("release_bea_rss", url)
        if rss is None and how == "not_modified":
            ref = self.store.meta("bea_rss_raw")
            rss = self.store.read_raw(ref) if ref else None
            if rss is not None:
                return rss
            self.beat()
            rss, how = self._fetch("release_bea_rss", url, conditional=False)
        if rss is None:
            return None
        ref = self.store.save_raw(rss, R.content_hash(rss))
        with self.store.tx():
            self.store.set_meta("bea_rss_raw", ref)
            self._commit_cursor("release_bea_rss")
        return rss

    def _cache_until(self, names, now_ms):
        """来源要求的最早再请求时间（Cache-Control / Expires）：仍在有效期内的响应都算（共享的 BEA RSS 被别的报告取得也算）。"""
        t = 0
        for n in names:
            c = self._cursor.get(n) or {}
            if c.get("cache_s") and (c.get("recv") or 0) + int(min(c["cache_s"], CACHE_MAX_S) * 1000) > now_ms:
                t = max(t, c["recv"] + int(min(c["cache_s"], CACHE_MAX_S) * 1000))
        return t

    def watch_releases(self):
        results = self.store.results()
        for e in self.store.calendar():
            now_ms = self.now_ms()
            spec = R.EVENT_TYPES.get(e["type"]) or {}
            if e["type"] not in R.PARSERS or e["status"] == "canceled":
                continue
            t = e["scheduled_at"]
            if now_ms < t or now_ms > t + 6 * 3600_000:
                continue
            valid = (results.get(e["cal_id"]) or {}).get("valid")
            w = self.watch.setdefault(e["cal_id"], {"next": 0, "tries": 0})
            if now_ms < w["next"]:
                continue
            w["tries"] += 1
            age = (now_ms - t) / 1000
            if valid:                                           # 已取得有效结果：1 分钟、5 分钟后各复查一次，之后每 10 分钟
                w["valid_n"] = w.get("valid_n", 0) + 1
                w["next"] = now_ms + RECHECK_MS[min(w["valid_n"], len(RECHECK_MS) - 1)]
            elif spec.get("protectable"):
                w["next"] = now_ms + (5_000 if age <= 120 else 30_000 if age <= 900 else 120_000)
            else:
                w["next"] = now_ms + (30_000 if age <= 900 else 120_000)
            body, url = self._release_body(e)
            cached = self._cache_until([f"release_{e['type']}", "release_bea_rss"], now_ms)
            if cached:
                w["next"] = max(w["next"], cached)          # 来源要求的缓存期内不再请求（保护判断照常，与请求节奏无关）
            if body is None:
                continue
            recv = self.now_ms()
            t0 = time.monotonic()
            r = R.PARSERS[e["type"]](body.decode("utf-8", "replace"), e["ref_period"])
            parsed = self.now_ms()
            if not r["valid"] and r["ref_period"] and r["ref_period"] != e["ref_period"]:
                self._commit_cursor(f"release_{e['type']}")   # 还是上一期的旧报告：已处理完（不产生数值），继续等
                continue
            ref = self.store.save_raw(body, R.content_hash(body))
            h = R.release_hash(r["fields"], r["valid"], r["errors"])
            last = self.store.latest_event(f"release_{e['type']}", e["cal_id"])
            if last and R.release_hash(last.get("fields"), last.get("valid"), last.get("errors")) == h:
                h = last["content_hash"]        # 公布内容没变（只差说明性字段，或旧记录按旧算法存的哈希）：不算新修订
            with self.store.tx():
                self.store.upsert_event({
                    "source": f"release_{e['type']}", "source_event_id": e["cal_id"], "canonical_url": url,
                    "event_id": f"release_{e['type']}:{e['cal_id']}",      # 身份 = 日历事件；内容哈希只区分修订
                    "content_hash": h,
                    "title": f"{spec['name']}（{e['ref_period']}）", "kind": "release", "categories": [],
                    "doc_type": "定时发布", "cal_id": e["cal_id"], "ref_period": e["ref_period"], "scheduled_at": t,
                    # 官方页面不给实际发布时刻：不把计划时间冒充为实际发布时间（source_published_at 留空）
                    "source_published_at": None, "first_received_at": recv, "parsed_at": parsed, "available_at": parsed,
                    "is_backfill": 0, "parser_version": R.PARSER_VERSION,
                    "valid": 1 if r["valid"] else 0, "fields": r["fields"], "missing": r["missing"] + r["optional_missing"],
                    "errors": r["errors"], "raw_ref": ref,
                    "latency": {"schedule_to_receive_ms": recv - t, "parse_ms": round((time.monotonic() - t0) * 1000, 2),
                                "source_time": "official_schedule（计划时间，不是实测发布时间）"}})
                if r["valid"]:
                    self.store.pin(ref, f"{e['cal_id']} 发布原文")
                    self._apply_prior_revisions(e, r, url, ref, parsed)
                # 条件请求游标和结果在同一事务里提交：写库失败 → 游标也不前进，下次拿到完整内容重新落库（不会一直 304）
                self._commit_cursor(f"release_{e['type']}")
            if r["valid"] and not valid:
                w["valid_n"] = 0
                w["next"] = max(now_ms + RECHECK_MS[0], cached)   # 刚取得有效结果：按复查节奏查更正，但不早于来源缓存期

    def _apply_prior_revisions(self, e, r, url, ref, parsed):
        """新一期报告里写明的前几期修订（原值 → 修订值）：给前几期的发布记录追加修订版本，初值保留。"""
        for rv in (r["fields"] or {}).get("prior_revisions") or []:
            cid = f"{e['type']}:{rv['ref_period']}"
            base = self.store.latest_event(f"release_{e['type']}", cid)
            fields = dict((base or {}).get("fields") or {}, nonfarm_change=rv["revised"], revised_from=rv["previous"],
                          revised_in=e["cal_id"])
            self.store.upsert_event({
                "source": f"release_{e['type']}", "source_event_id": cid, "event_id": f"release_{e['type']}:{cid}",
                "canonical_url": url, "content_hash": R.content_hash(json.dumps(["revision", rv], sort_keys=True)),
                "title": f"{R.EVENT_TYPES[e['type']]['name']}（{rv['ref_period']}，在 {e['ref_period']} 报告中修订）",
                "kind": "release", "categories": [], "doc_type": "定时发布修订", "cal_id": cid,
                "ref_period": rv["ref_period"], "scheduled_at": (base or {}).get("scheduled_at"),
                "source_published_at": None, "first_received_at": parsed, "parsed_at": parsed, "available_at": parsed,
                "is_backfill": 0, "parser_version": R.PARSER_VERSION,
                "valid": 1 if (base or {}).get("valid") else 0, "fields": fields,
                "missing": [] if base else ["当期其他字段（本地没有这一期的初值记录，只有修订值）"], "errors": [],
                "raw_ref": ref, "latency": {"source_time": "revision_in_later_report"}})

    # ---------------- 控制快照（给交易执行者）
    def write_control(self):
        """只在事件库读写正常时写；内容是已落盘的日历和结果。写失败 → 执行者会看到快照过期。"""
        now_ms = self.now_ms()
        cal = self.store.calendar()
        keep = [e for e in cal if R.EVENT_TYPES.get(e["type"], {}).get("protectable")
                and now_ms - 2 * 86400_000 <= e["scheduled_at"] <= now_ms + 21 * 86400_000]
        vs = self.store.meta("calendar_verified", {}) or {}
        need = [vs.get(k) for k in ("bls_nfp", "bls_cpi", "fomc_calendar")]
        snap = {"written_at": now_ms, "heartbeat": now_ms, "rule_version": R.RULE_VERSION,
                "parser_version": R.PARSER_VERSION, "policy_version": R.POLICY_VERSION,
                "calendar_verified_at": min(need) if all(need) else None, "calendar": keep,
                "results": {k: v for k, v in self.store.results().items() if any(e["cal_id"] == k for e in keep)},
                "acks": self.store.meta("acks", {}) or {}}
        os.makedirs(self.ctrl_dir, exist_ok=True)
        p = os.path.join(self.ctrl_dir, "events_control.json")
        tmp = f"{p}.{os.getpid()}.{threading.get_ident()}.tmp"   # 每个写入者自己的临时文件，不会被别人改名拿走
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(snap, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, p)

    def tick(self):
        now_ms = self.now_ms()
        try:
            self.beat()
            if self.calendar_due(now_ms):
                self.sync_calendar()
            self.watch_releases()
            if self.optional_inline:
                self.poll_feeds()
                self.fetch_bodies()
            self.beat()
            self.db_ok = True
        except Exception as e:                               # 库锁 / 磁盘满等：不写新的控制快照（执行者看到过期）
            self.db_ok = False
            print(f"事件采集出错（这一轮不发布新状态）：{type(e).__name__}: {str(e)[:150]}", flush=True)

    def optional_loop(self, stop=None):
        """可选新闻：单独线程、单独的库连接和抓取器。出错只影响新闻，不影响心跳和必需来源。"""
        store = Store(os.path.join(self.data_dir, "events.sqlite"))
        w = Worker.__new__(Worker)
        w.__dict__.update(self.__dict__, store=store, _cursor={},
                          fetcher=self.fetcher if not isinstance(self.fetcher, Fetcher) else Fetcher())
        w.beat = lambda *a, **k: None                    # 新闻线程不发布控制快照：必需工作的健康只由主线程表示
        w.write_control = None                           # 防止误用（调用会直接报错）
        try:
            while not (stop and stop.is_set()):
                try:
                    w.poll_feeds(store)
                    w.fetch_bodies(store)
                except Exception as e:
                    print(f"新闻采集出错（不影响定时发布和心跳）：{type(e).__name__}: {str(e)[:150]}", flush=True)
                time.sleep(1)
        finally:
            store.close()

    def run(self):
        print("金融事件采集进程启动（只采集官方免费来源，不下单）", flush=True)
        self.optional_inline = False
        threading.Thread(target=self.optional_loop, name="events-news", daemon=True).start()
        while True:
            self.tick()
            time.sleep(1)


def worker_lock(ctrl_dir=CTRL_DIR):
    """单实例锁：同一台服务器只允许一个采集进程。返回持有的文件对象（进程退出自动释放）。"""
    import fcntl
    os.makedirs(ctrl_dir, exist_ok=True)
    f = open(os.path.join(ctrl_dir, "events_worker.lock"), "a+")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return None
    return f


def main():
    lock = worker_lock()
    if lock is None:
        print("已有事件采集进程在运行，退出", flush=True)
        return 0
    Worker().run()


if __name__ == "__main__":
    sys.exit(main())
