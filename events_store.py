"""
金融事件库（SQLite，标准库）：来源状态、日历（带版本）、事件（带修订）、元数据。

· WAL 模式 + 短事务 + 有限等待（busy_timeout 2 秒）：写库失败就抛异常，调用方不发布新的可执行状态
· 事件去重：同一来源按 source_event_id（GUID / 规范 URL）；内容变了 → 新修订，旧修订和初值保留
· 重叠来源（白宫两个 feed）：每个 feed 记住自己上次看到的内容；只有某个 feed 自己的内容变了才可能产生修订；
  另一个 feed 正在提供的旧内容（缓存较旧）不会覆盖新内容，也不会来回制造修订；内容不一致时标记 conflict。
  同一来源后来回到以前的内容（例如官方更正后又改回）是真实的新修订，照常记录并标明回到了第几版
· 新闻正文：RSS 只有摘要 / 链接时，另抓官方链接页原文（bodies 表按新闻修订各存一份：状态、原文引用、字数、失败原因），详情区分正文和摘要
· 事务可嵌套：多条事件 + 来源游标（ETag）在同一个事务里提交，写库失败时游标也不前进
· 原文存 data/events/raw/<哈希>.gz，库里只存引用；被验证报告引用的快照登记为 pinned，不会被清理
· 一致性备份用 sqlite3 的 backup API（WAL 写入中也安全），不能直接复制主库文件
"""
import gzip
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
import zlib
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS sources(source TEXT PRIMARY KEY, url TEXT, state TEXT, last_ok INTEGER, last_new INTEGER,
  last_check INTEGER, next_check INTEGER, error TEXT, fails INTEGER DEFAULT 0, backoff_until INTEGER,
  etag TEXT, last_modified TEXT, initialized INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS calendar(cal_id TEXT, version INTEGER, type TEXT, ref_period TEXT, scheduled_at INTEGER,
  status TEXT, original_at INTEGER, reason TEXT, source TEXT, saved_at INTEGER, PRIMARY KEY(cal_id, version));
CREATE TABLE IF NOT EXISTS events(event_id TEXT, revision INTEGER, source TEXT, source_event_id TEXT, canonical_url TEXT,
  content_hash TEXT, title TEXT, kind TEXT, categories TEXT, doc_type TEXT, cal_id TEXT, ref_period TEXT,
  scheduled_at INTEGER, source_published_at INTEGER, first_received_at INTEGER, parsed_at INTEGER, available_at INTEGER,
  is_backfill INTEGER, parser_version INTEGER, valid INTEGER, fields TEXT, missing TEXT, errors TEXT, raw_ref TEXT,
  latency TEXT, PRIMARY KEY(event_id, revision));
CREATE INDEX IF NOT EXISTS ev_src ON events(source, source_event_id);
CREATE INDEX IF NOT EXISTS ev_cal ON events(cal_id);
CREATE TABLE IF NOT EXISTS pinned(raw_ref TEXT PRIMARY KEY, why TEXT, t INTEGER);
CREATE TABLE IF NOT EXISTS feed_seen(source TEXT, source_event_id TEXT, feed TEXT, content_hash TEXT, t INTEGER,
  PRIMARY KEY(source, source_event_id, feed));
CREATE TABLE IF NOT EXISTS bodies(source TEXT, source_event_id TEXT, revision INTEGER, content_hash TEXT, url TEXT,
  status TEXT, raw_ref TEXT, chars INTEGER, extracted INTEGER, tries INTEGER DEFAULT 0, next_try INTEGER, error TEXT,
  fetched_at INTEGER, PRIMARY KEY(source, source_event_id, revision));
"""


def now_ms():
    return int(time.time() * 1000)


class Store:
    def __init__(self, path, raw_dir=None):
        self.path = path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.raw_dir = raw_dir or os.path.join(os.path.dirname(path), "raw")
        self.db = sqlite3.connect(path, timeout=2.0, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=2000")
        self.db.execute("PRAGMA synchronous=NORMAL")
        cols = {r[1] for r in self.db.execute("PRAGMA table_info(bodies)")}
        if cols and "revision" not in cols:
            # 第二轮候选的正文表按内容哈希关联（同一条新闻回到旧内容时会借用旧正文）。只是可重抓的缓存、从未上线：
            # 换成按修订关联的新表，正文之后重新补抓
            self.db.execute("DROP TABLE bodies")
        self.db.executescript(SCHEMA)
        self._depth = 0

    @contextmanager
    def tx(self):
        if self._depth:                                   # 已在外层事务里：一起提交 / 一起回滚
            self._depth += 1
            try:
                yield self.db
            finally:
                self._depth -= 1
            return
        self.db.execute("BEGIN IMMEDIATE")
        self._depth = 1
        try:
            yield self.db
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        finally:
            self._depth = 0

    def close(self):
        self.db.close()

    # ---------------- 元数据
    def meta(self, k, default=None):
        r = self.db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return json.loads(r["v"]) if r else default

    def set_meta(self, k, v, db=None):
        (db or self.db).execute("INSERT OR REPLACE INTO meta(k, v) VALUES(?, ?)", (k, json.dumps(v)))

    # ---------------- 来源状态
    def source(self, name):
        r = self.db.execute("SELECT * FROM sources WHERE source=?", (name,)).fetchone()
        return dict(r) if r else {"source": name, "fails": 0, "initialized": 0}

    def update_source(self, name, **kw):
        cur = self.source(name)
        cur.update(kw, source=name)
        cols = [c for c in ("source", "url", "state", "last_ok", "last_new", "last_check", "next_check", "error", "fails",
                            "backoff_until", "etag", "last_modified", "initialized") if c in cur]
        with self.tx() as db:
            db.execute(f"INSERT OR REPLACE INTO sources({','.join(cols)}) VALUES({','.join('?' * len(cols))})",
                       [cur[c] for c in cols])

    def sources(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM sources ORDER BY source")]

    # ---------------- 日历（每次变化追加一个版本）
    def calendar(self):
        """每个事件的最新版本；版本不止一个时带 history（各版本的时间 / 状态 / 本地保存时间），回放据此按当时已知推进。"""
        rows = self.db.execute("SELECT c.* FROM calendar c JOIN (SELECT cal_id, MAX(version) v FROM calendar GROUP BY cal_id)"
                               " m ON c.cal_id=m.cal_id AND c.version=m.v ORDER BY scheduled_at").fetchall()
        out = [dict(r) for r in rows]
        multi = {e["cal_id"] for e in out if (e.get("version") or 1) > 1}
        if multi:
            hist = {}
            for r in self.db.execute("SELECT cal_id, version, scheduled_at, status, original_at, reason, saved_at FROM calendar"
                                     " ORDER BY cal_id, version"):
                if r["cal_id"] in multi:
                    hist.setdefault(r["cal_id"], []).append(dict(r))
            for e in out:
                if e["cal_id"] in hist:
                    e["history"] = hist[e["cal_id"]]
        return out

    def calendar_history(self):
        """日历的全部版本（带 saved_at = 本地首次知道这个版本的时间），回放按「当时已知的版本」推进。"""
        return [dict(r) for r in self.db.execute("SELECT * FROM calendar ORDER BY saved_at, cal_id, version")]

    def save_calendar(self, entries, verified_at, source):
        cur = {e["cal_id"]: e for e in self.calendar()}
        n = 0
        with self.tx() as db:
            for e in entries:
                o = cur.get(e["cal_id"])
                if o and all(o.get(k) == e.get(k) for k in ("scheduled_at", "status", "type", "ref_period")):
                    continue
                v = (o["version"] + 1) if o else 1
                db.execute("INSERT INTO calendar VALUES(?,?,?,?,?,?,?,?,?,?)",
                           (e["cal_id"], v, e["type"], e["ref_period"], e["scheduled_at"], e.get("status", "scheduled"),
                            e.get("original_at"), e.get("reason", ""), e.get("source", source), now_ms()))
                n += 1
            vs = self.meta("calendar_verified", {}) or {}
            vs[source] = verified_at
            self.set_meta("calendar_verified", vs, db)
        return n

    # ---------------- 原文
    def save_raw(self, content, h):
        """原文快照（内容不变的只读文件）。已存在但读不出 / 内容不对（截断、坏 gzip）的会被安全替换。
        每个写入者用自己唯一的临时文件再原子改名：主线程和新闻线程同时存同一份 RSS 不会互相移走临时文件。"""
        data = content if isinstance(content, bytes) else content.encode()
        p = os.path.join(self.raw_dir, h[:2], h + ".gz")
        if os.path.exists(p) and self._read_file(p) == data:
            return h
        os.makedirs(os.path.dirname(p), exist_ok=True)
        tmp = os.path.join(os.path.dirname(p), f".{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}.{h}.gz.tmp")
        try:
            with gzip.open(tmp, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileobj.fileno())
            os.replace(tmp, p)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
        if self._read_file(p) != data:               # 写完核对：读回来必须完整一致
            raise OSError(f"原文快照 {h[:12]} 写入后核对不一致")
        return h

    @staticmethod
    def _read_file(p):
        try:
            with gzip.open(p, "rb") as f:
                return f.read()
        except (OSError, EOFError, zlib.error, ValueError):     # 不存在、截断、坏 gzip：都当作没有可用原文
            return None

    def read_raw(self, ref):
        if not ref:
            return None
        return self._read_file(os.path.join(self.raw_dir, ref[:2], ref + ".gz"))

    def pin(self, ref, why):
        with self.tx() as db:
            db.execute("INSERT OR REPLACE INTO pinned VALUES(?,?,?)", (ref, why, now_ms()))

    def prune_raw(self, keep_days=180):
        pinned = {r["raw_ref"] for r in self.db.execute("SELECT raw_ref FROM pinned")}
        cut = time.time() - keep_days * 86400
        n = 0
        for root, _, files in os.walk(self.raw_dir):
            for f in files:
                ref = f.replace(".gz", "")
                p = os.path.join(root, f)
                if ref not in pinned and os.path.getmtime(p) < cut:
                    os.remove(p)
                    n += 1
        return n

    # ---------------- 事件（同源去重 + 修订）
    def upsert_event(self, ev, feed=None):
        """ev 需要 source、source_event_id、content_hash 等字段。返回 (event_id, revision, 状态)：
        new = 新事件；dup = 完全重复；stale = 已记录过的旧版本再次出现（不覆盖新内容）；
        revision = 内容变化的新修订（旧修订保留）。feed = 同一来源下的具体 feed（重叠来源各自记住上次内容）。"""
        with self.tx():
            return self._upsert_event(ev, feed)

    def _upsert_event(self, ev, feed):
        key = (ev["source"], ev["source_event_id"])
        r = self.db.execute("SELECT event_id, revision, content_hash FROM events WHERE source=? AND source_event_id=?"
                            " ORDER BY revision DESC LIMIT 1", key).fetchone()
        if feed:
            seen = self.db.execute("SELECT content_hash FROM feed_seen WHERE source=? AND source_event_id=? AND feed=?",
                                   key + (feed,)).fetchone()
            self.db.execute("INSERT OR REPLACE INTO feed_seen VALUES(?,?,?,?,?)", key + (feed, ev["content_hash"], now_ms()))
            if r and seen and seen["content_hash"] == ev["content_hash"]:
                return r["event_id"], r["revision"], "dup"     # 这个 feed 自己没变：不管和其他 feed 是否一致都不算修订
        if r and r["content_hash"] == ev["content_hash"]:
            return r["event_id"], r["revision"], "dup"
        old = self.db.execute("SELECT revision FROM events WHERE source=? AND source_event_id=? AND content_hash=? "
                              "ORDER BY revision LIMIT 1", key + (ev["content_hash"],)).fetchone() if r else None
        if old and feed and self.db.execute(
                "SELECT 1 FROM feed_seen WHERE source=? AND source_event_id=? AND feed<>? AND content_hash=?",
                key + (feed, ev["content_hash"])).fetchone():
            return r["event_id"], r["revision"], "stale"       # 另一个 feed 正提供这份旧内容（缓存较旧）：保留最新修订
        if old:                                               # 同一来源真的回到以前的内容：是新修订，标明回到哪一版
            fields = ev.get("fields") if isinstance(ev.get("fields"), dict) else {}
            ev = dict(ev, fields=dict(fields, reverted_to_revision=old["revision"]))
        if feed:
            others = {x["content_hash"] for x in self.db.execute(
                "SELECT content_hash FROM feed_seen WHERE source=? AND source_event_id=? AND feed<>?", key + (feed,))}
            if others - {ev["content_hash"]}:
                fields = ev.get("fields") if isinstance(ev.get("fields"), dict) else {}
                ev = dict(ev, fields=dict(fields, conflict="重叠来源当前内容不一致，哪个更新无法确定"))
        eid = r["event_id"] if r else self._new_event_id(ev)
        rev = (r["revision"] + 1) if r else 1
        cols = ("event_id", "revision", "source", "source_event_id", "canonical_url", "content_hash", "title", "kind",
                "categories", "doc_type", "cal_id", "ref_period", "scheduled_at", "source_published_at",
                "first_received_at", "parsed_at", "available_at", "is_backfill", "parser_version", "valid", "fields",
                "missing", "errors", "raw_ref", "latency")
        row = dict(ev, event_id=eid, revision=rev)
        for k in ("categories", "fields", "missing", "errors", "latency"):
            if not isinstance(row.get(k), (str, type(None))):
                row[k] = json.dumps(row[k], ensure_ascii=False)
        self.db.execute(f"INSERT INTO events({','.join(cols)}) VALUES({','.join('?' * len(cols))})", [row.get(c) for c in cols])
        return eid, rev, "revision" if r else "new"

    def _new_event_id(self, ev):
        """新事件的稳定身份：来源 + 来源事件标识（不是内容哈希 —— 不同报告期公布值完全相同时内容哈希会一样）。
        已有事件沿用原来的 event_id（旧版本按内容哈希生成的也照旧），修订都挂在原身份下。"""
        eid = ev.get("event_id") or f"{ev['source']}:{hashlib.sha256(str(ev['source_event_id']).encode()).hexdigest()[:12]}"
        base, n = eid, 1
        while True:                                   # 万一和别的来源事件（含旧版本按内容生成的身份）重名：加序号
            r = self.db.execute("SELECT source, source_event_id FROM events WHERE event_id=? LIMIT 1", (eid,)).fetchone()
            if not r or (r["source"], r["source_event_id"]) == (ev["source"], ev["source_event_id"]):
                return eid
            n += 1
            eid = f"{base}~{n}"

    def _ev(self, r):
        d = dict(r)
        for k in ("categories", "fields", "missing", "errors", "latency"):
            try:
                d[k] = json.loads(d[k]) if d.get(k) else None
            except ValueError:
                pass
        return d

    def events(self, limit=100, kind=None, first=False):
        """每个事件一条：默认最新修订；first=True 取第一版（延迟统计用：后来的修订是复查时间，不是收到时间）"""
        q = f"SELECT e.* FROM events e JOIN (SELECT event_id, {'MIN' if first else 'MAX'}(revision) r FROM events GROUP BY event_id) m " \
            "ON e.event_id=m.event_id AND e.revision=m.r"
        args = []
        if kind:
            q += " WHERE e.kind=?"
            args.append(kind)
        q += " ORDER BY COALESCE(e.source_published_at, e.first_received_at) DESC LIMIT ?"
        return [self._ev(r) for r in self.db.execute(q, args + [limit])]

    def seen(self, source, source_event_id, feed):
        r = self.db.execute("SELECT content_hash FROM feed_seen WHERE source=? AND source_event_id=? AND feed=?",
                            (source, source_event_id, feed)).fetchone()
        return r["content_hash"] if r else None

    def mark_seen(self, source, source_event_id, feed, content_hash):
        """只记下某个 feed 当前的内容（不产生修订）：旧版本采集的记录换用新的内容哈希时做一次基线。"""
        with self.tx() as db:
            db.execute("INSERT OR REPLACE INTO feed_seen VALUES(?,?,?,?,?)",
                       (source, source_event_id, feed, content_hash, now_ms()))

    # ---------------- 新闻正文（官方链接页）
    def body_todo(self, now, limit=6, max_tries=3, exclude_hosts=(), scan=None):
        """还没抓到正文的新闻（每个修订单独一份：同一条新闻回到以前的内容也重新抓，不借用旧正文）。
        最新的优先，失败按退避重试，最多 max_tries 次。exclude_hosts：正在退避的域名，直接在查询里排除，
        不占本轮名额（一个域名限流不会挡住其他机构的正文）。scan：多取几条给调用方按域名轮流挑。"""
        skip = "".join(" AND e.canonical_url NOT LIKE ?" for _ in exclude_hosts)
        rows = self.db.execute(
            "SELECT e.source, e.source_event_id, e.revision, e.content_hash, e.canonical_url, e.fields FROM events e "
            "JOIN (SELECT source, source_event_id, MAX(revision) r FROM events WHERE kind='news' GROUP BY source, source_event_id) m "
            "ON e.source=m.source AND e.source_event_id=m.source_event_id AND e.revision=m.r "
            "LEFT JOIN bodies b ON b.source=e.source AND b.source_event_id=e.source_event_id AND b.revision=e.revision "
            "WHERE e.kind='news' AND COALESCE(e.canonical_url,'')<>'' AND (b.status IS NULL OR (b.status='failed' "
            "AND b.tries<? AND COALESCE(b.next_try,0)<=?))" + skip +
            " ORDER BY COALESCE(e.source_published_at, e.first_received_at) DESC LIMIT ?",
            [max_tries, now] + [f"https://{h}/%" for h in exclude_hosts] + [scan or limit]).fetchall()
        return [dict(r) for r in rows]

    def save_body(self, source, sid, revision, content_hash, url, status, raw_ref=None, chars=None, extracted=None,
                  error=None, next_try=None):
        cur = self.db.execute("SELECT tries FROM bodies WHERE source=? AND source_event_id=? AND revision=?",
                              (source, sid, revision)).fetchone()
        with self.tx() as db:
            db.execute("INSERT OR REPLACE INTO bodies VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                       (source, sid, revision, content_hash, url, status, raw_ref, chars, 1 if extracted else 0,
                        (cur["tries"] if cur else 0) + 1, next_try, error, now_ms()))

    def body(self, source, sid, content_hash=None, revision=None):
        """某个修订对应的正文。只给内容哈希时：取带这个哈希的最新修订的正文（不会把旧修订的正文当成新修订的）。"""
        if revision is None:
            r = self.db.execute("SELECT MAX(revision) r FROM events WHERE source=? AND source_event_id=?"
                                + (" AND content_hash=?" if content_hash is not None else ""),
                                (source, sid) + ((content_hash,) if content_hash is not None else ())).fetchone()
            revision = r["r"] if r else None
            if revision is None:
                return None
        r = self.db.execute("SELECT * FROM bodies WHERE source=? AND source_event_id=? AND revision=?",
                            (source, sid, revision)).fetchone()
        return dict(r) if r else None

    def latest_event(self, source, source_event_id):
        r = self.db.execute("SELECT * FROM events WHERE source=? AND source_event_id=? ORDER BY revision DESC LIMIT 1",
                            (source, source_event_id)).fetchone()
        return self._ev(r) if r else None

    def event_revisions(self, event_id):
        return [self._ev(r) for r in self.db.execute("SELECT * FROM events WHERE event_id=? ORDER BY revision", (event_id,))]

    def results(self):
        """每个日历事件最新的解析结果（valid / missing / 可用时间）。"""
        out, first, first_valid = {}, {}, {}
        for r in self.db.execute("SELECT * FROM events WHERE kind='release' ORDER BY first_received_at"):
            d = self._ev(r)
            cid = d["cal_id"]
            if d.get("first_received_at") is not None:
                first[cid] = min(first.get(cid, d["first_received_at"]), d["first_received_at"])
            if d["valid"] and d.get("available_at") is not None:
                first_valid[cid] = min(first_valid.get(cid, d["available_at"]), d["available_at"])
            prev = out.get(cid)
            if prev and prev["valid"] and not d["valid"]:
                continue                                  # 已经取得有效结果后，后来的坏数据不覆盖
            out[cid] = {"valid": bool(d["valid"]), "missing": d["missing"] or [], "errors": d["errors"] or [],
                        "available_at": d["available_at"], "event_id": d["event_id"], "revision": d["revision"],
                        "fields": d["fields"] or {}}
        for cid, o in out.items():
            # 第一次收到原文的时间（所有修订里最早的；每个修订自己的 first_received_at 是那次复查的时间）、
            # 第一次得到有效结果的时间（解析规则后来才认可的，会晚于收到时间）
            o["first_received_at"], o["first_valid_at"] = first.get(cid), first_valid.get(cid)
        return out

    def results_history(self):
        """定时发布结果的全部修订（按本地可用时间），回放按「当时已经拿到的结果」判断。"""
        out = []
        for r in self.db.execute("SELECT * FROM events WHERE kind='release' ORDER BY available_at, revision"):
            d = self._ev(r)
            out.append({"cal_id": d["cal_id"], "available_at": d["available_at"], "valid": bool(d["valid"]),
                        "missing": d["missing"] or [], "revision": d["revision"]})
        return out

    def backup(self, dst):
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        b = sqlite3.connect(dst)
        with b:
            self.db.backup(b)
        b.close()
        return dst
