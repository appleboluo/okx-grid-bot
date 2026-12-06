"""
金融事件：纯计算规则（不联网、不写文件），采集进程、交易执行者、回放和测试共用。

· 时间：机器时间一律 UTC 毫秒；美国官方发布时间按 America/New_York（自动处理夏令时），界面显示 Asia/Singapore
· 日历解析：BLS 发布日程页（非农 / CPI，带参考月份）、美联储 FOMC 日历、BEA 发布日程（PCE / GDP）
· 报告解析：确定性规则提取字段并校验口径和范围；参考期不符、字段缺失、数值越界 → 不产生有效数值（不填 0）
· 新闻：RSS 解析（拒绝 DTD / 实体）、按来源和明确词项分类；关键词命中只代表「相关」，不代表利多利空
· 保护：重要定时事件前后窗口 + 恢复条件（窗口结束、本次结果字段齐、控制快照新鲜、日历未过期）
"""
import calendar as _cal
import hashlib
import html
import json
import math
import re
from datetime import date, datetime, timedelta, timezone
from xml.etree import ElementTree as ET

try:
    from zoneinfo import ZoneInfo
except ImportError:                       # pragma: no cover
    ZoneInfo = None

RULE_VERSION = 2                          # 2：缺数据保护不再因历史扫描范围自动解除；按行解析 BEA；PCE / GDP 公布值
PARSER_VERSION = 2
# 「官方不公布」规则的版本：写进结果 fields.not_published_rule，用来区分新旧规则解析出的记录。
# 不升 PARSER_VERSION：升级会触发 BEA 等来源的解析迁移，和这条规则无关
NOT_PUBLISHED_RULE = "bls_no_12m:v1"
POLICY_VERSION = 1
ET_TZ = "America/New_York"
SG_TZ = "Asia/Singapore"
DEFAULT_WINDOW = (-120, 600)              # 候选保护窗口（秒）：公布前 2 分钟至公布后 10 分钟，待回放验证
CALENDAR_MAX_AGE_MS = 24 * 3600_000
CONTROL_MAX_AGE_MS = 30_000
WAIT_GIVEUP_MS = None                     # 必需结果一直缺失：保持「等待数据或核对」，需人工核对（不按计时解除）

EVENT_TYPES = {
    "nfp": {"name": "非农就业报告", "agency": "BLS", "protectable": True,
            "required": ["nonfarm_change", "unemployment_rate"], "optional": ["avg_hourly_earnings_mom", "prior_revisions"]},
    "cpi": {"name": "CPI 消费者物价指数", "agency": "BLS", "protectable": True,
            "required": ["cpi_mom", "cpi_yoy"], "optional": ["core_mom", "core_yoy"]},
    "fomc_decision": {"name": "FOMC 利率决议", "agency": "美联储", "protectable": True,
                      "required": ["decision", "rate_lower", "rate_upper"], "optional": ["vote"]},
    "fomc_presser": {"name": "FOMC 记者会", "agency": "美联储", "protectable": False, "required": [], "optional": []},
    "fomc_minutes": {"name": "FOMC 会议纪要", "agency": "美联储", "protectable": False, "required": [], "optional": []},
    "pce": {"name": "PCE 个人收入与支出（含 PCE 价格指数）", "agency": "BEA", "protectable": False,
            "required": ["pce_mom", "pce_yoy"], "optional": ["core_pce_mom", "core_pce_yoy"]},
    "gdp": {"name": "GDP", "agency": "BEA", "protectable": False, "required": ["gdp_saar"],
            "optional": ["pce_price_q", "core_pce_price_q", "estimate"]},
}
OBSERVE_RELEASES = ("pce", "gdp")         # 本期只采集和展示、不进保护的定时发布（公布值照常采集）

ALLOWED_HOSTS = {"www.bls.gov", "api.bls.gov", "www.bea.gov", "apps.bea.gov", "www.federalreserve.gov",
                 "www.whitehouse.gov", "www.sec.gov"}

MONTHS = {m.lower(): i for i, m in enumerate(_cal.month_name) if m}
MONTHS.update({m.lower(): i for i, m in enumerate(_cal.month_abbr) if m})
MONTHS.update({"sept": 9})


# ====================================================================== 时间
def tz(name):
    return ZoneInfo(name) if ZoneInfo else timezone.utc


def et_to_utc_ms(y, mo, d, hh, mm):
    """美国东部时间（自动夏令时）→ UTC 毫秒。"""
    dt = datetime(y, mo, d, hh, mm, tzinfo=tz(ET_TZ))
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


def fmt_sg(ms):
    if not ms:
        return "—"
    return datetime.fromtimestamp(ms / 1000, tz(SG_TZ)).strftime("%Y-%m-%d %H:%M")


def text_of(h):
    """HTML → 纯文本（只用于解析，展示时另行转义）。"""
    t = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", h or "")
    t = re.sub(r"<[^>]+>", " ", t)
    t = html.unescape(t).replace("\xa0", " ").replace("–", "-").replace("—", "-")
    return re.sub(r"\s+", " ", t)


def _month(s):
    return MONTHS.get(s.strip(".").lower()[:4].strip(".")) or MONTHS.get(s.strip(".").lower()[:3])


def _hm(s):
    m = re.match(r"(\d{1,2}):(\d{2})\s*([AaPp])", s.strip())
    if not m:
        return None
    h, mi = int(m.group(1)) % 12, int(m.group(2))
    return h + (12 if m.group(3).lower() == "p" else 0), mi


def cal_entry(typ, ref, sched_ms, source, status="scheduled", reason=""):
    return {"cal_id": f"{typ}:{ref}", "type": typ, "ref_period": ref, "scheduled_at": sched_ms,
            "status": status, "source": source, "reason": reason}


# ====================================================================== 日历解析
def parse_bls_schedule(h, typ):
    """BLS 发布日程页：Reference Month / Release Date / Release Time 三列。typ = nfp / cpi。"""
    t = text_of(h)
    out = []
    pat = re.compile(r"(January|February|March|April|May|June|July|August|September|October|November|December)"
                     r" (\d{4}) ([A-Z][a-z]{2,4})\.? (\d{1,2}), (\d{4}) (\d{1,2}:\d{2} ?[AP]M)")
    for m in pat.finditer(t):
        ref = f"{m.group(2)}-{MONTHS[m.group(1).lower()]:02d}"
        mo = _month(m.group(3))
        hm = _hm(m.group(6))
        if not mo or not hm:
            continue
        out.append(cal_entry(typ, ref, et_to_utc_ms(int(m.group(5)), mo, int(m.group(4)), *hm), "bls_schedule"))
    return _dedupe(out)


def parse_bls_ics(text):
    """BLS 官方 iCal（含历史）：Employment Situation → nfp，Consumer Price Index → cpi。
    iCal 不写参考月份：按「发布月份的上一个月」推断（标记 ref_inferred），只用于历史回放，不用于实时恢复判断。"""
    t = text.replace("\r\n ", "").replace("\n ", "")
    out = []
    for blk in t.split("BEGIN:VEVENT")[1:]:
        sm = re.search(r"SUMMARY:(.*)", blk)
        dm = re.search(r"DTSTART;TZID=[^:]+:(\d{8})T(\d{2})(\d{2})", blk)
        if not sm or not dm:
            continue
        typ = {"Employment Situation": "nfp", "Consumer Price Index": "cpi"}.get(sm.group(1).strip())
        if not typ:
            continue
        y, mo, d = int(dm.group(1)[:4]), int(dm.group(1)[4:6]), int(dm.group(1)[6:])
        ry, rm = (y, mo - 1) if mo > 1 else (y - 1, 12)
        e = cal_entry(typ, f"{ry}-{rm:02d}", et_to_utc_ms(y, mo, d, int(dm.group(2)), int(dm.group(3))), "bls_ics")
        e["ref_inferred"] = True
        out.append(e)
    return _dedupe(out)


def parse_fomc_calendar(h):
    """美联储 FOMC 日历：每年「YYYY FOMC Meetings」下的会议（如 January 27-28、April 30-May 1、带 * 表示有经济预测）。
    决议声明在会议最后一天 14:00 ET，记者会 14:30 ET；纪要按「(Released Month DD, YYYY)」14:00 ET。"""
    t = text_of(h)
    out = []
    years = [(m.start(), int(m.group(1))) for m in re.finditer(r"(\d{4}) FOMC Meetings", t)]
    for k, (pos, yr) in enumerate(years):
        seg = t[pos:years[k + 1][0] if k + 1 < len(years) else len(t)]
        for m in re.finditer(r"(January|February|March|April|May|June|July|August|September|October|November|December)"
                             r" (\d{1,2})(?:-(?:(January|February|March|April|May|June|July|August|September|October|"
                             r"November|December) )?(\d{1,2}))?(\*?)(?![,\d-])( \(unscheduled\)| \(notation vote\))?", seg):
            if m.group(6):
                continue                                          # 临时 / 书面表决会议：没有固定时间
            mo = MONTHS[(m.group(3) or m.group(1)).lower()]
            d = int(m.group(4) or m.group(2))
            ref = f"{yr}-{mo:02d}-{d:02d}"
            out.append(cal_entry("fomc_decision", ref, et_to_utc_ms(yr, mo, d, 14, 0), "fomc_calendar"))
            out.append(cal_entry("fomc_presser", ref, et_to_utc_ms(yr, mo, d, 14, 30), "fomc_calendar"))
        for m in re.finditer(r"\(Released (January|February|March|April|May|June|July|August|September|October|"
                             r"November|December) (\d{1,2}), (\d{4})\)", seg):
            mo, d, y = MONTHS[m.group(1).lower()], int(m.group(2)), int(m.group(3))
            out.append(cal_entry("fomc_minutes", f"{y}-{mo:02d}-{d:02d}", et_to_utc_ms(y, mo, d, 14, 0), "fomc_calendar"))
    return _dedupe(out)


_MONTH_RE = r"(January|February|March|April|May|June|July|August|September|October|November|December)"
_BEA_PCE = re.compile(r"^Personal Income and Outlays, " + _MONTH_RE + r" (\d{4})$")
_BEA_GDP = re.compile(r"^GDP \((Advance|Second|Third) Estimate\).*?, (\d)(?:st|nd|rd|th) Quarter (\d{4})$")


def bea_title_entry(title):
    """BEA 发布标题 → (类型, 参考期)。日程表、新闻 RSS 共用，认不出返回 None。"""
    title = re.sub(r"\s+", " ", title or "").strip()
    m = _BEA_PCE.match(title)
    if m:
        return "pce", f"{m.group(2)}-{MONTHS[m.group(1).lower()]:02d}"
    m = _BEA_GDP.match(title)
    if m:
        return "gdp", f"{m.group(3)}-Q{m.group(2)}-{m.group(1).lower()}"
    return None


def parse_bea_schedule(h, now_ms):
    """BEA 发布日程表：每行「日期 / 时间 / 类型 / 报告标题」，按表格行解析（不能把整页压平后跨行匹配）。
    页面日期不带年份：取表头「Year YYYY」，行内月份倒退时进入下一年；同时要求发布日期不早于参考期。"""
    out = []
    ym = re.search(r"Year (\d{4})", h or "")
    year = int(ym.group(1)) if ym else datetime.fromtimestamp((now_ms or 0) / 1000, timezone.utc).year
    last_mo = None
    for row in re.findall(r"(?is)<tr[^>]*>(.*?)</tr>", h or ""):
        dm = re.search(r'(?is)class="release-date"[^>]*>\s*' + _MONTH_RE + r"\s+(\d{1,2})\s*<", row)
        tm = re.search(r"(?is)<small[^>]*>\s*(\d{1,2}:\d{2}\s*[AP]M)\s*<", row)
        ttl = re.search(r'(?is)class="release-title[^"]*"[^>]*>(.*?)</td>', row)
        if not dm:
            yh = re.search(r"Year (\d{4})", text_of(row))
            if yh:
                year, last_mo = int(yh.group(1)), None
            continue
        mo, d = MONTHS[dm.group(1).lower()], int(dm.group(2))
        if last_mo and mo < last_mo:
            year += 1
        last_mo = mo
        hit = bea_title_entry(text_of(ttl.group(1)) if ttl else "")
        hm = _hm(tm.group(1)) if tm else None
        if not hit or not hm:
            continue
        typ, ref = hit
        ry = int(ref[:4])
        rm = int(ref[5:7]) if typ == "pce" else int(ref.split("-Q")[1][0]) * 3
        y = max(year, ry if (mo, d) > (rm, 1) else ry + 1)
        out.append(cal_entry(typ, ref, et_to_utc_ms(y, mo, d, *hm), "bea_schedule"))
    return _dedupe(out)


def _parse_bea_schedule_v1(h, now_ms):
    """【只用于升级迁移判断，不用于采集】PARSER_VERSION 1 的旧 BEA 解析（压平整页后跨行匹配，会错配日期）。
    升级时拿它在同一页面上的输出和库里旧版本比对：一致 = 差别来自旧解析错误；不一致 = 按真实改期处理。
    原说明：BEA 发布日程：「Personal Income and Outlays, October 2026 December 2 8:30 AM」「GDP (Second Estimate) ..., 3rd Quarter 2026」。
    页面日期不带年份：取离参考期最近的、不早于参考期的年份。"""
    t = text_of(h)
    out = []
    pat = re.compile(r"(Personal Income and Outlays, (January|February|March|April|May|June|July|August|September|"
                     r"October|November|December) (\d{4})|GDP \((Advance|Second|Third) Estimate\)[^,]*, (\d)(?:st|nd|rd|th) "
                     r"Quarter (\d{4})) (January|February|March|April|May|June|July|August|September|October|November|"
                     r"December) (\d{1,2}) (\d{1,2}:\d{2} [AP]M)")
    for m in pat.finditer(t):
        mo, d, hm = MONTHS[m.group(7).lower()], int(m.group(8)), _hm(m.group(9))
        if m.group(2):
            typ, ry, rm = "pce", int(m.group(3)), MONTHS[m.group(2).lower()]
            ref = f"{ry}-{rm:02d}"
        else:
            typ, ry = "gdp", int(m.group(6))
            rm = int(m.group(5)) * 3
            ref = f"{ry}-Q{m.group(5)}-{m.group(4).lower()}"
        y = ry if (mo, d) >= (rm, 1) else ry + 1
        out.append(cal_entry(typ, ref, et_to_utc_ms(y, mo, d, *hm), "bea_schedule"))
    return _dedupe(out)


def _dedupe(rows):
    seen, out = set(), []
    for r in rows:
        if r["cal_id"] not in seen:
            seen.add(r["cal_id"])
            out.append(r)
    return out


def merge_calendar(old, new, now_ms, verified_source):
    """日历合并：同一 cal_id 时间变了 → rescheduled（记原计划时间和原因）；已在旧日历、来自同一来源、将来的事件
    这次没出现 → canceled（旧任务失效）。返回 (合并后的列表, 变化记录)。"""
    old_map = {e["cal_id"]: e for e in old}
    new_map = {e["cal_id"]: e for e in new}
    out, changes = [], []
    for cid, e in new_map.items():
        o = old_map.get(cid)
        if o and o["scheduled_at"] != e["scheduled_at"]:
            e = dict(e, status="rescheduled", original_at=o.get("original_at") or o["scheduled_at"],
                     reason=f"官方日历时间从 {fmt_sg(o['scheduled_at'])} 改为 {fmt_sg(e['scheduled_at'])}（新加坡时间）")
            changes.append(("rescheduled", cid))
        elif o:
            e = dict(e, status=o.get("status") if o.get("status") == "rescheduled" else e["status"],
                     original_at=o.get("original_at"))
        out.append(e)
    for cid, o in old_map.items():
        if cid in new_map:
            continue
        if o.get("source") == verified_source and o["scheduled_at"] > now_ms and o.get("status") != "canceled":
            out.append(dict(o, status="canceled", reason="官方日历里不再有这次发布（视为取消，旧任务失效）"))
            changes.append(("canceled", cid))
        else:
            out.append(o)
    return sorted(out, key=lambda e: e["scheduled_at"]), changes


# ====================================================================== 报告解析
def _num(s):
    s = s.replace(",", "").replace("−", "-").replace("+", "")
    return float(s)


def _frac(s):
    """「3-3/4」「4」「4-1/2」→ 浮点数。"""
    s = s.strip()
    m = re.match(r"^(\d+)(?:-(\d)/(\d))?$", s)
    if not m:
        return None
    v = float(m.group(1))
    if m.group(2):
        v += int(m.group(2)) / int(m.group(3))
    return v


def _ref_of(t, title):
    m = re.search(title + r" - (January|February|March|April|May|June|July|August|September|October|November|December)"
                  r" (\d{4})", t, re.I)
    return f"{m.group(2)}-{MONTHS[m.group(1).lower()]:02d}" if m else None


def _result(typ, ref, fields, errors, expected_ref=None):
    spec = EVENT_TYPES[typ]
    if expected_ref and ref != expected_ref:
        errors.append(f"参考期不符：报告是 {ref}，日历这一期是 {expected_ref}（可能是上一期旧报告）")
    off = set(fields.get("not_published") or [])        # 官方原文明确说明这一期不公布的字段：不算缺失
    missing = [k for k in spec["required"] if fields.get(k) is None and k not in off]
    warn = [k for k in spec["optional"] if fields.get(k) is None and k not in off]
    ok = not errors and not missing
    return {"type": typ, "ref_period": ref, "fields": fields if ok else {k: v for k, v in fields.items()},
            "valid": ok, "missing": missing, "optional_missing": warn, "errors": errors,
            "parser_version": PARSER_VERSION}


def parse_empsit(h, expected_ref=None):
    t = text_of(h)
    ref = _ref_of(t, "THE EMPLOYMENT SITUATION")
    f, err = {}, []
    if not ref:
        err.append("找不到「THE EMPLOYMENT SITUATION - 月份 年份」标题（页面结构变了或不是就业报告）")
    m = re.search(r"nonfarm payroll employment[^.]{0,80}?\(([+\-−]?[\d,]+)\)", t, re.I) or \
        re.search(r"nonfarm payroll employment (?:rose|increased|declined|decreased|fell|edged up|edged down) by "
                  r"([\d,]+)", t, re.I)
    if m:
        v = _num(m.group(1))
        if re.search(r"payroll employment (declined|decreased|fell|edged down) by", m.group(0), re.I):
            v = -v
        f["nonfarm_change"] = int(v)
    m = re.search(r"unemployment rate[^.]{0,60}?\((\d{1,2}\.\d) percent\)", t, re.I) or \
        re.search(r"unemployment rate[^.]{0,60}? (\d{1,2}\.\d) percent", t, re.I)
    if m:
        f["unemployment_rate"] = float(m.group(1))
    m = re.search(r"average hourly earnings[^.]{0,120}?(rose|increased|declined|decreased|fell|edged up|edged down|"
                  r"were unchanged)[^.]{0,40}?(?:or )?([\d.]+) percent", t, re.I)
    if m:
        v = float(m.group(2))
        f["avg_hourly_earnings_mom"] = -v if m.group(1).lower() in ("declined", "decreased", "fell", "edged down") else v
    revs = []
    for m in re.finditer(r"change (?:in total nonfarm payroll employment )?for " + _MONTH_RE + r"(?: (\d{4}))? was revised "
                         r"(?:up|down) by [\d,]+, from ([+\-−]?[\d,]+) to ([+\-−]?[\d,]+)", t, re.I):
        if not ref:
            break
        mo = MONTHS[m.group(1).lower()]
        y = int(m.group(2)) if m.group(2) else (int(ref[:4]) if mo <= int(ref[5:7]) else int(ref[:4]) - 1)
        revs.append({"ref_period": f"{y}-{mo:02d}", "previous": int(_num(m.group(3))), "revised": int(_num(m.group(4)))})
    if revs:
        f["prior_revisions"] = revs
    if f.get("nonfarm_change") is not None and abs(f["nonfarm_change"]) > 3_000_000:
        err.append(f"非农变化 {f['nonfarm_change']} 超出合理范围（单位可能不对）")
        f["nonfarm_change"] = None
    if f.get("unemployment_rate") is not None and not 1.0 <= f["unemployment_rate"] <= 30.0:
        err.append(f"失业率 {f['unemployment_rate']} 超出合理范围")
        f["unemployment_rate"] = None
    return _result("nfp", ref, f, err, expected_ref)


def parse_cpi(h, expected_ref=None):
    t = text_of(h)
    ref = _ref_of(t, "CONSUMER PRICE INDEX")
    f, err = {}, []
    if not ref:
        err.append("找不到「CONSUMER PRICE INDEX - 月份 年份」标题")
    m = re.search(r"\(CPI-U\) (increased|rose|decreased|declined|fell|was unchanged)(?: ([\d.]+) percent)? on a "
                  r"seasonally adjusted basis", t)
    if m:
        v = 0.0 if m.group(1) == "was unchanged" else float(m.group(2))
        f["cpi_mom"] = -v if m.group(1) in ("decreased", "declined", "fell") else v
    m = re.search(r"Over the last 12 months, the all items index (increased|rose|decreased|declined|fell) ([\d.]+) percent",
                  t)
    if m:
        v = float(m.group(2))
        f["cpi_yoy"] = -v if m.group(1) in ("decreased", "declined", "fell") else v
    m = re.search(r"all items less food and energy (?:index )?(rose|increased|fell|decreased|declined|was unchanged)"
                  r"(?: ([\d.]+) percent)? in", t)
    if m:
        v = 0.0 if m.group(1) == "was unchanged" else float(m.group(2))
        f["core_mom"] = -v if m.group(1) in ("fell", "decreased", "declined") else v
    m = re.search(r"all items less food and energy (?:index )?(rose|increased|fell|decreased|declined) ([\d.]+) percent"
                  r" over the (?:last 12 months|past 12 months|year)", t, re.I)
    if m:
        v = float(m.group(2))
        f["core_yoy"] = -v if m.group(1).lower() in ("fell", "decreased", "declined") else v
    # 官方明确说明这一期不公布 12 个月变化（例：2025 年 10 月政府停摆没有采集，2026-10 的同比无法计算）。
    # 只有原文写的月份正好是这一期才算，并且仍然要求环比等其他必需字段都取得
    # 说法上允许常见变体（cannot / will not / is unable to + publish / calculate / compute / report），
    # 必须写明「12-month … change(s) for <月份> <年份>」；换成别的说法不匹配 → 照旧算缺失（偏安全）
    m = re.search(r"(?:cannot|can ?not|will not|is unable to|are unable to)\s+(?:publish|calculate|compute|report)\s+"
                  r"(?:the\s+)?12-month\s+(?:percent(?:age)?\s+)?changes?\s+for\s+" + _MONTH_RE + r"\s+(\d{4})", t, re.I)
    if m and ref and f"{m.group(2)}-{MONTHS[m.group(1).lower()]:02d}" == ref:
        f["not_published"] = [k for k in ("cpi_yoy", "core_yoy") if f.get(k) is None]
        if f["not_published"]:
            f["not_published_rule"] = NOT_PUBLISHED_RULE    # 标明是哪条规则判定的（PARSER_VERSION 不升，见下）
        else:
            f.pop("not_published")
    for k in ("cpi_mom", "core_mom"):
        if f.get(k) is not None and abs(f[k]) > 5:
            err.append(f"{k} = {f[k]}% 超出合理范围")
            f[k] = None
    if f.get("cpi_yoy") is not None and abs(f["cpi_yoy"]) > 30:
        err.append(f"cpi_yoy = {f['cpi_yoy']}% 超出合理范围")
        f["cpi_yoy"] = None
    return _result("cpi", ref, f, err, expected_ref)


def parse_fomc_statement(h, expected_ref=None):
    """FOMC 声明：会议日期 + 「decided to maintain / raise / lower the target range ... at X to Y percent」。"""
    t = text_of(h)
    f, err = {}, []
    m = re.search(r"(January|February|March|April|May|June|July|August|September|October|November|December) (\d{1,2}), "
                  r"(\d{4}) Federal Reserve issues FOMC statement", t)
    ref = f"{m.group(3)}-{MONTHS[m.group(1).lower()]:02d}-{int(m.group(2)):02d}" if m else None
    if not ref:
        err.append("找不到「日期 Federal Reserve issues FOMC statement」")
    m = re.search(r"decided to (maintain|raise|lower|reduce|increase) the target range for the federal funds rate "
                  r"(?:by [^ ]+ percentage point )?(?:to|at) ([\d\-/]+) to ([\d\-/]+) percent", t)
    if m:
        f["decision"] = {"maintain": "hold", "raise": "hike", "increase": "hike"}.get(m.group(1), "cut")
        f["rate_lower"], f["rate_upper"] = _frac(m.group(2)), _frac(m.group(3))
        if f["rate_lower"] is None or f["rate_upper"] is None or f["rate_lower"] > f["rate_upper"]:
            err.append("利率区间解析失败")
    m = re.search(r"by a (\d+) [-–] (\d+) vote", t)
    if m:
        f["vote"] = f"{m.group(1)}-{m.group(2)}"
    return _result("fomc_decision", ref, f, err, expected_ref)


def _signed(verb, v):
    return -v if verb.lower() in ("decreased", "declined", "fell", "edged down") else v


def parse_pce(h, expected_ref=None):
    """BEA「Personal Income and Outlays」：PCE 价格指数环比 / 同比（含剔除食品和能源）。"""
    t = text_of(h)
    m = re.search(r"Personal Income and Outlays, " + _MONTH_RE + r" (\d{4})", t)
    ref = f"{m.group(2)}-{MONTHS[m.group(1).lower()]:02d}" if m else None
    f, err = {}, []
    if not ref:
        err.append("找不到「Personal Income and Outlays, 月份 年份」标题")
    vb = r"(increased|rose|decreased|declined|fell|was unchanged)(?: ([\d.]+) percent)?"
    m = re.search(r"From the preceding month, the PCE price index(?: for \w+)? " + vb, t)
    if m:
        f["pce_mom"] = 0.0 if m.group(1) == "was unchanged" else _signed(m.group(1), float(m.group(2)))
        n = re.match(r"\s*\.?\s*Excluding food and energy, the PCE price index " + vb, t[m.end():])
        if n:
            f["core_pce_mom"] = 0.0 if n.group(1) == "was unchanged" else _signed(n.group(1), float(n.group(2)))
    m = re.search(r"From the same month one year ago, the PCE price index(?: for \w+)? " + vb, t)
    if m:
        f["pce_yoy"] = 0.0 if m.group(1) == "was unchanged" else _signed(m.group(1), float(m.group(2)))
    m = re.search(r"Excluding food and energy, the PCE price index " + vb + r" from one year ago", t)
    if m:
        f["core_pce_yoy"] = 0.0 if m.group(1) == "was unchanged" else _signed(m.group(1), float(m.group(2)))
    for k in ("pce_mom", "core_pce_mom"):
        if f.get(k) is not None and abs(f[k]) > 5:
            err.append(f"{k} = {f[k]}% 超出合理范围")
            f[k] = None
    for k in ("pce_yoy", "core_pce_yoy"):
        if f.get(k) is not None and abs(f[k]) > 30:
            err.append(f"{k} = {f[k]}% 超出合理范围")
            f[k] = None
    return _result("pce", ref, f, err, expected_ref)


def parse_gdp(h, expected_ref=None):
    """BEA「GDP (Advance / Second / Third Estimate)」：实际 GDP 年化季环比，及同季 PCE 价格指数。"""
    t = text_of(h)
    m = re.search(r"GDP \((Advance|Second|Third) Estimate\)[^,]*?(?:, [^,]*?)*?, (\d)(?:st|nd|rd|th) Quarter (\d{4})", t)
    ref = f"{m.group(3)}-Q{m.group(2)}-{m.group(1).lower()}" if m else None
    f, err = {}, []
    if not ref:
        err.append("找不到「GDP (… Estimate), 第 N 季度 年份」标题")
    else:
        f["estimate"] = m.group(1).lower()
    m = re.search(r"Real gross domestic product \(GDP\) (increased|decreased|declined|fell|rose) at an annual rate of "
                  r"([\d.]+) percent", t)
    if m:
        f["gdp_saar"] = _signed(m.group(1), float(m.group(2)))
    m = re.search(r"\(PCE\) price index (increased|decreased|declined|fell|rose) ([\d.]+) percent", t)
    if m:
        f["pce_price_q"] = _signed(m.group(1), float(m.group(2)))
    m = re.search(r"PCE price index, excluding food and energy,? (increased|decreased|declined|fell|rose) ([\d.]+) percent", t)
    if m:
        f["core_pce_price_q"] = _signed(m.group(1), float(m.group(2)))
    if f.get("gdp_saar") is not None and abs(f["gdp_saar"]) > 40:
        err.append(f"GDP 年化 {f['gdp_saar']}% 超出合理范围")
        f["gdp_saar"] = None
    return _result("gdp", ref, f, err, expected_ref)


PARSERS = {"nfp": parse_empsit, "cpi": parse_cpi, "fomc_decision": parse_fomc_statement, "pce": parse_pce,
           "gdp": parse_gdp}


def release_url(entry):
    """定时报告的官方发布入口（只检查这些固定地址）。"""
    if entry["type"] == "nfp":
        return "https://www.bls.gov/news.release/empsit.nr0.htm"
    if entry["type"] == "cpi":
        return "https://www.bls.gov/news.release/cpi.nr0.htm"
    if entry["type"] == "fomc_decision":
        return "https://www.federalreserve.gov/newsevents/pressreleases/monetary%sa.htm" % entry["ref_period"].replace("-", "")
    if entry["type"] in OBSERVE_RELEASES:
        return BEA_RSS                       # BEA 发布页地址不固定：先读 BEA 官方新闻 RSS，按标题和参考期找到当次发布页
    return None


BEA_RSS = "https://apps.bea.gov/rss/rss.xml"


def bea_release_link(raw_rss, entry):
    """在 BEA 新闻 RSS 里找日历这一期（类型 + 参考期）的发布页地址。找不到返回 None。"""
    for it in parse_rss(raw_rss, "bea_news"):
        if bea_title_entry(it["title"]) == (entry["type"], entry["ref_period"]):
            return it["url"]
    return None


# ====================================================================== 新闻（RSS）
CATEGORIES = [
    ("加密监管", r"\b(crypto|cryptocurrenc|digital asset|bitcoin|stablecoin|blockchain|token)"),
    ("利率", r"\b(interest rate|federal funds|fomc|monetary policy|rate cut|rate hike)"),
    ("通胀", r"\b(inflation|consumer price|cpi\b|pce\b|prices)"),
    ("就业", r"\b(employment|jobs|payroll|labor|unemployment|workforce)"),
    ("关税", r"\b(tariff|duties|trade agreement|import|export control)"),
    ("制裁", r"\b(sanction|ofac|blocking property|designat)"),
]
DOC_TYPES = [("总统令", r"executive order"), ("总统备忘录", r"memorandum"), ("公告", r"proclamation"),
             ("讲话", r"remarks|speech|statement by|testimony"), ("政策声明", r"statement|fact sheet")]
# 官方类别（RSS <category>）优先于标题关键词；机构不同，同一个词含义不同（SEC 的 MOU 不是总统备忘录）
WH_CATEGORY_DOC = [("Executive Orders", "总统令"), ("Presidential Memoranda", "总统备忘录"), ("Proclamations", "总统公告"),
                   ("Nominations", "提名任命"), ("Fact Sheets", "情况说明"), ("Briefings & Statements", "简报与声明"),
                   ("Remarks", "讲话"), ("Releases", "白宫新闻稿")]
SOURCE_DOC = {"sec_press": "SEC 新闻稿", "sec_statements": "SEC 声明 / 讲话", "fed_monetary": "美联储货币政策新闻",
              "fed_speeches": "美联储官员讲话", "bea_news": "BEA 发布"}


def safe_xml(raw):
    """拒绝带 DTD / 实体声明的 XML（防实体膨胀），其余交给标准库解析。"""
    if re.search(rb"<!DOCTYPE|<!ENTITY", raw[:4096] if isinstance(raw, bytes) else raw[:4096].encode()):
        raise ValueError("XML 带 DTD / 实体声明，拒绝解析")
    return ET.fromstring(raw)


def canonical_url(u):
    u = (u or "").strip().split("#")[0]
    u = re.sub(r"\?.*$", "", u)
    u = u.rstrip("/").replace("http://", "https://")
    return re.sub(r"^https://(bea\.gov|bls\.gov|sec\.gov|federalreserve\.gov|whitehouse\.gov)/", r"https://www.\1/", u)


def parse_rss(raw, source):
    root = safe_xml(raw)
    out = []
    for it in root.iter("item"):
        g = lambda tag: (it.findtext(tag) or "").strip()
        link = canonical_url(g("link"))
        pub = g("pubDate")
        pub_ms = None
        if pub:
            try:
                from email.utils import parsedate_to_datetime
                pub_ms = int(parsedate_to_datetime(pub).timestamp() * 1000)
            except Exception:
                pub_ms = None
        title = html.unescape(g("title"))
        desc = g("description")
        body = (it.findtext("{http://purl.org/rss/1.0/modules/content/}encoded") or "").strip()
        cats = [(c.text or "").strip() for c in it.findall("category") if (c.text or "").strip()]
        out.append({"source": source, "guid": g("guid") or link, "url": link, "title": title,
                    "source_published_at": pub_ms, "category_raw": cats[0] if cats else "", "categories_raw": cats,
                    "summary": text_of(desc)[:600],
                    # 判断内容是否变了：用完整描述 + 正文（展示只用前 600 字）
                    "full_hash": content_hash("\x1f".join([title, desc, body, link]))})
    return out


def classify(title, summary="", source="", categories_raw=None):
    """主题按标题 / 摘要词项；文件性质先看发布机构和官方类别，再看标题（白宫来源才可能是总统令 / 总统备忘录）。"""
    s = f"{title} {summary}".lower()
    cats = [c for c, p in CATEGORIES if re.search(p, s)]
    raw = [c.lower() for c in (categories_raw or [])]
    doc = None
    if source.startswith("whitehouse"):
        doc = next((d for k, d in WH_CATEGORY_DOC if k.lower() in raw), None)
        if doc is None:
            doc = next((d for d, p in DOC_TYPES if re.search(p, title.lower())), "白宫新闻稿")
    elif source in SOURCE_DOC:
        doc = SOURCE_DOC[source]
        if source.startswith("sec") and re.search(r"\bstatement\b", title.lower()):
            doc = "SEC 监管声明"
        elif source.startswith("sec") and re.search(r"\bremarks|speech|testimony", title.lower()):
            doc = "SEC 官员讲话"
        elif source == "fed_monetary" and re.search(r"minutes of the federal open market committee", title.lower()):
            doc = "FOMC 会议纪要"
        elif source == "fed_monetary" and re.search(r"issues fomc statement", title.lower()):
            doc = "FOMC 声明"
    else:
        doc = next((d for d, p in DOC_TYPES if re.search(p, s)), "新闻")
    return {"categories": cats or ["其他"], "doc_type": doc,
            "direction": "不确定", "note": "关键词命中只表示相关，不代表利多、利空或已经正式生效"}


def content_hash(b):
    return hashlib.sha256(b if isinstance(b, bytes) else b.encode()).hexdigest()


# 结果里的说明性字段（哪条规则判定的、回到哪一版、来源是否冲突）：不是公布内容，不能让它们产生「新修订」
META_FIELDS = ("not_published_rule", "reverted_to_revision", "conflict")


def release_hash(fields, valid, errors):
    """定时发布结果的内容哈希：只看公布数值、是否有效、错误；排除 META_FIELDS。
    没有说明性字段的结果算出来和旧算法（整个 fields）完全相同，历史记录不会因此被判成新修订。"""
    f = {k: v for k, v in (fields or {}).items() if k not in META_FIELDS}
    return content_hash(json.dumps([f, bool(valid), errors or []], sort_keys=True))


# ====================================================================== 保护状态
def protection(now_ms, cal, results, acks=None, window=DEFAULT_WINDOW, calendar_verified_at=None,
               control_age_ms=None, protect_scope=False, recent_ms=12 * 3600_000, active=()):
    """给定已核验的日历、本次结果、人工核对记录：返回保护原因集合、预计最早恢复时间和未满足的条件。
    结果和 observation / protect 无关（observation 只记录「本来会怎样」）。
    recent_ms 只限制「从没进入过保护的旧事件」的扫描范围；active 里已经生效的 window / await 原因不受它限制
    （窗口内停机很久再启动：窗口已过、结果没取得 → 转为 await），只能按结果通过校验或人工核对解除（不按计时到期）。"""
    acks = acks or {}
    active = set(active or ())
    carried = {r.partition(":")[2] for r in active if r.partition(":")[0] in ("window", "await")}
    reasons, unmet, resume = [], [], None
    seen = set()
    for e in cal:
        spec = EVENT_TYPES.get(e["type"]) or {}
        if not spec.get("protectable") or e.get("status") == "canceled":
            continue
        t = e["scheduled_at"]
        start, end = t + window[0] * 1000, t + window[1] * 1000
        seen.add(e["cal_id"])
        if now_ms < start or (now_ms - end > recent_ms and e["cal_id"] not in carried):
            continue
        cid = e["cal_id"]
        res = results.get(cid) or {}
        if now_ms < end:
            reasons.append(f"window:{cid}")
            resume = max(resume or 0, end)
            if not res.get("valid"):
                unmet.append(f"{spec['name']}（{e['ref_period']}）结果还没取得 / 没通过校验")
        elif not res.get("valid") and cid not in acks:
            reasons.append(f"await:{cid}")
            miss = "、".join(res.get("missing") or []) or "整份报告"
            unmet.append(f"{spec['name']}（{e['ref_period']}）窗口已过但必需结果缺失：{miss}（等待数据或人工核对）")
    for r in sorted(active):
        # 已生效的保护原因，日历里已经找不到这条事件（快照只带最近的日历）：不能因此当作已解除。
        # 没有事件时间可查：按「窗口已过、等待数据或核对」处理（不会因此提前恢复）
        k, _, cid = r.partition(":")
        if k in ("window", "await") and cid not in seen and not (results.get(cid) or {}).get("valid") \
                and cid not in acks and f"await:{cid}" not in reasons:
            reasons.append(f"await:{cid}")
            unmet.append(f"{cid} 保护已生效但日历快照里已没有这条事件、结果也没取得（等待数据或人工核对）")
    if protect_scope:
        if calendar_verified_at is None or now_ms - calendar_verified_at > CALENDAR_MAX_AGE_MS:
            reasons.append("calendar_stale")
            unmet.append("事件日历超过 24 小时没有成功更新")
        if control_age_ms is None or control_age_ms > CONTROL_MAX_AGE_MS:
            reasons.append("control_stale")
            unmet.append("事件采集的控制快照过期或读不到（采集进程可能停了）")
    return {"reasons": sorted(set(reasons)), "resume_at": resume, "unmet": unmet}


def _bad_time(v, optional=False):
    """UTC 毫秒时间是否不合法：必须是有限数字（拒绝 NaN / Infinity / 布尔），且在合理范围内。"""
    if v is None:
        return not optional
    return not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v) or not 0 <= v < 10 ** 14


def snapshot_problem(s):
    """控制快照结构核验：返回问题说明，None = 结构完整。没通过的快照不能替换最近一次有效状态。
    时间字段必须是有限的 UTC 毫秒数：NaN 和任何数比较都是 False，会让「过期」判断失效。"""
    if not isinstance(s, dict):
        return "不是 JSON 对象"
    if _bad_time(s.get("written_at")):
        return "written_at 缺失、不是有限数字或超出范围"
    if not isinstance(s.get("calendar"), list):
        return "calendar 不是列表"
    for e in s["calendar"]:
        if not isinstance(e, dict) or not isinstance(e.get("cal_id"), str) or not isinstance(e.get("type"), str) \
                or _bad_time(e.get("scheduled_at")):
            return f"日历条目结构不对：{str(e)[:80]}"
    for k in ("results", "acks"):
        if not isinstance(s.get(k, {}), dict):
            return f"{k} 不是对象"
    for cid, r in (s.get("results") or {}).items():
        if not isinstance(r, dict):
            return f"结果 {cid} 结构不对"
    if _bad_time(s.get("calendar_verified_at"), optional=True):
        return "calendar_verified_at 不是有限数字或超出范围"
    return None


BODY_MAX_CHARS = 200_000


def article_text(h):
    """官方文章页 → 正文文字（美联储 id="article"、SEC / 白宫 <article> / <main>；去掉导航、页眉页脚、脚本）。
    只做提取，不改写内容；认不出结构时用整页文字（并由调用方标明）。"""
    h = h if isinstance(h, str) else (h or b"").decode("utf-8", "replace")
    seg, found = h, False
    for pat, end in ((r'id="article"', None), (r"<article\b", r"</article>"), (r"<main\b", r"</main>")):
        m = re.search(pat, h, re.I)
        if m:
            st = h.rfind("<", 0, m.start()) if pat.startswith("id=") else m.start()
            seg = h[max(st, 0):]
            if end:
                e = re.search(end, seg, re.I)
                seg = seg[:e.end()] if e else seg
            found = True
            break
    seg = re.sub(r"(?is)<(script|style|nav|header|footer|noscript|svg|form|aside)\b[^>]*>.*?</\1>", " ", seg)
    seg = re.sub(r"(?s)<!--.*?-->", " ", seg)
    return re.sub(r"\s+", " ", text_of(seg)).strip()[:BODY_MAX_CHARS], found


def upcoming(cal, now_ms, horizon_ms=14 * 86400_000):
    return [e for e in cal if now_ms - 3600_000 <= e["scheduled_at"] <= now_ms + horizon_ms]


def first_friday_hint(y, m):
    """只用于测试 / 对照（不用于调度）：某月第一个周五。"""
    d = date(y, m, 1)
    return d + timedelta(days=(4 - d.weekday()) % 7)
