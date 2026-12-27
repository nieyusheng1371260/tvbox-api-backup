#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TVBox 聚合源自动更新（增强容错版 v3）
每小时 GitHub Actions 自动执行，产出 4 个文件：
  1. tvbox.json       → 简洁版（采集站，真实播放测速排序，前 10）
  2. tvbox_full.json  → 全量版（多源合并站点，带 spider）
  3. tvbox_multi.json → 多仓版（独立仓库列表）
  4. sources.txt      → 可用源清单

双通道源采集（两路完全平等）：
  通道 A 第三方列表页  https://tvbox.clbug.com/user.php
  通道 B 自有仓库      https://raw.githubusercontent.com/nieyusheng1371260/tvbox-config/main/upstreams.txt
  两路合并成同一个源池：按 URL 去重、统一探测延迟、统一参与采集站播放测速；
  排序一律按「播放速度 + 延迟」决定，快而稳的排在最前面，不因来自哪一路而有先后差别。
  仅当全部源都探测失败时才启用兜底，避免出现「源列表: 0」。

上游改版自愈（本版重点）：
  - 列表页：多路径候选 + <tr> 行块解析（防 name/url 错位）+ 多套选择器回退 + 全页链接兜底；
  - 源 JSON：字段别名（spider/jar/ext、sites/lives/parses 变体）+ 脏数据多候选截取解析；
  - 采集接口：ac 多候选、ID / 播放地址字段多别名、列表结构递归定位、多种播放链接形态提取；
  - 列表页噪声过滤：剔除导航/静态/自指链接，只留像配置的地址，避免改版后抓到无关行；
  - 兼容协议相对播放地址（//host/x.m3u8）与清单内 URI="*.m3u8" 形态；
  - 第三方主路径直连为空时，若有 CF 代理则自动改走代理重试；
  - 收尾打印「体检报告」，逐环节列出命中数与测速未通过原因，便于一眼判断是否上游改版。
  任一环节命中为 0 时打印 [告警] 指明疑似改版位置，并自动降级到下一套方案，绝不中断整个流程。

环境变量（默认 0 = 不启用，默认行为与原版一致）：
  CF_PROXY             Cloudflare Worker 代理地址（直连失败时的兜底通道）
  TVBOX_MAX_SOURCES    探测排序后只保留最快的 N 个源做后续处理（两路平等，默认 0 = 全部）
  TVBOX_MAX_COLLECT    只对前 N 个采集站做真实播放测速（防超时）
  TVBOX_SELF_SOURCES   覆盖自有源，格式「名称=URL」，多个用英文逗号分隔
  TVBOX_LIST_URL       覆盖第三方列表页地址
"""
import json, sys, re, subprocess, os, time
import urllib.parse
from urllib.parse import urljoin, urlparse

WORK_DIR = os.path.dirname(os.path.abspath(__file__))
CF_PROXY = os.environ.get("CF_PROXY", "").strip()

# ════════════════════════════════════════════════════════════════
#  ADAPT：上游改版时主要改这一段（正则 / 候选值 / 字段别名）
# ════════════════════════════════════════════════════════════════
# ── 源配置 ──
# 自有仓库只是源池中的一路，与第三方列表页完全平等：同样去重、同样测延迟、同样测速排序。
SELF_SOURCES = [
    ("nys自建", "https://raw.githubusercontent.com/nieyusheng1371260/tvbox-config/main/upstreams.txt"),
]
_env_self = os.environ.get("TVBOX_SELF_SOURCES", "").strip()
if _env_self:
    _parsed = [tuple(p.split("=", 1)) for p in _env_self.split(",") if "=" in p]
    if _parsed:
        SELF_SOURCES = [(n.strip(), u.strip()) for n, u in _parsed]

THIRD_LIST_URL = os.environ.get("TVBOX_LIST_URL", "").strip() or "https://tvbox.clbug.com/user.php"


def _same_host_candidates(base):
    """主路径抓空时依次尝试的同域候选路径（对方改路径后不至于直接归零）"""
    p = urlparse(base)
    out = [base]
    for path in ("/index.php", "/list.php", "/api/list", "/index.html", "/"):
        u = f"{p.scheme}://{p.netloc}{path}"
        if u not in out:
            out.append(u)
    return out


THIRD_LIST_CANDIDATES = _same_host_candidates(THIRD_LIST_URL)
THIRD_MIN_EXPECT = 5          # 第三方列表页有效条数低于此值 → 判定疑似改版并告警

# 列表页：源名称选择器（按顺序尝试，命中即用）
NAME_PATTERNS = [
    r'<td[^>]*class="[^"]*\btd-name\b[^"]*"[^>]*>\s*([^<]+?)\s*</td>',
    r'<td[^>]*class="[^"]*\bname\b[^"]*"[^>]*>\s*([^<]+?)\s*</td>',
    r'data-name="([^"]+)"',
    r'<td[^>]*>\s*<a[^>]*>([^<]+)</a>\s*</td>',
    r'<td[^>]*class="[^"]*(?:name|title)[^"]*"[^>]*>\s*([^<]+?)\s*</td>',
    r'<th[^>]*class="[^"]*\btd-name\b[^"]*"[^>]*>\s*([^<]+?)\s*</th>',
]
# 列表页：源地址选择器（按顺序尝试）
URL_PATTERNS = [
    r'data-url="([^"]+)"',
    r"data-url='([^']+)'",
    r'data-href="([^"]+)"',
    r'data-src="([^"]+)"',
    r'<tr[^>]*\bdata-(?:url|href|src|link)="([^"]+)"',
    r'data-[\w-]+="(https?://[^"]+)"',
    r'<a[^>]+href="([^"]+)"',
    r'href="(https?://[^"]+?)"',
]
# 列表页：行内 URL 文本兜底
ROW_URL_FALLBACK = r'<span[^>]*class="[^"]*url-text[^"]*"[^>]*>\s*(https?://[^<]+?)\s*</span>'
# 全页链接兜底时排除的静态资源/CDN 特征
LINK_BLACKLIST = (".css", ".js?", ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico",
                  ".woff", ".ttf", "googleapis", "gstatic", "jquery", "bootstrap", "cdn.jsdelivr")
# 列表页噪声链接：导航/功能页/静态目录（改版后常混进无关行，需先剔除再挑出像配置的地址）
NAV_BLOCKLIST = ("javascript:", "mailto:", "tel:", "/login", "/logout", "/register", "/signup",
                 "/help", "/about", "/contact", "/faq", "/privacy", "/terms", "/rss",
                 "/css/", "/js/", "/img/", "/images/", "/static/", "/assets/", "/favicon",
                 "/user.php", "/index.php#")
# 全页链接兜底时优先保留的配置特征
LINK_WHITELIST = (".json", ".txt", ".php", ".js", "/tvbox", "/config", "/vod", "/api", "raw", "github", "gitee", "gitlab")

# 源 JSON：顶层字段别名
SITES_KEYS = ("sites", "sites2", "site", "sitess")
LIVES_KEYS = ("lives", "live", "lives2")
PARSES_KEYS = ("parses", "parse", "parses2")
SPIDER_KEYS = ("spider", "jar", "ext")
# 站点条目的字段别名
SITE_KEY_KEYS = ("key", "id", "sid")
SITE_NAME_KEYS = ("name", "title")
SITE_API_KEYS = ("api", "url")
SITE_TYPE_KEYS = ("type", "types")
# 直播 / 解析的 URL 字段别名
LIVE_URL_KEYS = ("url", "api", "u")
PARSE_URL_KEYS = ("url", "api", "ext")

# 采集接口
LIST_ACS = ("ac=list", "ac=videolist", "ac=list&pg=1")   # 列表接口参数候选（部分站必须带分页）
DETAIL_PARAMS = ("ac=detail&ids={vid}", "ac=detail&id={vid}", "ac=videolist&ids={vid}")
JSON_LIST_KEYS = ("list", "data", "result", "items", "videos", "rows", "records")
ID_KEYS = ("vod_id", "id", "vodId", "vid", "ids", "vodids")
PLAY_KEYS = ("vod_play_url", "play_url", "vod_play_urls", "vod_url",
             "url", "vod_playfrom", "vod_play_from", "vod_play", "playurl")
# 播放地址形态：m3u8 / mp4 / flv / mkv / ts，允许带 query
PLAY_URL_RE = re.compile(r'(?:https?:)?//[^\s"\'<>#$\|]+?\.(?:m3u8|mp4|flv|mkv|ts)(?:\?[^\s"\'<>#]*)?', re.I)

# 置顶采集站（人工干预排序）。默认留空 = 完全按测速速度排序，快而稳的排最前。
# 如需人工置顶某站，把它的域名关键词按顺序写进列表即可，例如 ["suoniapi.com", "360zy.com"]。
PINNED_APIS = []
SIMPLE_LIMIT = 10             # 简洁版保留的采集站数量
FALLBACK_MIN = 5              # 全部源探测失败时兜底强制纳入的源数（避免「源列表: 0」）
# ════════════════════════════════════════════════════════════════

MAX_SOURCES = int(os.environ.get("TVBOX_MAX_SOURCES", "0") or "0")
MAX_COLLECT = int(os.environ.get("TVBOX_MAX_COLLECT", "0") or "0")


# ── 基础工具 ──
def curl(url, timeout=10, via_proxy=False):
    actual_url = f"{CF_PROXY}?u={urllib.parse.quote(url, safe='')}" if (via_proxy and CF_PROXY) else url
    try:
        r = subprocess.run(["curl", "-s", "-L", "--compressed", "--connect-timeout", str(timeout),
                            "--max-time", str(timeout * 2), "-A", "Mozilla/5.0", actual_url],
                           capture_output=True, timeout=timeout * 2 + 5)
        return r.stdout.decode("utf-8", errors="replace")
    except Exception:
        return ""


def probe(url, timeout=10, via_proxy=False):
    """只探测可用性，返回 (延迟ms, http状态码)；不可用返回 (99999, '000')"""
    actual_url = f"{CF_PROXY}?u={urllib.parse.quote(url, safe='')}" if (via_proxy and CF_PROXY) else url
    try:
        t0 = time.time()
        r = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                            "--connect-timeout", "5", "--max-time", "10",
                            "-L", "-A", "Mozilla/5.0", actual_url],
                           capture_output=True, timeout=15)
        code = r.stdout.decode().strip()
        if code.startswith(("2", "3")):
            return int((time.time() - t0) * 1000), code
        return 99999, code or "000"
    except Exception:
        return 99999, "000"


def _json_candidates(s):
    """依次产出 JSON 解析候选串，逐个尝试直到成功（容忍脏数据/注释/尾逗号）"""
    yield s
    yield re.sub(r',(\s*[}\]])', r'\1', s)                   # 尾随逗号
    for a, b in (('{', '}'), ('[', ']')):
        i, j = s.find(a), s.rfind(b)
        if 0 <= i < j:
            t = s[i:j + 1]
            yield t
            yield re.sub(r',(\s*[}\]])', r'\1', t)
    no_block = re.sub(r'/\*[\s\S]*?\*/', '', s)              # 去块注释
    yield no_block
    yield re.sub(r'(^|[^:"\'])//[^\n"\']*', r'\1', no_block)  # 去行注释（不误伤 http://）


def parse_json(raw):
    if not raw:
        return None
    s = raw.lstrip('\ufeff').strip()
    if not s:
        return None
    for cand in _json_candidates(s):
        try:
            return json.loads(cand, strict=False)
        except Exception:
            continue
    # 最后兜底：从各个 { / [ 起点用 raw_decode，能救回「多对象拼接/后缀脏数据」的场景
    dec = json.JSONDecoder(strict=False)
    tried = 0
    for i, ch in enumerate(s):
        if ch in "{[":
            try:
                obj, _ = dec.raw_decode(s[i:])
                return obj
            except Exception:
                tried += 1
                if tried >= 20:
                    break
    return None


def _dedup(seq):
    seen, out = set(), []
    for x in seq:
        if x and x not in seen:
            seen.add(x)
            out.append(x)
    return out


def pick_key(d, keys, default=""):
    """按候选键名依次取值，取到第一个非空值"""
    if not isinstance(d, dict):
        return default
    for k in keys:
        v = d.get(k)
        if v not in (None, "", [], {}):
            return v
    return default


def to_int(v, default=-1):
    try:
        return int(str(v).strip())
    except Exception:
        return default


def resolve_spider(spider, source_url):
    if not spider:
        return ""
    if spider.startswith("http"):
        return spider
    if spider.startswith("./"):
        p = urlparse(source_url)
        return f"{p.scheme}://{p.netloc}{spider[1:]}"
    return spider


def resolve_url(base, path):
    if path.startswith("http"):
        return path
    if path.startswith("/"):
        p = urlparse(base)
        return f"{p.scheme}://{p.netloc}{path}"
    return urljoin(base, path)


def build_url(base, params):
    return base.rstrip("/") + ("&" if "?" in base else "?") + params


def _is_plausible_source_url(u):
    """判断 URL 是否像一份配置源：剔除非 http(s)、导航/功能页、静态资源"""
    if not u:
        return False
    lu = u.strip().lower()
    if not lu.startswith(("http://", "https://")):
        return False
    if any(b in lu for b in NAV_BLOCKLIST):
        return False
    if any(b in lu for b in LINK_BLACKLIST):
        return False
    return True


def _clean_sources(pairs, page_url=""):
    """清洗源对：去空白、还原 &amp;、剔空与 # 占位、按 URL 去重、过滤噪声与自指；返回 (列表, 剔除数)"""
    out, seen, dropped = [], set(), 0
    for name, url in pairs:
        name = (name or "").strip()
        url = (url or "").strip().replace("&amp;", "&")
        if not url or url.startswith("#") or url in seen:
            dropped += 1
            continue
        if page_url and url.rstrip("/") == page_url.rstrip("/"):
            dropped += 1
            continue
        if not _is_plausible_source_url(url):
            dropped += 1
            continue
        seen.add(url)
        out.append((name or url, url))
    return out, dropped


# ── 列表页解析（三套方案，逐级降级）──
def parse_row_sources(html):
    """方案 A：按 <tr> 行块解析，块内各取名称与地址，天然避免 name/url 数量不等导致的错位；
    行内若出现多个候选地址，优先取「像配置源」的那个，其次取首个命中。"""
    out = []
    for row in re.findall(r'<tr\b[\s\S]*?</tr>', html, re.I):
        cands = []
        for pat in URL_PATTERNS:
            cands.extend(re.findall(pat, row, re.I))
        cands.extend(re.findall(ROW_URL_FALLBACK, row, re.I))
        cands = [c.strip().replace("&amp;", "&") for c in cands if c.strip()]
        pick = ""
        for c in cands:
            if _is_plausible_source_url(c):
                pick = c
                break
        if not pick and cands:
            pick = cands[0]
        if not pick:
            continue
        name = ""
        for pat in NAME_PATTERNS:
            m = re.search(pat, row, re.I)
            if m:
                name = m.group(1)
                break
        out.append((name, pick))
    return out


def parse_flat_sources(html):
    """方案 B：整页正则（按最短长度对齐配对），用于行块结构被改得无法切分时"""
    urls = []
    for pat in URL_PATTERNS:                    # 取第一个有命中的选择器，避免多套正则混入噪声
        found = re.findall(pat, html, re.I)
        if found:
            urls = found
            break
    if not urls:
        urls = re.findall(ROW_URL_FALLBACK, html, re.I)
    names = []
    for pat in NAME_PATTERNS:
        found = re.findall(pat, html, re.I)
        if found:
            names = found
            break
    n = min(len(names), len(urls))
    return list(zip(names[:n], urls[:n])) if (names and urls) else [(u, u) for u in urls]


def parse_link_sources(html):
    """方案 C：全页链接兜底，只保留像配置的链接"""
    out = []
    for u in re.findall(r'https?://[^\s"\'<>]+', html):
        lu = u.lower()
        if any(b in lu for b in LINK_BLACKLIST):
            continue
        if any(w in lu for w in LINK_WHITELIST):
            out.append((u, u))
    return out


def fetch_source_list():
    """返回 (pairs, diag)：按候选路径逐个尝试，A→B→C 逐级降级；
    直连为空且配了 CF 代理时，自动改走代理重试。"""
    diag = []
    for url in THIRD_LIST_CANDIDATES:
        html = curl(url, 20)
        if not html and CF_PROXY:
            html = curl(url, 20, via_proxy=True)
            if html:
                print(f"  [提示] 直连为空，已改走代理抓取 {url}")
        if not html:
            diag.append(f"{url} 请求为空")
            continue
        rows, drop = _clean_sources(parse_row_sources(html), page_url=url)
        if rows:
            if url != THIRD_LIST_URL:
                print(f"  [提示] 第三方主路径无结果，已改用候选路径 {url}")
            if drop:
                print(f"  [提示] 已剔除 {drop} 条空值/占位/重复/噪声源")
            return rows, diag
        flat, drop = _clean_sources(parse_flat_sources(html), page_url=url)
        if flat:
            print(f"  [提示] 行块解析为空，已降级为整页正则（{url}）")
            return flat, diag
        links, drop = _clean_sources(parse_link_sources(html), page_url=url)
        if links:
            print(f"  [提示] 选择器全部失效，已降级为全页链接兜底（{url}）")
            return links, diag
        diag.append(f"{url} 三套解析均为 0 条")
    return [], diag


# ── 源 JSON 字段读取（顶层优先，其次 data/result/config 嵌套一层）──
def _deep_pick(data, keys, default=None):
    if not isinstance(data, dict):
        return default
    v = pick_key(data, keys, None)
    if v not in (None, "", [], {}):
        return v
    for w in ("data", "result", "config", "content", "repository"):
        sub = data.get(w)
        if isinstance(sub, dict):
            v = pick_key(sub, keys, None)
            if v not in (None, "", [], {}):
                return v
    return default


def get_sites(data):
    v = _deep_pick(data, SITES_KEYS, [])
    return v if isinstance(v, list) else []


def get_lives(data):
    v = _deep_pick(data, LIVES_KEYS, [])
    return v if isinstance(v, list) else []


def get_parses(data):
    v = _deep_pick(data, PARSES_KEYS, [])
    return v if isinstance(v, list) else []


def get_spider(data):
    return _deep_pick(data, SPIDER_KEYS, "")


# ── 播放地址提取与采集接口访问 ──
def _norm_play(u):
    """协议相对地址（//host/x.m3u8）补全为 https"""
    u = (u or "").strip()
    return "https:" + u if u.startswith("//") else u


def extract_play_urls(text):
    """从详情文本中提取播放地址：先按扩展名匹配（兼容协议相对 //），失败再按 $ / # 分隔符兜底"""
    if not isinstance(text, str) or not text:
        return []
    out = [_norm_play(u) for u in PLAY_URL_RE.findall(text)]
    if not out:
        for chunk in re.split(r'[#$]', text):
            out.extend(re.findall(r'https?://[^\s"\'<>]+', chunk))
    return _dedup(out)


def extract_m3u8(text):
    """兼容旧调用：仅取 m3u8"""
    return _dedup(re.findall(r'(https?://[^\s"\'<>#\$]+?\.m3u8)', text or ""))


def looks_like_html(s):
    """判断是否为网页（CDN 防护页/首页），用于避免把 HTML 当成接口数据继续解析"""
    if not s:
        return False
    head = s.lstrip()[:300].lower()
    if head.startswith("<?xml"):
        return False
    return head.startswith("<!doctype") or head.startswith("<html") or "<html" in head


def get_segments(media, media_url):
    """解析媒体清单分片：EXTINF 下一行；兼容绝对/相对地址"""
    urls = []
    lines = (media or "").strip().split("\n")
    for i, line in enumerate(lines):
        if line.strip().startswith("#EXTINF") and i + 1 < len(lines):
            nxt = lines[i + 1].strip()
            if nxt and not nxt.startswith("#"):
                urls.append(resolve_url(media_url, nxt))
        elif line.strip().startswith("#EXT-X-STREAM-INF") and i + 1 < len(lines):
            nxt = lines[i + 1].strip()
            if nxt and not nxt.startswith("#"):
                urls.append(resolve_url(media_url, nxt))
    return _dedup(urls)


def api_base(api):
    """去掉 ac= 及其后参数，得到接口根地址（去尾斜杠便于拼接）"""
    b = re.sub(r'[?&]ac=(?:list|videolist|detail).*$', '', api.rstrip("/"))
    return b.rstrip("?&").rstrip("/")


def fetch_list_body(base, use_proxy):
    """列表接口：ac 多候选，过滤防护页，返回 (body, 命中的ac)"""
    for ac in LIST_ACS:
        body = curl(build_url(base, ac), 15, via_proxy=use_proxy)
        if body and len(body) >= 50 and not looks_like_html(body):
            return body, ac
    return "", ""


def iter_lists(obj, depth=0):
    if depth > 6:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, list):
                yield k, v
            else:
                yield from iter_lists(v, depth + 1)
    elif isinstance(obj, list):
        for it in obj:
            yield from iter_lists(it, depth + 1)


def find_item_list(j):
    """在任意层级定位条目列表：优先常见键名，其次第一个元素为 dict/str 的列表"""
    if isinstance(j, dict):
        for k in JSON_LIST_KEYS:
            v = j.get(k)
            if isinstance(v, list) and v:
                return v
    best = None
    for k, v in iter_lists(j):
        if v and isinstance(v[0], (dict, str, int)):
            if str(k).lower() in JSON_LIST_KEYS:
                return v
            if best is None:
                best = v
    return best or []


def vids_from(body, stype):
    """取视频 ID：type 0 走 XML 多标签，其余走 JSON 多字段"""
    if stype == 0:
        for pat in (r'<id>(\d+)</id>', r'<ids>(\d+)</ids>',
                    r'<vod_id>(\d+)</vod_id>', r'"vod_id"\s*:\s*"?(\d+)"?'):
            vids = re.findall(pat, body)
            if vids:
                return vids[:3]
        return []
    j = parse_json(body)
    if j is None:
        # 少数站声称 JSON 实际返回 XML
        return re.findall(r'<id>(\d+)</id>', body)[:3]
    vids = []
    for it in find_item_list(j):
        if isinstance(it, dict):
            v = pick_key(it, ID_KEYS)
            if v not in (None, ""):
                vids.append(str(v))
        elif isinstance(it, (str, int)):
            vids.append(str(it))
    return _dedup(vids)[:3]


def plays_from(detail, stype, use_proxy=False):
    """取播放地址：JSON 走多字段别名，XML/文本走正则提取"""
    if not detail or looks_like_html(detail):
        return []
    if stype == 0 or detail.lstrip()[:1] == "<":
        return extract_play_urls(detail)
    j = parse_json(detail)
    urls = []
    if j is not None:
        for it in find_item_list(j):
            if not isinstance(it, dict):
                continue
            for k in PLAY_KEYS:
                v = it.get(k)
                if isinstance(v, str) and v:
                    urls.extend(extract_play_urls(v))
                elif isinstance(v, list):
                    for x in v:
                        if isinstance(x, str):
                            urls.extend(extract_play_urls(x))
    if not urls:
        urls = extract_play_urls(detail)   # 结构不认识时全文兜底
    return _dedup(urls)


def measure_segments(segs, use_proxy):
    """下载分片测速：至少成功 2 个才算通过，返回 (总耗时, 速度KB/s, 成功数)"""
    tb, tt, ok = 0, 0, 0
    for s in segs[:8]:
        if ok >= 3:
            break
        seg_url = f"{CF_PROXY}?u={urllib.parse.quote(s, safe='')}" if (use_proxy and CF_PROXY) else s
        try:
            r = subprocess.run(["curl", "-s", "-o", "/dev/null",
                                "-w", "%{http_code},%{size_download},%{time_total}",
                                "--connect-timeout", "8", "--max-time", "20", seg_url],
                               capture_output=True, timeout=25)
            parts = r.stdout.decode().strip().split(",")
        except Exception:
            continue
        code = parts[0] if parts else "000"
        sz = int(float(parts[1])) if len(parts) > 1 and parts[1] else 0
        dl = float(parts[2]) if len(parts) > 2 and parts[2] else 99
        if code.startswith("2") and sz > 1000:
            tb += sz
            tt += dl
            ok += 1
    return tt, (int((tb / 1024) / tt) if tt > 0 else 0), ok


def measure_direct(url, use_proxy):
    """非 m3u8 直链：拉取前 50KB 估速，返回 (耗时ms, 速度KB/s) 或 (0, 0)"""
    seg_url = f"{CF_PROXY}?u={urllib.parse.quote(url, safe='')}" if (use_proxy and CF_PROXY) else url
    t0 = time.time()
    try:
        r = subprocess.run(["curl", "-s", "-o", "/dev/null",
                            "-w", "%{http_code},%{size_download},%{time_total}",
                            "-r", "0-50000", "--connect-timeout", "8", "--max-time", "20", seg_url],
                           capture_output=True, timeout=25)
        parts = r.stdout.decode().strip().split(",")
    except Exception:
        return 0, 0
    code = parts[0] if parts else "000"
    sz = int(float(parts[1])) if len(parts) > 1 and parts[1] else 0
    dl = float(parts[2]) if len(parts) > 2 and parts[2] else 0
    if code.startswith("2") and sz > 1000 and dl > 0:
        return int((time.time() - t0) * 1000), int((sz / 1024) / dl)
    return 0, 0


def test_play_speed(api, stype, use_proxy=False):
    """真实播放测速：列表→详情→清单→分片，逐级容错，最多试 3 个视频、每个最多 2 个源"""
    base = api_base(api)
    body, _ac = fetch_list_body(base, use_proxy)
    if not body:
        return 0, 0, "列表失败"
    vids = vids_from(body, stype)
    if not vids:
        return 0, 0, "无ID"

    for vid in vids:
        detail = ""
        for tpl in DETAIL_PARAMS:
            detail = curl(build_url(base, tpl.format(vid=vid)), 15, via_proxy=use_proxy)
            if detail and len(detail) >= 30:
                break
        if not detail:
            continue
        plays = plays_from(detail, stype, use_proxy)
        if not plays:
            continue

        for play in plays[:2]:                       # 每个视频最多试 2 个播放源
            if ".m3u8" not in play.lower():
                ttfb, speed = measure_direct(play, use_proxy)   # 直链兜底
                if speed > 0:
                    return ttfb, speed, "OK"
                continue
            t0 = time.time()
            master = curl(play, 15, via_proxy=use_proxy)
            ttfb = int((time.time() - t0) * 1000)
            if not master:
                continue
            media_url = None
            if "#EXT-X-STREAM-INF" in master:        # 多码率主清单 → 首个子清单
                lines = master.strip().split("\n")
                for i, line in enumerate(lines):
                    if "STREAM-INF" in line and i + 1 < len(lines):
                        sub = lines[i + 1].strip()
                        if sub and not sub.startswith("#"):
                            media_url = resolve_url(play, sub)
                            break
            elif "#EXTINF" in master:                # 已是媒体清单
                media_url = play
            if not media_url:
                # 兜底：清单里的 URI="xxx.m3u8"（EXT-X-MEDIA / EXT-X-I-FRAME 等写法）
                m = re.search(r'URI="([^"]+\.m3u8[^"]*)"', master, re.I)
                if m:
                    media_url = resolve_url(play, m.group(1))
            if not media_url:
                continue
            t1 = time.time()
            media = curl(media_url, 15, via_proxy=use_proxy)
            mms = int((time.time() - t1) * 1000)
            if "#EXTINF" not in media:
                continue
            segs = get_segments(media, media_url)
            if not segs:
                continue
            tt, speed, ok = measure_segments(segs, use_proxy)
            if ok >= 2:
                return ttfb + mms, speed, "OK"
    return 0, 0, "全部失败"


def main():
    ts = time.strftime('%Y-%m-%d %H:%M:%S')
    print(f"[{ts}] 开始更新...")

    # ── 1. 获取源列表（双通道：自有仓库 + 第三方列表页）──
    third_sources, diag = fetch_source_list()
    print(f"  第三方列表页: {len(third_sources)} 条")
    if not third_sources:
        print(f"  [告警] 第三方列表页解析为空（路径/选择器疑似已改版）: {'; '.join(diag) or '无响应'}")
    elif len(third_sources) < THIRD_MIN_EXPECT:
        print(f"  [告警] 第三方列表页有效条数偏少 ({len(third_sources)} < {THIRD_MIN_EXPECT})，疑似改版")

    # 自有源与第三方源合并为同一个源池，按 URL 去重；两路完全平等，不前置、不保留特权
    sources, seen = [], set()
    for n, u in list(SELF_SOURCES) + list(third_sources):
        if u in seen:
            continue
        seen.add(u)
        sources.append((n, u))
    print(f"  源列表: {len(sources)} (自建 {len(SELF_SOURCES)} + 第三方 {len(third_sources)}，按 URL 去重)")

    # ── 2. 统一探测延迟（自有源与第三方源走完全相同的流程）──
    probed = []
    for name, url in sources:
        lat, _code = probe(url)
        if lat >= 99999 and CF_PROXY:            # 直连失败：无论来自哪一路，都统一走代理兜底
            lat2, _code2 = probe(url, via_proxy=True)
            if lat2 < 99999:
                lat = lat2
        probed.append((name, url, lat))
        sys.stdout.write(f"\r  探测: {len(probed)}/{len(sources)}")
        sys.stdout.flush()
    print()
    probed.sort(key=lambda x: x[2])              # 统一按延迟升序，不区分来源
    available = [(n, u, l) for n, u, l in probed if l < 99999]
    if not available and probed:                 # 极端兜底：全部探测失败也不让源列表归零
        available = [(n, u, 99999) for n, u, _ in probed[:min(FALLBACK_MIN, len(probed))]]
        print(f"  [告警] 全部源均探测失败，已启用兜底强制纳入 {len(available)} 个源")
    if MAX_SOURCES > 0:
        available = available[:MAX_SOURCES]      # 保留最快的 N 个（两路平等，快者优先）
    print(f"  可用: {len(available)} / 源池 {len(sources)}（已按延迟升序）")

    # ── 3. 抓取并合并所有源 ──
    all_sites, all_lives, all_parses = [], [], []
    site_keys, live_keys, parse_keys = set(), set(), set()
    spider_jars = {}
    collect_sources = {}   # api -> (source_name, stype)
    parse_warn = []

    for name, url, lat in available:
        sys.stdout.write(f"\r  合并: {name} ({lat}ms)")
        sys.stdout.flush()
        raw = curl(url, 15)
        if not raw and CF_PROXY:                 # 抓取失败时两路统一走代理兜底
            raw = curl(url, 15, via_proxy=True)
        data = parse_json(raw)
        if not data:
            parse_warn.append(f"{name} 无法解析为 JSON")
            continue

        spider = get_spider(data)
        if spider:
            abs_spider = resolve_spider(str(spider), url)
            spider_jars[abs_spider] = spider_jars.get(abs_spider, 0) + 1

        for s in get_sites(data):
            if not isinstance(s, dict):
                continue
            key = pick_key(s, SITE_KEY_KEYS) or pick_key(s, SITE_NAME_KEYS) or pick_key(s, SITE_API_KEYS)
            if not key:
                continue
            key = str(key)
            if key in site_keys:
                continue
            site_keys.add(key)
            sname = str(pick_key(s, SITE_NAME_KEYS) or key)
            s["key"] = key
              # s["name"] = f"[{lat}ms|{name}] {sname}"   # 两路来源名称前缀完全一致
            s["name"] = f"{lat}ms{sname.strip()}"        # 新：只留「延迟ms + 站名」upstreams.txt
            s["_lat"] = lat
            all_sites.append(s)
            stype = to_int(pick_key(s, SITE_TYPE_KEYS, -1))
            api = str(pick_key(s, SITE_API_KEYS, ""))
            if stype in (0, 1) and api.startswith("http") and api not in collect_sources:
                collect_sources[api] = (name, stype)

        for l in get_lives(data):
            if not isinstance(l, dict):
                continue
            u = str(pick_key(l, LIVE_URL_KEYS, ""))
            if u and u not in live_keys:
                live_keys.add(u)
                all_lives.append(l)
        for p in get_parses(data):
            if not isinstance(p, dict):
                continue
            u = str(pick_key(p, PARSE_URL_KEYS, ""))
            if u and u not in parse_keys:
                parse_keys.add(u)
                all_parses.append(p)
    print()
    if parse_warn:
        print(f"  [告警] {len(parse_warn)} 个源未取到配置 JSON（可能是首页等非配置地址，也可能内容已改版）: {', '.join(parse_warn[:5])}")
    if not all_sites:
        print("  [告警] 所有源均未取到任何站点，将产出空配置")

    # ── 4. 采集站播放测速（直连2次 + CF代理1次）──
    collect_items = list(collect_sources.items())
    if MAX_COLLECT > 0:
        collect_items = collect_items[:MAX_COLLECT]
    print(f"  播放测速: 测 {len(collect_items)} 个采集站...")
    collect_results = []
    fail_reason = {}
    for api, (src_name, stype) in collect_items:
        last = ""
        for attempt in range(3):
            use_proxy = bool(attempt == 2 and CF_PROXY)
            ttfb, speed, st = test_play_speed(api, stype, use_proxy=use_proxy)
            last = st
            if st == "OK":
                collect_results.append((ttfb, speed, api, stype))
                break
            if attempt < 2:
                time.sleep(2)
        if last != "OK":
            fail_reason[last] = fail_reason.get(last, 0) + 1
        sys.stdout.write(f"\r  {len(collect_results)} 可用/{len(collect_items)} 测试")
        sys.stdout.flush()
    print()
    if fail_reason:
        print(f"  [提示] 测速未通过原因分布: {fail_reason}（集中为「列表失败/无ID」多因上游改版）")

    collect_results.sort(key=lambda x: (-x[1], x[0]))   # 速度降序，同速按首帧

    # 置顶指定采集站：索尼第一、360第二
    pinned = [[] for _ in PINNED_APIS]
    rest = []
    for item in collect_results:
        placed = False
        for i, kw in enumerate(PINNED_APIS):
            if kw in item[2]:
                pinned[i].append(item)
                placed = True
                break
        if not placed:
            rest.append(item)
    collect_results = [x for group in pinned for x in group] + rest

    # 回填播放速度，供全量版排序
    speed_map = {api: (ttfb, speed) for ttfb, speed, api, _ in collect_results}
    for s in all_sites:
        api = str(s.get("api", ""))
        if api in speed_map:
            s["_speed"] = speed_map[api][1]
            s["_speed_ttfb"] = speed_map[api][0]

    def full_sort_key(s):
        st = to_int(s.get("type", -1))
        if st in (0, 1):
            return (0, -s.get("_speed", 0), s.get("_speed_ttfb", 99999), s.get("_lat", 99999))
        return (1, 0, 0, s.get("_lat", 99999))

    all_sites.sort(key=full_sort_key)

    # 全量版置顶：索尼、360 移到采集站最前面
    pinned_sites = [[] for _ in PINNED_APIS]
    other_collect, other_sites = [], []
    for s in all_sites:
        if to_int(s.get("type", -1)) not in (0, 1):
            other_sites.append(s)
            continue
        placed = False
        for i, kw in enumerate(PINNED_APIS):
            if kw in str(s.get("api", "")):
                pinned_sites[i].append(s)
                placed = True
                break
        if not placed:
            other_collect.append(s)
    all_sites = [x for group in pinned_sites for x in group] + other_collect + other_sites
    for s in all_sites:
        s.pop("_lat", None)
        s.pop("_speed", None)
        s.pop("_speed_ttfb", None)

    # ── 5. 生成 tvbox_full.json（全量版）──
    best_spider = max(spider_jars, key=spider_jars.get) if spider_jars else ""
    full_json = {"spider": best_spider, "sites": all_sites, "lives": all_lives, "parses": all_parses}
    with open(os.path.join(WORK_DIR, "tvbox_full.json"), "w", encoding="utf-8") as f:
        json.dump(full_json, f, ensure_ascii=False, indent=2)
    types = {}
    for s in all_sites:
        t = to_int(s.get("type", -1))
        types[t] = types.get(t, 0) + 1
    print(f"  全量版: {len(all_sites)} 站点 (采集:{types.get(0, 0) + types.get(1, 0)} 爬虫:{types.get(3, 0)})")

    # ── 6. 生成 tvbox_multi.json（多仓版）──
    pinned_repos = set()
    for api_key in collect_sources:
        for kw in PINNED_APIS:
            if kw in api_key:
                pinned_repos.add(collect_sources[api_key][0])
    pinned_avail = [(n, u, l) for n, u, l in available if n in pinned_repos]
    other_avail = [(n, u, l) for n, u, l in available if n not in pinned_repos]
    multi = {"storeHouse": [{"sourceName": f"[{lat}ms] {name}", "sourceUrl": url}
                            for name, url, lat in pinned_avail + other_avail]}
    with open(os.path.join(WORK_DIR, "tvbox_multi.json"), "w", encoding="utf-8") as f:
        json.dump(multi, f, ensure_ascii=False, indent=2)
    print(f"  多仓版: {len(available)} 个仓库")

    # ── 7. 生成 tvbox.json（简洁版，前 10 个最快采集站）──
    collect_sites = []
    for ttfb, speed, api, stype in collect_results[:SIMPLE_LIMIT]:
        clean_name = api.split("/")[2] if api.count("/") >= 2 else api
        for s in all_sites:
            if s.get("api") == api:
                clean_name = re.sub(r'^\[.*?\]\s*', '', str(s.get("name", clean_name)))
                break
        stable = "稳" if speed > 500 else "中" if speed > 100 else "慢"
        collect_sites.append({
            "key": clean_name,
            "name": f"[{speed}KB/s|{ttfb}ms|{stable}] {clean_name}",
            "type": stype, "api": api,
            "searchable": 1, "quickSearch": 1, "filterable": 0
        })

    collect_json = {"spider": "", "sites": collect_sites, "lives": [], "parses": []}
    with open(os.path.join(WORK_DIR, "tvbox.json"), "w", encoding="utf-8") as f:
        json.dump(collect_json, f, ensure_ascii=False, indent=2)

    print(f"  简洁版: {len(collect_sites)}/{SIMPLE_LIMIT} 站（共 {len(collect_results)} 个可用）")
    for i, (ttfb, speed, api, _) in enumerate(collect_results[:SIMPLE_LIMIT], 1):
        stable = "🟢" if speed > 500 else "🟡" if speed > 100 else "🔴"
        host = api.split("/")[2][:25] if api.count("/") >= 2 else api[:25]
        print(f"    #{i} [{speed}KB/s|{ttfb}ms] {stable} {host}")

    # ── 8. 源列表 ──
    with open(os.path.join(WORK_DIR, "sources.txt"), "w", encoding="utf-8") as f:
        f.write(f"# {ts}\n\n")
        for name, url, lat in available:
            f.write(f"[{lat}ms] {name}\n{url}\n\n")

    # ── 9. 体检报告（便于一眼判断上游是否改版）──
    print("  ── 体检报告 ──")
    print(f"    第三方列表页: {len(third_sources)} 条（阈值 {THIRD_MIN_EXPECT}）")
    print(f"    参与处理源:   {len(sources)}（自建 {len(SELF_SOURCES)} + 第三方 {len(third_sources)}，两路平等）")
    print(f"    可用源:       {len(available)}")
    print(f"    站点合计:     {len(all_sites)}（采集 {types.get(0, 0) + types.get(1, 0)} / 爬虫 {types.get(3, 0)}）")
    print(f"    采集测速通过: {len(collect_results)}/{len(collect_items)}")

    print(f"\n[{time.strftime('%Y-%m-%d %H:%M:%S')}] 更新完成!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
