#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════╗
║   NEXON — Technology Intelligence Dashboard  v3.5               ║
║   Elite High-Frequency Aggregation Server                        ║
║                                                                  ║
║   50+ RSS/Atom endpoints across 5 intelligence categories:       ║
║   CORE · AI · SECURITY · MARKET · DEV                           ║
║                                                                  ║
║   Install: pip install feedparser requests                       ║
║   Run:     python nexon_server.py                                ║
║   Dashboard: http://localhost:8080/                              ║
║   API:      http://localhost:8080/api/articles                   ║
║             http://localhost:8080/api/sentiment                  ║
║             http://localhost:8080/api/stats                      ║
║   New:      /api/radar, /api/entities, /api/briefing, /api/analytics
╚══════════════════════════════════════════════════════════════════╝
"""

import json
import time
import re
import hashlib
import threading
import logging
import os
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from collections import defaultdict
import mimetypes

try:
    import feedparser
    import requests
except ImportError:
    print("Missing dependencies. Run: pip install feedparser requests")
    raise

# ─── LOGGING ────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-7s  %(message)s',
    datefmt='%H:%M:%S'
)
log = logging.getLogger('nexon')

# ─── CONFIGURATION ──────────────────────────────────────────────
CONFIG = {
    'host':         '0.0.0.0',
    'port':         int(os.environ.get("PORT", 8080)),
    'per_feed':     12,
    'max_total':    800,
    'cache_file':   'nexon_cache.json',
    'timeout':      14,
    'batch_size':   5,
    'batch_delay':  0.15,
    'static_dir':   '.',
}

# ─── STAGGERED REFRESH INTERVALS (seconds) ──────────────────────
CATEGORY_INTERVALS = {
    'MARKET':   120,
    'SECURITY': 240,
    'AI':       300,
    'DEV':      480,
    'CORE':     600,
}

_cat_last_refresh: dict[str, float] = {cat: 0.0 for cat in CATEGORY_INTERVALS}
_cat_lock = threading.Lock()

# ─── FEED REGISTRY ──────────────────────────────────────────────
FEEDS = [

    # ══════════════════════════════════
    #   I.  CORE — General Tech & Software
    # ══════════════════════════════════
    {'url': 'https://feeds.arstechnica.com/arstechnica/index',
     'source': 'Ars Technica',           'tier': 1, 'cat': 'CORE', 'weight': 1.4},
    {'url': 'https://www.theverge.com/rss/index.xml',
     'source': 'The Verge',              'tier': 1, 'cat': 'CORE', 'weight': 1.3},
    {'url': 'https://techcrunch.com/feed/',
     'source': 'TechCrunch',             'tier': 1, 'cat': 'CORE', 'weight': 1.4},
    {'url': 'https://www.infoworld.com/index.rss',
     'source': 'InfoWorld',              'tier': 2, 'cat': 'CORE', 'weight': 1.1},
    {'url': 'https://www.zdnet.com/news/rss.xml',
     'source': 'ZDNet',                  'tier': 2, 'cat': 'CORE', 'weight': 1.1},
    {'url': 'https://www.wired.com/feed/rss',
     'source': 'Wired',                  'tier': 1, 'cat': 'CORE', 'weight': 1.3},
    {'url': 'https://thenextweb.com/feed/',
     'source': 'The Next Web',           'tier': 2, 'cat': 'CORE', 'weight': 1.1},
    {'url': 'https://www.engadget.com/rss.xml',
     'source': 'Engadget',               'tier': 2, 'cat': 'CORE', 'weight': 1.0},
    {'url': 'https://venturebeat.com/feed/',
     'source': 'VentureBeat',            'tier': 1, 'cat': 'CORE', 'weight': 1.2},
    {'url': 'https://www.technologyreview.com/feed/',
     'source': 'MIT Tech Review',        'tier': 1, 'cat': 'CORE', 'weight': 1.5},

    # ══════════════════════════════════
    #   II.  AI — Artificial Intelligence
    # ══════════════════════════════════
    {'url': 'https://openai.com/blog/rss.xml',
     'source': 'OpenAI Blog',            'tier': 1, 'cat': 'AI', 'weight': 1.6},
    {'url': 'https://research.google/blog/rss/',
     'source': 'Google Research',        'tier': 1, 'cat': 'AI', 'weight': 1.5},
    {'url': 'https://huggingface.co/blog/feed.xml',
     'source': 'Hugging Face',           'tier': 1, 'cat': 'AI', 'weight': 1.4},
    {'url': 'https://syncedreview.com/feed/',
     'source': 'Synced AI',              'tier': 2, 'cat': 'AI', 'weight': 1.1},
    {'url': 'https://www.unite.ai/feed/',
     'source': 'Unite.AI',               'tier': 2, 'cat': 'AI', 'weight': 1.0},
    {'url': 'https://towardsdatascience.com/feed',
     'source': 'Towards Data Science',   'tier': 2, 'cat': 'AI', 'weight': 1.0},
    {'url': 'https://www.kdnuggets.com/feed',
     'source': 'KDnuggets',              'tier': 2, 'cat': 'AI', 'weight': 1.0},
    {'url': 'https://bair.berkeley.edu/blog/feed.xml',
     'source': 'BAIR Blog',              'tier': 2, 'cat': 'AI', 'weight': 1.1},
    {'url': 'https://venturebeat.com/category/ai/feed/',
     'source': 'VentureBeat AI',         'tier': 1, 'cat': 'AI', 'weight': 1.3},
    {'url': 'https://blogs.microsoft.com/ai/feed/',
     'source': 'Microsoft AI Blog',      'tier': 1, 'cat': 'AI', 'weight': 1.3},

    # ══════════════════════════════════
    #   III.  SECURITY — Cybersecurity & InfoSec
    # ══════════════════════════════════
    {'url': 'https://feeds.feedburner.com/TheHackersNews',
     'source': 'The Hacker News',        'tier': 1, 'cat': 'SECURITY', 'weight': 1.5},
    {'url': 'https://krebsonsecurity.com/feed/',
     'source': 'Krebs on Security',      'tier': 1, 'cat': 'SECURITY', 'weight': 1.6},
    {'url': 'https://www.bleepingcomputer.com/feed/',
     'source': 'BleepingComputer',       'tier': 1, 'cat': 'SECURITY', 'weight': 1.4},
    {'url': 'https://www.darkreading.com/rss.xml',
     'source': 'Dark Reading',           'tier': 1, 'cat': 'SECURITY', 'weight': 1.3},
    {'url': 'https://cyberscoop.com/feed/',
     'source': 'CyberScoop',             'tier': 1, 'cat': 'SECURITY', 'weight': 1.2},
    {'url': 'https://www.securityweek.com/feed/',
     'source': 'SecurityWeek',           'tier': 2, 'cat': 'SECURITY', 'weight': 1.1},
    {'url': 'https://threatpost.com/feed/',
     'source': 'Threatpost',             'tier': 2, 'cat': 'SECURITY', 'weight': 1.1},
    {'url': 'https://isc.sans.edu/rssfeed_full.xml',
     'source': 'SANS ISC',               'tier': 2, 'cat': 'SECURITY', 'weight': 1.2},
    {'url': 'https://www.schneier.com/blog/atom.xml',
     'source': 'Schneier on Security',   'tier': 2, 'cat': 'SECURITY', 'weight': 1.3},
    {'url': 'https://www.cisa.gov/uscert/ncas/alerts.xml',
     'source': 'CISA Alerts',            'tier': 1, 'cat': 'SECURITY', 'weight': 1.6},

    # ══════════════════════════════════
    #   IV.  MARKET — Financial Intelligence
    # ══════════════════════════════════
    {'url': 'https://feeds.reuters.com/reuters/technologyNews',
     'source': 'Reuters Technology',     'tier': 1, 'cat': 'MARKET', 'weight': 1.6},
    {'url': 'https://www.cnbc.com/id/19854910/device/rss/rss.html',
     'source': 'CNBC Technology',        'tier': 1, 'cat': 'MARKET', 'weight': 1.5},
    {'url': 'https://feeds.content.dowjones.io/public/rss/mw_topstories',
     'source': 'MarketWatch',            'tier': 1, 'cat': 'MARKET', 'weight': 1.4},
    {'url': 'https://feeds.businessinsider.com/technology/rss',
     'source': 'Business Insider Tech',  'tier': 2, 'cat': 'MARKET', 'weight': 1.1},
    {'url': 'https://www.moneyweb.co.za/feed/',
     'source': 'Moneyweb',               'tier': 2, 'cat': 'MARKET', 'weight': 1.1},
    {'url': 'https://finance.yahoo.com/news/rss/',
     'source': 'Yahoo Finance',          'tier': 2, 'cat': 'MARKET', 'weight': 1.1},
    {'url': 'https://www.forbes.com/technology/feed/',
     'source': 'Forbes Technology',      'tier': 1, 'cat': 'MARKET', 'weight': 1.3},
    {'url': 'https://feeds.ft.com/ft/technology/rss',
     'source': 'Financial Times Tech',   'tier': 1, 'cat': 'MARKET', 'weight': 1.5},
    {'url': 'https://www.investopedia.com/feedbuilder/feed/getfeed?feedName=rss_headline',
     'source': 'Investopedia',           'tier': 2, 'cat': 'MARKET', 'weight': 1.0},
    {'url': 'https://rss.app/feeds/tech-stocks-news.xml',
     'source': 'TechStock News',         'tier': 2, 'cat': 'MARKET', 'weight': 1.0},

    # ══════════════════════════════════
    #   V.  DEV — Developer & Emerging Tech
    # ══════════════════════════════════
    {'url': 'https://news.ycombinator.com/rss',
     'source': 'Hacker News',            'tier': 1, 'cat': 'DEV', 'weight': 1.5},
    {'url': 'https://rss.slashdot.org/Slashdot/slashdotMain',
     'source': 'Slashdot',               'tier': 2, 'cat': 'DEV', 'weight': 1.0},
    {'url': 'https://dev.to/feed',
     'source': 'Dev.to',                 'tier': 2, 'cat': 'DEV', 'weight': 1.0},
    {'url': 'https://github.blog/feed/',
     'source': 'GitHub Blog',            'tier': 1, 'cat': 'DEV', 'weight': 1.4},
    {'url': 'https://spectrum.ieee.org/rss',
     'source': 'IEEE Spectrum',          'tier': 1, 'cat': 'DEV', 'weight': 1.3},
    {'url': 'https://stackoverflow.blog/feed',
     'source': 'Stack Overflow Blog',    'tier': 1, 'cat': 'DEV', 'weight': 1.3},
    {'url': 'https://siliconangle.com/feed/',
     'source': 'SiliconANGLE',           'tier': 2, 'cat': 'DEV', 'weight': 1.1},
    {'url': 'https://singularityhub.com/feed/',
     'source': 'Singularity Hub',        'tier': 2, 'cat': 'DEV', 'weight': 1.0},
    {'url': 'https://www.infoq.com/feed/',
     'source': 'InfoQ',                  'tier': 2, 'cat': 'DEV', 'weight': 1.1},
    {'url': 'https://feeds.feedburner.com/oreilly/radar',
     'source': "O'Reilly Radar",         'tier': 2, 'cat': 'DEV', 'weight': 1.1},
]

# ─── KEYWORD CLASSIFICATION ─────────────────────────────────────
KW_MAP = {
    'AI': [
        'artificial intelligence', ' ai ', 'machine learning', 'deep learning',
        'neural network', 'gpt', 'llm', 'large language', 'openai', 'anthropic',
        'gemini', 'claude', 'chatgpt', 'transformer', 'nlp', 'natural language',
        'computer vision', 'generative ai', 'foundation model', 'diffusion model',
        'stable diffusion', 'midjourney', 'agi', 'hugging face', 'mistral',
        'llama', 'pytorch', 'tensorflow', 'copilot', 'model training',
    ],
    'SECURITY': [
        'security', 'hack', 'breach', 'vulnerability', 'malware', 'ransomware',
        'phishing', 'zero-day', 'zero day', 'cve-', 'exploit', 'cybersecurity',
        'cyber attack', 'encryption', 'data leak', 'threat actor', 'ddos',
        'botnet', 'trojan', 'spyware', 'ciso', 'pentest', 'dark web',
        'credential', 'backdoor', 'bug bounty', 'patch tuesday', 'intrusion',
        'firewall', 'threat intelligence', 'incident response',
    ],
    'MARKET': [
        'stock', 'ipo', 'valuation', 'earnings', 'revenue', 'funding', 'venture',
        'acquisition', 'merger', 'nasdaq', 'nasdaq100', 's&p', 'dow jones',
        'market cap', 'shares', 'investor', 'quarterly', 'annual report',
        'fintech', 'crypto', 'bitcoin', 'ethereum', 'trade', 'gdp',
        'inflation', 'federal reserve', 'interest rate', 'layoff', 'vc round',
    ],
    'DEV': [
        'developer', 'programming', 'open source', 'github', 'framework',
        'library', 'sdk', 'python', 'javascript', 'typescript', 'react',
        'node.js', 'rust', 'golang', 'kotlin', 'swift', 'docker', 'kubernetes',
        'devops', 'ci/cd', 'microservice', 'api design', 'software architecture',
        'backend', 'frontend', 'full stack', 'database', 'quantum computing',
        'robotics', 'iot', 'edge computing', 'wasm', 'webassembly',
    ],
    'CORE': [
        'technology', 'hardware', 'product launch', 'consumer tech', 'cloud',
        'aws', 'azure', 'gcp', 'startup', 'silicon valley', 'big tech',
        'apple', 'google', 'microsoft', 'meta', 'amazon', 'smartphone',
        'chip', 'semiconductor', 'processor', 'laptop', 'platform',
        'software update', 'operating system', 'enterprise', 'saas',
    ],
}

BREAKING_KW = [
    'breaking', 'zero-day', 'critical vulnerability', 'data breach',
    'major hack', 'emergency patch', 'under attack', 'actively exploited',
    'mass exploitation', 'ransomware attack', 'nation-state attack',
    'critical infrastructure', 'urgent', 'market crash', 'circuit breaker',
]

# ─── MARKET SENTIMENT KEYWORDS ──────────────────────────────────
SENTIMENT_SCORES: dict[str, int] = {
    'bullish':       +3, 'rally':         +3, 'surge':       +3,
    'record high':   +3, 'all-time high': +3, 'soar':        +2,
    'ipo':           +2, 'profitable':    +2, 'growth':      +1,
    'gain':          +1, 'profit':        +1, 'acquisition': +1,
    'merger':        +1, 'upgrade':       +2, 'outperform':  +2,
    'beat earnings': +3, 'raised guidance': +2,
    'bearish':       -3, 'plunge':        -3, 'crash':       -3,
    'recession':     -3, 'layoff':        -2, 'layoffs':     -2,
    'decline':       -1, 'loss':          -1, 'downgrade':   -2,
    'warning':       -1, 'missed earnings': -3, 'cut guidance': -2,
    'bankruptcy':    -4, 'selloff':       -3, 'bear market': -3,
}

# ─── SHARED STATE ───────────────────────────────────────────────
cache_lock    = threading.RLock()
article_cache = {
    'articles':    [],
    'stats':       {},
    'sentiment':   {},
    'last_update': None,
    'fetching':    False,
    '_by_cat':     {cat: [] for cat in CATEGORY_INTERVALS},
}

# ─── UTILITY FUNCTIONS ──────────────────────────────────────────
def strip_html(text: str) -> str:
    if not text:
        return ''
    text = re.sub(r'<[^>]+>', ' ', text)
    for entity, rep in [('&amp;', '&'), ('&lt;', '<'), ('&gt;', '>'),
                         ('&quot;', '"'), ('&apos;', "'")]:
        text = text.replace(entity, rep)
    text = re.sub(r'&#?[a-zA-Z0-9]+;', '', text)
    return re.sub(r'\s+', ' ', text).strip()

def make_id(title: str, link: str) -> str:
    raw = (title or '') + (link or '')
    return hashlib.md5(raw.encode('utf-8', errors='replace')).hexdigest()[:12]

def parse_date(raw: str):
    if not raw:
        return None
    for fmt in ('%a, %d %b %Y %H:%M:%S %z',
                '%Y-%m-%dT%H:%M:%S%z',
                '%Y-%m-%dT%H:%M:%SZ'):
        try:
            return datetime.strptime(raw.strip(), fmt).isoformat()
        except ValueError:
            pass
    try:
        return parsedate_to_datetime(raw).isoformat()
    except Exception:
        pass
    try:
        return datetime.fromisoformat(raw.replace('Z', '+00:00')).isoformat()
    except Exception:
        return None

def classify(title: str, summary: str, default_cat: str) -> str:
    txt = f"{title or ''} {summary or ''}".lower()
    best, best_score = default_cat, 1
    for cat, keywords in KW_MAP.items():
        sc = sum(1 for kw in keywords if kw in txt)
        if sc > best_score:
            best_score, best = sc, cat
    return best

def is_breaking(title: str, summary: str) -> bool:
    txt = f"{title or ''} {summary or ''}".lower()
    return any(kw in txt for kw in BREAKING_KW)

def importance_score(article: dict) -> int:
    score = 100
    pub = article.get('pubDate')
    if pub:
        try:
            age_h = (datetime.now(timezone.utc)
                     - datetime.fromisoformat(pub)).total_seconds() / 3600
            if age_h < 1:      score += 55
            elif age_h < 6:    score += 35
            elif age_h < 24:   score += 12
            else:              score -= min(age_h * 0.4, 50)
        except Exception:
            pass
    if article.get('breaking'):               score += 40
    if article.get('tier') == 1:              score += 20
    if len(article.get('summary', '')) > 80:  score += 5
    w = article.get('feed_weight', 1.0)
    return max(0, int(score * w))

def dedup_by_md5(articles: list) -> list:
    seen_ids    = set()
    seen_titles = set()
    out = []
    for a in articles:
        uid = a.get('id', '')
        tk = re.sub(r'[^a-z0-9]', '', (a.get('title') or '').lower())[:52]
        if uid in seen_ids or tk in seen_titles:
            continue
        seen_ids.add(uid)
        if tk:
            seen_titles.add(tk)
        out.append(a)
    return out

# ─── MARKET SENTIMENT ENGINE ────────────────────────────────────
def compute_market_sentiment(articles: list) -> dict:
    raw_score   = 0
    signal_cnt  = 0
    bullish_cnt = 0
    bearish_cnt = 0
    matched_kw: list[str] = []
    market_arts = [a for a in articles if a.get('category') == 'MARKET']
    for a in market_arts:
        txt = (
            (a.get('title', '')   or '') + ' ' +
            (a.get('summary', '') or '')
        ).lower()
        for kw, val in SENTIMENT_SCORES.items():
            if kw in txt:
                raw_score  += val
                signal_cnt += 1
                if val > 0:
                    bullish_cnt += 1
                    if kw not in matched_kw:
                        matched_kw.append(kw)
                else:
                    bearish_cnt += 1
    if signal_cnt == 0:
        label = 'Neutral'
        pct   = 50
    else:
        pct = max(0, min(100, int(50 + (raw_score / max(signal_cnt, 1)) * 10)))
        if raw_score >= 8:       label = 'Strongly Bullish'
        elif raw_score >= 3:     label = 'Bullish'
        elif raw_score <= -8:    label = 'Strongly Bearish'
        elif raw_score <= -3:    label = 'Bearish'
        else:                    label = 'Neutral'
    return {
        'label':          label,
        'raw_score':      raw_score,
        'pct':            pct,
        'signal_count':   signal_cnt,
        'bullish_signals': bullish_cnt,
        'bearish_signals': bearish_cnt,
        'top_keywords':   matched_kw[:6],
        'market_articles': len(market_arts),
    }

# ─── FEED FETCHING ──────────────────────────────────────────────
def fetch_feed(feed: dict) -> list:
    url        = feed['url']
    source     = feed['source']
    tier       = feed['tier']
    default_cat = feed['cat']
    weight     = feed.get('weight', 1.0)
    headers    = {'User-Agent': 'NEXON-TechDashboard/3.5 (+https://nexon.tech)'}
    try:
        resp = requests.get(url, timeout=CONFIG['timeout'], headers=headers)
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
    except Exception:
        try:
            parsed = feedparser.parse(url)
        except Exception as e2:
            log.warning(f"Failed {source}: {e2}")
            return []
    articles = []
    for entry in parsed.entries[:CONFIG['per_feed']]:
        title       = strip_html(getattr(entry, 'title', '') or '')
        link        = getattr(entry, 'link', '') or ''
        summary_raw = (
            getattr(entry, 'content', [{}])[0].get('value', '') or
            getattr(entry, 'summary', '') or
            getattr(entry, 'description', '') or ''
        )
        summary = strip_html(summary_raw)[:220]
        pub_raw  = (
            getattr(entry, 'published', None) or
            getattr(entry, 'updated',   None) or
            getattr(entry, 'created',   None)
        )
        pub_date = parse_date(pub_raw or '')
        cat      = classify(title, summary, default_cat)
        breaking = is_breaking(title, summary)
        art = {
            'id':          make_id(title, link),
            'title':       title or 'Untitled',
            'summary':     summary,
            'link':        link or '#',
            'source':      source,
            'tier':        tier,
            'feed_weight': weight,
            'pubDate':     pub_date,
            'category':    cat,
            'breaking':    breaking,
            'score':       0,
        }
        art['score'] = importance_score(art)
        articles.append(art)
    return articles

def fetch_category(cat: str) -> tuple[list, set]:
    cat_feeds = [f for f in FEEDS if f['cat'] == cat]
    log.info(f"[{cat}] Fetching {len(cat_feeds)} feeds …")
    all_arts     = []
    active_srcs: set = set()
    batch_sz = CONFIG['batch_size']
    for i in range(0, len(cat_feeds), batch_sz):
        batch   = cat_feeds[i:i + batch_sz]
        results = [None] * len(batch)
        def worker(idx: int, f: dict) -> None:
            try:
                arts = fetch_feed(f)
                results[idx] = arts
                if arts:
                    active_srcs.add(f['source'])
                log.info(f"  ✓ [{cat}] {f['source']:35s} {len(arts)} articles")
            except Exception as e:
                log.warning(f"  ✗ [{cat}] {f['source']:35s} {e}")
                results[idx] = []
        threads = [threading.Thread(target=worker, args=(j, f), daemon=True)
                   for j, f in enumerate(batch)]
        for t in threads: t.start()
        for t in threads: t.join(timeout=CONFIG['timeout'] + 2)
        for r in results:
            if r:
                all_arts.extend(r)
        if i + batch_sz < len(cat_feeds):
            time.sleep(CONFIG['batch_delay'])
    return all_arts, active_srcs

def fetch_all() -> tuple[list, dict]:
    log.info(f"Full aggregation — {len(FEEDS)} feeds across {len(CATEGORY_INTERVALS)} categories")
    combined: list = []
    all_srcs: set  = set()
    for cat in CATEGORY_INTERVALS:
        arts, srcs = fetch_category(cat)
        with _cat_lock:
            article_cache['_by_cat'][cat] = arts
            _cat_last_refresh[cat]        = time.time()
        combined.extend(arts)
        all_srcs.update(srcs)
    deduped = dedup_by_md5(combined)
    deduped.sort(key=lambda a: a['score'], reverse=True)
    deduped = deduped[:CONFIG['max_total']]
    stats = {
        'total':       len(deduped),
        'sources':     len(all_srcs),
        'feeds':       len(FEEDS),
        'breaking':    sum(1 for a in deduped if a['breaking']),
        'by_category': {},
        'last_update': datetime.now(timezone.utc).isoformat(),
    }
    for a in deduped:
        c = a['category']
        stats['by_category'][c] = stats['by_category'].get(c, 0) + 1
    log.info(f"Aggregation complete — {len(deduped)} articles from {len(all_srcs)} sources")
    return deduped, stats

# ─── CACHE MANAGEMENT ───────────────────────────────────────────
def _rebuild_combined() -> tuple[list, dict]:
    combined: list = []
    all_srcs: set  = set()
    for cat_arts in article_cache['_by_cat'].values():
        combined.extend(cat_arts)
        all_srcs.update(a['source'] for a in cat_arts)
    deduped = dedup_by_md5(combined)
    deduped.sort(key=lambda a: a['score'], reverse=True)
    deduped = deduped[:CONFIG['max_total']]
    stats = {
        'total':       len(deduped),
        'sources':     len(all_srcs),
        'feeds':       len(FEEDS),
        'breaking':    sum(1 for a in deduped if a['breaking']),
        'by_category': {},
        'last_update': datetime.now(timezone.utc).isoformat(),
    }
    for a in deduped:
        c = a['category']
        stats['by_category'][c] = stats['by_category'].get(c, 0) + 1
    return deduped, stats

def refresh_cache(categories: list[str] | None = None):
    with cache_lock:
        if article_cache['fetching']:
            return
        article_cache['fetching'] = True
    try:
        if categories is None:
            articles, stats = fetch_all()
        else:
            for cat in categories:
                arts, srcs = fetch_category(cat)
                with _cat_lock:
                    article_cache['_by_cat'][cat] = arts
                    _cat_last_refresh[cat]        = time.time()
                log.info(f"[{cat}] Partial refresh: {len(arts)} articles")
            articles, stats = _rebuild_combined()
        sentiment = compute_market_sentiment(articles)
        with cache_lock:
            article_cache['articles']    = articles
            article_cache['stats']       = stats
            article_cache['sentiment']   = sentiment
            article_cache['last_update'] = datetime.now(timezone.utc).isoformat()
            article_cache['fetching']    = False
        with open(CONFIG['cache_file'], 'w', encoding='utf-8') as f:
            json.dump({
                'articles':  articles,
                'stats':     stats,
                'sentiment': sentiment,
            }, f, ensure_ascii=False)
        log.info(f"Cache persisted → {CONFIG['cache_file']}")
    except Exception as e:
        log.error(f"Cache refresh failed: {e}")
        with cache_lock:
            article_cache['fetching'] = False

def load_cache_from_disk():
    try:
        with open(CONFIG['cache_file'], 'r', encoding='utf-8') as f:
            data = json.load(f)
        with cache_lock:
            article_cache['articles']  = data.get('articles',  [])
            article_cache['stats']     = data.get('stats',     {})
            article_cache['sentiment'] = data.get('sentiment', {})
        n = len(article_cache['articles'])
        log.info(f"Loaded {n} articles from disk cache")
    except FileNotFoundError:
        log.info("No disk cache found — will fetch on startup")
    except Exception as e:
        log.warning(f"Could not load cache: {e}")

# ─── STAGGERED BACKGROUND REFRESHER ────────────────────────────
def background_refresher():
    log.info("Staggered background refresher started")
    while True:
        time.sleep(60)
        now = time.time()
        due = []
        with _cat_lock:
            for cat, interval in CATEGORY_INTERVALS.items():
                if now - _cat_last_refresh.get(cat, 0) >= interval:
                    due.append(cat)
        if due:
            log.info(f"Staggered refresh due for: {', '.join(due)}")
            refresh_cache(categories=due)

# ─── TRENDING ENGINE ────────────────────────────────────────────
_STOP = {
    'the','and','for','with','that','this','from','have','will','are','was',
    'were','has','been','its','their','they','which','when','your','more',
    'than','also','can','not','but','about','into','after','before','some',
    'what','over','such','other','then','there','these','those','even','just',
    'like','well','very','said','says','use','new','how','get','all','one',
    'two','data','using','could','would','should','being','make','made',
    'both','another','where','out','any','who','may','only','report',
}

def compute_trending(articles: list) -> list:
    freq: dict = {}
    for a in articles:
        words = re.findall(r'[a-z]{4,}', (a.get('title', '') or '').lower())
        words = [w for w in words if w not in _STOP]
        for w in words:
            freq[w] = freq.get(w, 0) + 1
        for i in range(len(words) - 1):
            p = f"{words[i]} {words[i+1]}"
            freq[p] = freq.get(p, 0) + 2
    top = sorted(freq.items(), key=lambda x: x[1], reverse=True)[:15]
    return [{'keyword': kw.title(), 'count': cnt} for kw, cnt in top]

# ═══════════════════════════════════════════════════════════════
#   NEW FEATURES: Entities, Radar, Briefing, Analytics
# ═══════════════════════════════════════════════════════════════

ENTITIES = [
    "Apple", "Microsoft", "Google", "Amazon", "Meta", "Nvidia", "Tesla", "OpenAI",
    "Anthropic", "xAI", "GPT", "Claude", "Gemini", "Linux", "Windows", "Android",
    "iOS", "Kubernetes", "Docker", "AWS", "Azure", "GCP", "Firefox", "Chrome",
    "Bitcoin", "Ethereum", "Cerebras", "Intel", "AMD", "Rivian", "SpaceX", "Blue Origin",
]

def compute_entities(articles):
    entity_stats = {e: {'count': 0, 'bullish': 0, 'bearish': 0} for e in ENTITIES}
    for a in articles:
        txt = ((a.get('title','') or '') + ' ' + (a.get('summary','') or '')).lower()
        for ent in ENTITIES:
            if ent.lower() in txt:
                entity_stats[ent]['count'] += 1
                # simple sentiment flag (first matching keyword wins)
                for kw, val in SENTIMENT_SCORES.items():
                    if kw in txt:
                        if val > 0:
                            entity_stats[ent]['bullish'] += 1
                        elif val < 0:
                            entity_stats[ent]['bearish'] += 1
                        break
    res = []
    for name, data in entity_stats.items():
        if data['count'] > 0:
            res.append({
                'name': name,
                'mentions': data['count'],
                'bullish': data['bullish'],
                'bearish': data['bearish'],
                'score': data['bullish'] - data['bearish'],
            })
    return sorted(res, key=lambda x: x['mentions'], reverse=True)[:15]

def compute_radar(articles):
    from collections import Counter
    stop = {'the','and','for','with','that','this','from','have','will','are','was',
            'were','has','been','its','their','they','which','when','your','more',
            'than','also','can','not','but','about','into','after','before','some',
            'what','over','such','other','then','there','these','those','even','just',
            'like','well','very','said','says','use','new','how','get','all','one',
            'two','data','using','could','would','should','being','make','made',
            'both','another','where','out','any','who','may','only','report'}
    freq = Counter()
    for a in articles:
        words = re.findall(r'[a-z]{4,}', (a.get('title','') or '').lower())
        words = [w for w in words if w not in stop]
        freq.update(words)
    top_words = [w for w,_ in freq.most_common(30)]
    nodes = [{'id': w, 'group': 1} for w in top_words]
    links = []
    for i, w1 in enumerate(top_words):
        for j in range(i+1, len(top_words)):
            count = 0
            for a in articles:
                txt = (a.get('title','') or '').lower()
                if w1 in txt and top_words[j] in txt:
                    count += 1
            if count > 0:
                links.append({'source': i, 'target': j, 'value': count})
    return {'nodes': nodes, 'links': links}

def compute_briefing(articles):
    top = sorted(articles, key=lambda a: a.get('score',0), reverse=True)[:15]
    lines = []
    for a in top:
        lines.append(f"• {a.get('title','')} ({a.get('source','')})")
    return "\n".join(lines) if lines else "No articles available."

def compute_analytics(articles):
    now = datetime.now(timezone.utc)
    buckets = defaultdict(lambda: defaultdict(int))
    for a in articles:
        if a.get('pubDate'):
            try:
                t = datetime.fromisoformat(a['pubDate'])
                hour_key = t.replace(minute=0, second=0, microsecond=0)
                if now - hour_key <= timedelta(hours=24):
                    cat = a.get('category', 'CORE')
                    buckets[hour_key.isoformat()][cat] += 1
                    buckets[hour_key.isoformat()]['ALL'] += 1
            except:
                pass
    result = []
    for h in range(24, -1, -1):
        hour = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=h)
        key = hour.isoformat()
        counts = buckets.get(key, {})
        result.append({'hour': hour.strftime('%H:%M'), 'counts': counts})
    return result

# ─── HTTP SERVER (with static file support + new endpoints) ────
class NexonHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        log.info(f"HTTP  {self.address_string()}  {fmt % args}")

    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, OPTIONS')
        self.send_header('Cache-Control', 'public, max-age=30')
        self.end_headers()
        self.wfile.write(body)

    def send_static_file(self, filepath):
        try:
            with open(filepath, 'rb') as f:
                content = f.read()
            mime, _ = mimetypes.guess_type(filepath)
            if mime is None: mime = 'application/octet-stream'
            self.send_response(200)
            self.send_header('Content-Type', mime)
            self.send_header('Content-Length', str(len(content)))
            self.end_headers()
            self.wfile.write(content)
        except FileNotFoundError:
            self.send_json({'error':'File not found'}, 404)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, OPTIONS')
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        path = parsed.path.rstrip('/')

        # Static files
        if path == '' or path == '/':
            self.send_static_file('index.html')
            return
        elif path.endswith('.html') or path.endswith('.css') or path.endswith('.js'):
            self.send_static_file(os.path.join(CONFIG['static_dir'], path.lstrip('/')))
            return

        # ── API Endpoints ──────────────────────────────────
        if path == '/api/articles':
            with cache_lock: arts = list(article_cache['articles'])
            cat = (qs.get('category', [''])[0] or '').upper()
            tier = qs.get('tier', [None])[0]
            limit = min(int(qs.get('limit', ['300'])[0]), 800)
            if cat and cat != 'ALL': arts = [a for a in arts if a['category'] == cat]
            if tier:
                try: arts = [a for a in arts if a['tier'] <= int(tier)]
                except: pass
            self.send_json({'articles': arts[:limit], 'total': len(arts)})
        elif path == '/api/stats':
            with cache_lock: stats = dict(article_cache['stats'])
            self.send_json(stats)
        elif path == '/api/sentiment':
            with cache_lock: sent = dict(article_cache['sentiment'])
            self.send_json(sent)
        elif path == '/api/market':
            with cache_lock:
                arts = [a for a in article_cache['articles'] if a['category']=='MARKET']
                sent = article_cache['sentiment']
            self.send_json({'articles': arts[:60], 'total': len(arts), 'sentiment': sent})
        elif path == '/api/trending':
            with cache_lock: arts = list(article_cache['articles'])
            self.send_json({'trending': compute_trending(arts)})
        elif path == '/api/refresh':
            cat = (qs.get('category', [''])[0] or '').upper() or None
            cats = [cat] if cat and cat in CATEGORY_INTERVALS else None
            threading.Thread(target=refresh_cache, kwargs={'categories': cats}, daemon=True).start()
            self.send_json({'status': f"Refresh triggered for {cats or 'ALL'}"})
        # ── NEW ENDPOINTS ─────────────────────────────────
        elif path == '/api/radar':
            with cache_lock: arts = list(article_cache['articles'])
            self.send_json(compute_radar(arts))
        elif path == '/api/entities':
            with cache_lock: arts = list(article_cache['articles'])
            self.send_json(compute_entities(arts))
        elif path == '/api/briefing':
            with cache_lock: arts = list(article_cache['articles'])
            self.send_json({'briefing': compute_briefing(arts)})
        elif path == '/api/analytics':
            with cache_lock: arts = list(article_cache['articles'])
            self.send_json(compute_analytics(arts))
        else:
            self.send_json({'error': 'Not found'}, 404)

# ─── MAIN ───────────────────────────────────────────────────────
def main():
    print("""
╔══════════════════════════════════════════════════════════════════╗
║   NEXON v3.5 – AI Briefing, Tech Radar, Entities, Analytics     ║
║   Dashboard → http://localhost:8080/                             ║
╚══════════════════════════════════════════════════════════════════╝
""")
    load_cache_from_disk()
    server = HTTPServer((CONFIG['host'], CONFIG['port']), NexonHandler)
    log.info(f"Server listening on http://localhost:{CONFIG['port']}")
    def fetch_bg():
        refresh_cache(categories=None)
        background_refresher()
    threading.Thread(target=fetch_bg, daemon=True).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Shutting down …")
        server.server_close()

if __name__ == '__main__':
    main()