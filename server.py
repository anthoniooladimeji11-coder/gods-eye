"""God’s Eye server.

Serves the map from ./pulse, gathers the open data feeds (cached, so many
visitors cost the upstream feeds no more than one), and relays the AI
assistant's requests to Claude so a Claude credential never sits in the page.

Local (default):  python3 server.py   then open http://localhost:8765
  Claude credential, first match wins: a key pasted into the assistant panel,
  ANTHROPIC_API_KEY in the environment, or an `ant auth login` profile.

Public (PULSE_PUBLIC=1): listens on 0.0.0.0:$PORT for a host such as Render or Fly.
  - The assistant uses each visitor's own Claude key (sent per request, never stored).
  - Your server key is used only if PULSE_SHARED_AI=1, limited to PULSE_AI_DAILY
    questions per visitor per day (default 5) and PULSE_AI_DAILY_TOTAL overall (default 200).
  - Settings endpoints are disabled; set AISSTREAM_API_KEY in the environment instead.
  - Each visitor is limited to PULSE_RATE requests per minute to the data API (default 240).
"""
import csv
import gzip
import io
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import anthropic

UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36"

# ---- live TV: 24/7 news channels; their current live video is looked up on YouTube
CHANNELS = [
    ("Al Jazeera English", "UCNye-wNBqNL5ZzHSJj3l8Bg", "GLOBAL"),
    ("BBC News", "UC16niRr50-MSBwiO3YDb3RA", "GLOBAL"),
    ("DW News", "UCknLrEdhRCp1aegoMqRaCZg", "EUROPE"),
    ("FRANCE 24 English", "UCQfwfsi5VrQ8yKZ-UWmAEFg", "EUROPE · AFRICA"),
    ("Sky News", "UCoMdktPbSTixAyNGwb-UYkQ", "UK"),
    ("Channels Television", "UCEXGDNclvmg6RW0vipJYsTQ", "NIGERIA"),
]
# ---- health headlines: Google News searches, tagged by scope
NEWS_QUERIES = [
    ("GLOBAL", "(outbreak OR epidemic OR cholera OR ebola OR mpox OR measles OR \"bird flu\" OR dengue OR \"WHO warns\") when:3d"),
    ("AFRICA", "(Africa CDC OR cholera OR ebola OR lassa OR meningitis OR malaria OR mpox) Africa when:4d"),
    ("NIGERIA", "(NCDC OR lassa OR cholera OR diphtheria OR meningitis OR \"health\") Nigeria when:4d"),
]
_cache = {}
_cache_lock = threading.Lock()


def cached(key, ttl, fn):
    with _cache_lock:
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1]
    val = fn()
    with _cache_lock:
        _cache[key] = (time.time(), val)
    return val


def http_get(url, timeout=15, plain=False):
    # Google News / YouTube need the consent cookie; other feeds (CelesTrak) reject it.
    headers = {"User-Agent": "GodsEye-health-map/1.0", "Digitraffic-User": "GodsEye-health-map", "Accept-Encoding": "gzip"} if plain else {"User-Agent": UA, "Accept-Language": "en", "Cookie": "CONSENT=YES+1; SOCS=CAI"}
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        return body.decode("utf-8", "replace")


def _resolve(ch):
    name, cid, region = ch
    video = None
    try:
        html = http_get(f"https://www.youtube.com/channel/{cid}/live")
        m = re.search(r'<link rel="canonical" href="https://www\.youtube\.com/watch\?v=([\w-]{11})"', html)
        video = m.group(1) if m else None
    except Exception:
        pass
    return {"name": name, "channel": cid, "region": region, "video": video,
            "url": f"https://www.youtube.com/watch?v={video}" if video else f"https://www.youtube.com/channel/{cid}"}


def live_channels():
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(len(CHANNELS)) as pool:
        return list(pool.map(_resolve, CHANNELS))


def stale_ok(key, ttl, fn):
    """Like cached(), but if the refresh fails, keep serving the last good copy."""
    try:
        return cached(key, ttl, fn), None
    except Exception as e:  # noqa: BLE001 - upstream feed down or rate-limited
        with _cache_lock:
            hit = _cache.get(key)
        if hit:
            return hit[1], f"stale: {type(e).__name__}"
        raise


# Backup when OpenSky refuses this server (it blocks most cloud hosts): adsb.lol, queried
# around busy regions and the map's hotspots (each query covers 250 nautical miles).
ADSB_POINTS = [
    (40.7, -74), (34, -118), (41.9, -87.7), (33.7, -84.4), (32.8, -97), (39.8, -104.7), (47.5, -122.3), (37.6, -122.4), (25.8, -80.3),
    (29.9, -95.3), (42.4, -71), (38.9, -77), (36.1, -115.2), (37.24, -115.81), (45.5, -73.6), (43.7, -79.6), (49.2, -123.2), (19.4, -99.1),
    (51.5, -0.4), (48.9, 2.5), (50.1, 8.6), (52.3, 4.8), (40.5, -3.6), (41.8, 12.3), (47.5, 11.5), (55.7, 12.6), (59.6, 17.9), (52.2, 21),
    (41.3, 28.8), (38, 23.9), (55.8, 37.6), (25.3, 55.4), (26.5, 56.2), (24.5, 46.7), (30.6, 32.35), (31.9, 35), (35.7, 51.4), (12.6, 43.4),
    (19.1, 72.9), (28.6, 77.1), (13, 77.7), (22.6, 88.4), (23.8, 90.4), (1.4, 103.9), (2.6, 101.3), (13.7, 100.7), (-6.1, 106.7), (14.5, 121),
    (22.3, 114), (31.2, 121.5), (40, 116.6), (35.6, 139.8), (37.5, 126.9), (34.8, 135.4), (-33.9, 151.2), (-37.7, 144.8), (-31.9, 116),
    (6.6, 3.3), (9, 7.3), (5.6, -0.2), (14.7, -17.4), (-1.3, 36.9), (9, 38.8), (-26.1, 28.2), (-33.9, 18.6), (30.1, 31.4), (33.4, -7.6),
    (-4.3, 15.3), (0.3, 32.6), (-23.4, -46.5), (-22.8, -43.2), (-34.8, -58.5), (4.7, -74.1), (-12, -77.1), (9.1, -79.7), (-33.4, -70.8),
]
REG_CC = [("N", "United States"), ("C-", "Canada"), ("G-", "United Kingdom"), ("F-", "France"), ("D-", "Germany"), ("EC-", "Spain"), ("I-", "Italy"),
          ("PH-", "Netherlands"), ("EI-", "Ireland"), ("HB-", "Switzerland"), ("OE-", "Austria"), ("SE-", "Sweden"), ("LN-", "Norway"), ("OH-", "Finland"),
          ("OY-", "Denmark"), ("SP-", "Poland"), ("TC-", "Turkey"), ("SX-", "Greece"), ("RA-", "Russia"), ("A6-", "United Arab Emirates"), ("A7-", "Qatar"),
          ("A9C-", "Bahrain"), ("HZ-", "Saudi Arabia"), ("EP-", "Iran"), ("4X-", "Israel"), ("SU-", "Egypt"), ("VT-", "India"), ("AP-", "Pakistan"),
          ("S2-", "Bangladesh"), ("9V-", "Singapore"), ("9M-", "Malaysia"), ("HS-", "Thailand"), ("PK-", "Indonesia"), ("RP-", "Philippines"),
          ("B-", "China"), ("JA", "Japan"), ("HL", "South Korea"), ("VH-", "Australia"), ("ZK-", "New Zealand"), ("5N-", "Nigeria"), ("9G-", "Ghana"),
          ("5Y-", "Kenya"), ("ET-", "Ethiopia"), ("ZS-", "South Africa"), ("CN-", "Morocco"), ("PP-", "Brazil"), ("PR-", "Brazil"), ("PS-", "Brazil"),
          ("PT-", "Brazil"), ("LV-", "Argentina"), ("CC-", "Chile"), ("HK-", "Colombia"), ("OB-", "Peru"), ("XA-", "Mexico"), ("HP-", "Panama"),
          ("4R-", "Sri Lanka"), ("A4O-", "Oman"), ("9K-", "Kuwait"), ("YI-", "Iraq"), ("JY-", "Jordan"), ("OD-", "Lebanon"), ("ST-", "Sudan")]
REG_CC.sort(key=lambda x: -len(x[0]))


def _reg_country(r):
    r = (r or "").upper()
    for p, c in REG_CC:
        if r.startswith(p) and (p != "N" or (len(r) > 1 and r[1].isdigit())):
            return c
    return ""


_adsb = {"data": None, "thread": None}


def _safe(fn):
    try:
        return fn()
    except Exception:  # noqa: BLE001
        return None


def _adsb_one(pt):
    for wait in (0, 4, 10):
        time.sleep(wait)
        try:
            req = urllib.request.Request(f"https://api.adsb.lol/v2/point/{pt[0]}/{pt[1]}/250", headers={"User-Agent": "GodsEye-health-map/1.0"})
            with urllib.request.urlopen(req, timeout=25) as r:
                return json.loads(r.read()).get("ac") or []
        except urllib.error.HTTPError as e:
            if e.code != 429:
                return []
        except Exception:  # noqa: BLE001
            return []
    return []


def _adsb_loop():
    """adsb.lol allows about one request a second, so sweep the points slowly and keep the last full sweep."""
    while True:
        seen = {}
        for pt in ADSB_POINTS:
            for ac in _adsb_one(pt):
                if ac.get("lat") is None or ac.get("lon") is None or ac.get("alt_baro") in (None, "ground"):
                    continue
                h = ac.get("hex", "").lstrip("~")
                if not h or h in seen:
                    continue
                alt = ac.get("alt_geom") or ac.get("alt_baro") or 0
                seen[h] = [h, (ac.get("flight") or "").strip(), _reg_country(ac.get("r")), round(ac["lat"], 3), round(ac["lon"], 3),
                           round(alt * 0.3048), round((ac.get("gs") or 0) * 0.5144, 1), round(ac.get("track") or 0), ac.get("squawk") or "",
                           round((ac.get("baro_rate") or 0) * 0.00508, 1)]
            time.sleep(1.3)
            if len(seen) > 300 and _adsb["data"] is None:  # first sweep: show something early
                _adsb["data"] = _adsb_pack(seen)
        if seen:
            _adsb["data"] = _adsb_pack(seen)
        time.sleep(120)


def _adsb_pack(seen):
    return {"time": int(time.time()), "fields": ["icao", "callsign", "country", "lat", "lng", "alt_m", "speed_ms", "heading", "squawk", "vrate_ms"],
            "aircraft": list(seen.values()), "source": "adsb.lol (busy regions and hotspots)"}


def flights_any():
    try:
        if time.time() - _adsb.get("opensky_failed", 0) < 1800:
            raise RuntimeError("OpenSky refused recently")
        return flights()
    except Exception:  # noqa: BLE001 - OpenSky blocks most cloud hosts
        _adsb.setdefault("opensky_failed", 0)
        if time.time() - _adsb["opensky_failed"] >= 1800:
            _adsb["opensky_failed"] = time.time()
        if _adsb["thread"] is None:
            _adsb["thread"] = threading.Thread(target=_adsb_loop, daemon=True)
            _adsb["thread"].start()
        if _adsb["data"] is None:
            raise RuntimeError("backup flight feed still starting")
        return _adsb["data"]


def flights():
    # OpenSky anonymous: ~400 credits/day, a global snapshot costs 4, so cache 5 minutes.
    d = json.loads(http_get("https://opensky-network.org/api/states/all", timeout=40, plain=True))
    out = []
    for x in d.get("states") or []:
        # icao24, callsign, origin_country, time_position, last_contact, lon, lat, baro_alt, on_ground, velocity, track, vrate, sensors, geo_alt, squawk
        if x[8] or x[5] is None or x[6] is None:
            continue
        out.append([x[0], (x[1] or "").strip(), x[2], round(x[6], 3), round(x[5], 3),
                    round(x[13] or x[7] or 0), round(x[9] or 0, 1), round(x[10] or 0), x[14] or "", round(x[11] or 0, 1)])
    return {"time": d.get("time"), "fields": ["icao", "callsign", "country", "lat", "lng", "alt_m", "speed_ms", "heading", "squawk", "vrate_ms"], "aircraft": out}


def _adsbdb(path):
    try:
        return json.loads(http_get("https://api.adsbdb.com/v0/" + path, timeout=15, plain=True)).get("response")
    except urllib.error.HTTPError as e:
        if e.code == 404:  # unknown callsign / aircraft
            return None
        raise


NET_FILE = Path(__file__).with_name("routenet_cache.json")


# ---------- medicine supply: shortages, recalls, falsified-medicine alerts (official open feeds) ----------
def _txt(h):
    import html as _h
    h = re.sub(r"<script.*?</script>|<style.*?</style>", " ", h, flags=re.S)
    return re.sub(r"\s+", " ", _h.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def _fda_date(s):  # "11/30/2026" or "20261202" -> "2026-11-30"
    s = s or ""
    if re.fullmatch(r"\d{8}", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:]}"
    m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", s)
    return f"{m[3]}-{m[1]}-{m[2]}" if m else ""


def _eu_date(s):  # "29/06/2026" -> "2026-06-29"
    m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", s or "")
    return f"{m[3]}-{m[2]}-{m[1]}" if m else ""


def fda_shortages():
    rows = []
    for skip in (0, 1000):
        d = json.loads(http_get(f"https://api.fda.gov/drug/shortages.json?search=status:Current&limit=1000&skip={skip}", timeout=40, plain=True))
        rows += d.get("results") or []
        if len(d.get("results") or []) < 1000:
            break
    by = {}
    for r in rows:
        name = re.sub(r"\s+", " ", (r.get("generic_name") or (r.get("openfda") or {}).get("generic_name", [""])[0] or "?")).strip()
        k = name.lower()
        g = by.setdefault(k, {"name": name, "cats": set(), "avail": set(), "reasons": set(), "firms": set(), "forms": set(), "n": 0, "updated": "", "posted": "9999", "info": ""})
        g["n"] += 1
        g["cats"].update(r.get("therapeutic_category") or [])
        if r.get("availability"):
            g["avail"].add(r["availability"])
        if r.get("shortage_reason"):
            g["reasons"].add(r["shortage_reason"])
        if r.get("company_name"):
            g["firms"].add(r["company_name"])
        if r.get("dosage_form"):
            g["forms"].add(r["dosage_form"])
        u, p = _fda_date(r.get("update_date")), _fda_date(r.get("initial_posting_date"))
        g["updated"] = max(g["updated"], u)
        g["posted"] = min(g["posted"], p or "9999")
        if not g["info"] and r.get("related_info"):
            g["info"] = r["related_info"][:200]
    out = [{"name": g["name"], "categories": sorted(g["cats"]), "availability": sorted(g["avail"]), "reasons": sorted(g["reasons"])[:3],
            "companies": len(g["firms"]), "forms": sorted(g["forms"])[:4], "presentations": g["n"], "updated": g["updated"],
            "since": "" if g["posted"] == "9999" else g["posted"], "info": g["info"]} for g in by.values()]
    out.sort(key=lambda x: x["updated"], reverse=True)
    return {"source": "US FDA drug shortages (openFDA)", "url": "https://dps.fda.gov/drugshortages", "presentations": len(rows), "items": out}


def fda_recalls():
    end = time.strftime("%Y%m%d")
    start = time.strftime("%Y%m%d", time.gmtime(time.time() - 120 * 86400))
    d = json.loads(http_get(f"https://api.fda.gov/drug/enforcement.json?search=report_date:[{start}+TO+{end}]&limit=1000&sort=report_date:desc", timeout=40, plain=True))
    out = []
    for r in d.get("results") or []:
        of = r.get("openfda") or {}
        name = (of.get("generic_name") or of.get("brand_name") or [""])[0].title() or r.get("product_description", "")[:60]
        out.append({"name": name, "product": r.get("product_description", "")[:220], "class": r.get("classification", ""),
                    "reason": r.get("reason_for_recall", "")[:240], "firm": r.get("recalling_firm", ""),
                    "where": ", ".join(x for x in (r.get("city"), r.get("state"), r.get("country")) if x),
                    "distribution": r.get("distribution_pattern", "")[:200], "date": _fda_date(r.get("report_date")),
                    "status": r.get("status", ""), "id": r.get("recall_number", "")})
    return {"source": "US FDA drug recalls (openFDA enforcement reports), last 120 days", "url": "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts", "items": out}


def ema_shortages():
    d = json.loads(http_get("https://www.ema.europa.eu/en/documents/report/shortages-output-json-report_en.json", timeout=40, plain=True))
    out = []
    for r in d.get("data") or []:
        if r.get("category") != "Human":
            continue
        out.append({"name": r.get("medicine_affected", ""), "inn": r.get("international_non_proprietary_name_inn_or_common_name", ""),
                    "status": r.get("supply_shortage_status", "") or "Unknown", "areas": [a for a in (r.get("therapeutic_area_mesh") or "").split(";") if a],
                    "forms": r.get("pharmaceutical_forms_affected", ""), "alternatives": r.get("availability_of_alternatives", ""),
                    "expected": r.get("expected_resolution") or _eu_date(r.get("expected_resolution_date")),
                    "updated": _eu_date(r.get("last_updated_date")), "since": _eu_date(r.get("start_of_shortage_date")) or _eu_date(r.get("first_published_date")),
                    "url": r.get("shortage_url", "")})
    out.sort(key=lambda x: x["updated"], reverse=True)
    out.sort(key=lambda x: x["status"] != "Shortage ongoing")
    return {"source": "European Medicines Agency shortages catalogue (EU-level shortages of centrally authorised medicines)", "url": "https://www.ema.europa.eu/en/human-regulatory-overview/post-authorisation/medicine-shortages-availability-issues/public-information-medicine-shortages", "items": out}


def mhra_alerts():
    d = json.loads(http_get("https://www.gov.uk/api/search.json?filter_format=medical_safety_alert&count=120&order=-public_timestamp&fields=title,link,public_timestamp,description,alert_type", timeout=30, plain=True))
    out = []
    for r in d.get("results") or []:
        if "medicines-recall-notification" not in (r.get("alert_type") or []):
            continue
        t = r.get("title", "").strip()
        m = re.match(r"(?:UPDATE:\s*)?Class (\d)", t)
        out.append({"title": t, "class": f"Class {m[1]}" if m else "", "date": (r.get("public_timestamp") or "")[:10],
                    "summary": (r.get("description") or "")[:240], "url": "https://www.gov.uk" + r.get("link", "")})
    return {"source": "UK MHRA medicines recalls and defect notifications (GOV.UK)", "url": "https://www.gov.uk/drug-device-alerts", "items": out[:40]}


WHO_MPA = "https://www.who.int/teams/regulation-prequalification/incidents-and-SF/full-list-of-who-medical-product-alerts"


def _who_alert_body(url):
    h = http_get(url, timeout=25, plain=True)
    t = _txt((re.search(r"<article.*?</article>", h, re.S) or [h])[0])
    i = t.find("This WHO Medical Product Alert")
    if i < 0:
        i = max(0, t.find("Alert Summary"))
    return t[i:i + 900]


def who_product_alerts():
    h = http_get(WHO_MPA, timeout=30, plain=True)
    seen, items = set(), []
    for href, label in re.findall(r'<a href="((?:https://www\.who\.int)?/news/item/[^"]*medical-product-alert[^"]*)"[^>]*aria-label="([^"]+)"', h):
        url = href if href.startswith("http") else "https://www.who.int" + href
        if url in seen:
            continue
        seen.add(url)
        m = re.search(r"/news/item/(\d{2})-(\d{2})-(\d{4})", url)
        import html as _h
        items.append({"title": _h.unescape(label), "date": f"{m[3]}-{m[2]}-{m[1]}" if m else "", "url": url})
    items.sort(key=lambda x: x["date"], reverse=True)
    items = items[:14]

    def body(it):
        try:
            it["summary"], _ = stale_ok("mpa:" + it["url"], 7 * 86400, lambda: _who_alert_body(it["url"]))
        except Exception:  # noqa: BLE001
            it["summary"] = ""
        return it
    with ThreadPoolExecutor(6) as pool:
        items = list(pool.map(body, items))
    return {"source": "WHO Medical Product Alerts (substandard and falsified medicines)", "url": WHO_MPA, "items": items}


MED_FEEDS = {"fda_shortages": (fda_shortages, 6 * 3600), "ema_shortages": (ema_shortages, 6 * 3600),
             "fda_recalls": (fda_recalls, 6 * 3600), "mhra_recalls": (mhra_alerts, 3 * 3600), "who_alerts": (who_product_alerts, 12 * 3600)}


def medicines():
    def run(k):
        fn, ttl = MED_FEEDS[k]
        try:
            data, note = stale_ok("med:" + k, ttl, fn)
            return k, {**data, "note": note}
        except Exception as e:  # noqa: BLE001
            return k, {"items": [], "error": f"{type(e).__name__}: {e}"[:160]}
    with ThreadPoolExecutor(len(MED_FEEDS)) as pool:
        return {**dict(pool.map(run, MED_FEEDS)), "generated": time.time()}


# ---------- pandemic early warning: open signals that often move before official reports ----------
EW_DISEASES = [  # key, Wikipedia (en) article, news search term
    ("ebola", "Ebola", "Ebola"), ("marburg", "Marburg_virus_disease", "Marburg virus"), ("mpox", "Mpox", "mpox"),
    ("cholera", "Cholera", "cholera"), ("measles", "Measles", "measles"), ("h5n1", "Influenza_A_virus_subtype_H5N1", "H5N1 OR \"bird flu\""),
    ("dengue", "Dengue_fever", "dengue"), ("nipah", "Nipah_virus_infection", "Nipah"), ("mers", "Middle_East_respiratory_syndrome", "MERS coronavirus"),
    ("lassa", "Lassa_fever", "Lassa fever"), ("yellowfever", "Yellow_fever", "\"yellow fever\""), ("polio", "Polio", "polio"),
    ("meningitis", "Meningitis", "meningitis"), ("plague", "Plague_(disease)", "plague bubonic OR pneumonic"), ("anthrax", "Anthrax", "anthrax"),
    ("chikungunya", "Chikungunya", "chikungunya"), ("oropouche", "Oropouche_fever", "Oropouche"), ("diphtheria", "Diphtheria", "diphtheria"),
    ("cchf", "Crimean–Congo_hemorrhagic_fever", "Crimean-Congo OR CCHF"), ("riftvalley", "Rift_Valley_fever", "\"Rift Valley fever\""),
    ("hmpv", "Human_metapneumovirus", "HMPV OR metapneumovirus"), ("covid", "COVID-19", "COVID new variant"), ("pertussis", "Whooping_cough", "\"whooping cough\""),
    ("legionnaires", "Legionnaires'_disease", "Legionnaires"), ("hantavirus", "Hantavirus_infection", "hantavirus"), ("zika", "Zika_fever", "Zika"),
    ("rabies", "Rabies", "rabies outbreak"), ("typhoid", "Typhoid_fever", "typhoid"), ("diseasex", "Disease_X", "\"Disease X\""),
    ("pneumonia", "Pneumonia", "\"pneumonia cluster\" OR \"unknown pneumonia\""),
]
EW_MYSTERY = [
    ("en", "US:en", '"mystery illness" OR "mysterious illness" OR "unknown disease" OR "unexplained deaths" OR "mysterious disease" OR "strange disease" when:10d'),
    ("fr", "FR:fr", '"maladie mystérieuse" OR "maladie inconnue" OR "décès inexpliqués" when:10d'),
    ("es", "MX:es-419", '"enfermedad misteriosa" OR "enfermedad desconocida" OR "muertes inexplicables" when:10d'),
    ("pt", "BR:pt-419", '"doença misteriosa" OR "doença desconhecida" OR "mortes inexplicadas" when:10d'),
]
WIKI_UA = {"User-Agent": "GodsEye-health-map/1.0 (open-data health map)"}


_wiki_sem = threading.Semaphore(1)


def _wiki_views(article):
    end = time.strftime("%Y%m%d", time.gmtime(time.time() - 86400))
    start = time.strftime("%Y%m%d", time.gmtime(time.time() - 40 * 86400))
    req = urllib.request.Request(f"https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/{urllib.parse.quote(article, safe='')}/daily/{start}/{end}", headers=WIKI_UA)
    for attempt in range(4):
        try:
            with _wiki_sem:
                time.sleep(0.25)
                with urllib.request.urlopen(req, timeout=20) as r:
                    v = [x["views"] for x in json.loads(r.read())["items"]]
            break
        except urllib.error.HTTPError as e:
            if e.code != 429 or attempt == 3:
                raise
            time.sleep(1.5 * (attempt + 1))
    if len(v) < 20:
        return None
    base = sorted(v[-32:-2])
    med = base[len(base) // 2] or 1
    mad = sorted(abs(x - med) for x in base)[len(base) // 2] or max(1, med * 0.1)
    recent = sum(v[-2:]) / 2
    return {"views": round(recent), "baseline": med, "ratio": round(recent / med, 2), "z": round((recent - med) / (1.4826 * mad), 1), "series": v[-30:]}


def _gnews(q, ceid="US:en"):
    hl = ceid.split(":")[1]
    url = "https://news.google.com/rss/search?" + urllib.parse.urlencode({"q": q, "hl": hl, "gl": ceid.split(":")[0], "ceid": ceid})
    out = []
    for it in ET.fromstring(http_get(url, timeout=20)).iter("item"):
        title = (it.findtext("title") or "").strip()
        src = it.find("source")
        source = (src.text or "").strip() if src is not None else ""
        if source and title.endswith(" - " + source):
            title = title[: -len(" - " + source)]
        try:
            ts = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
        except Exception:  # noqa: BLE001
            continue
        out.append({"title": title, "source": source, "url": it.findtext("link") or "", "t": int(ts * 1000)})
    return out


def _news_surge(term):
    # Google News returns at most ~100 items, newest first: if a topic hits that cap the ratio means nothing.
    items = _gnews(f"({term}) (outbreak OR cases OR deaths OR spread) when:7d")
    now = time.time() * 1000
    n2 = sum(1 for i in items if now - i["t"] < 2 * 86400e3)
    n5 = sum(1 for i in items if 2 * 86400e3 <= now - i["t"] < 7 * 86400e3)
    capped = len(items) >= 95
    return {"recent2d": n2, "prior5d": n5, "capped": capped, "ratio": None if capped else round((n2 / 2) / ((n5 + 1) / 5), 2),
            "top": sorted(items, key=lambda i: -i["t"])[:4]}


def early_warning():
    wiki, news, mystery, errs = {}, {}, [], []

    def w(d):
        try:
            return d[0], stale_ok("ewwiki:" + d[1], 6 * 3600, lambda: _wiki_views(d[1]))[0]
        except Exception as e:  # noqa: BLE001
            errs.append(f"wiki {d[0]}: {type(e).__name__}")
            return d[0], None

    def n(d):
        try:
            return d[0], stale_ok("ewnews:" + d[0], 3 * 3600, lambda: _news_surge(d[2]))[0]
        except Exception as e:  # noqa: BLE001
            errs.append(f"news {d[0]}: {type(e).__name__}")
            return d[0], None

    def m(x):
        try:
            return [{**i, "lang": x[0]} for i in stale_ok("ewmys:" + x[0], 2 * 3600, lambda: _gnews(x[2], x[1]))[0]]
        except Exception as e:  # noqa: BLE001
            errs.append(f"mystery {x[0]}: {type(e).__name__}")
            return []
    with ThreadPoolExecutor(5) as pool:
        wf = [pool.submit(w, d) for d in EW_DISEASES]
        nf = [pool.submit(n, d) for d in EW_DISEASES]
        mf = [pool.submit(m, x) for x in EW_MYSTERY]
        wiki = dict(f.result() for f in wf)
        news = dict(f.result() for f in nf)
        for f in mf:
            mystery += f.result()
    seen, myst = set(), []
    junk = re.compile(r"baba vanga|nostradamus|predict|horoscope|astrolog|prophec|zodiac", re.I)
    for i in sorted(mystery, key=lambda i: -i["t"]):
        k = i["title"].lower()[:70]
        if k not in seen and not junk.search(i["title"]):
            seen.add(k)
            myst.append(i)
    return {"generated": time.time(), "diseases": [{"key": k, "article": a, "term": t, "wiki": wiki.get(k), "news": news.get(k)} for k, a, t in EW_DISEASES],
            "mystery": myst[:60], "errors": errs[:10],
            "sources": "Wikipedia pageviews (Wikimedia REST API) · Google News RSS (en, fr, es, pt)"}


_ew = {"data": None, "t": 0, "busy": False}


def early_warning_cached():
    """First build takes ~1 min (about 60 polite requests), so build in the background and serve the last result."""
    if not _ew["busy"] and time.time() - _ew["t"] > 1800:
        _ew["busy"] = True

        def run():
            try:
                _ew["data"], _ew["t"] = early_warning(), time.time()
            finally:
                _ew["busy"] = False
        threading.Thread(target=run, daemon=True).start()
    return _ew["data"] or {"pending": True}


def route_network():
    """Airports and scheduled airport-to-airport routes from OpenFlights (open data, ODbL). The route list is a
    2014 snapshot, so it is used only as a structural map of which places connect, not as today's schedule."""
    if NET_FILE.exists() and time.time() - NET_FILE.stat().st_mtime < 30 * 86400:
        try:
            return json.loads(NET_FILE.read_text())
        except ValueError:
            pass
    base = "https://raw.githubusercontent.com/jpatokal/openflights/master/data/"
    aps = {}
    for row in csv.reader(io.StringIO(http_get(base + "airports.dat", timeout=60, plain=True))):
        try:
            code = row[4] if row[4] not in ("\\N", "") else row[5]
            aps[row[0]] = [code, row[1], row[2], row[3], round(float(row[6]), 3), round(float(row[7]), 3)]
        except (IndexError, ValueError):
            continue
    pairs = {}
    for row in csv.reader(io.StringIO(http_get(base + "routes.dat", timeout=60, plain=True))):
        try:
            a, b = row[3], row[5]
        except IndexError:
            continue
        if a in aps and b in aps and a != b:
            pairs[(a, b)] = pairs.get((a, b), 0) + 1
    used = sorted({x for p in pairs for x in p})
    idx = {k: i for i, k in enumerate(used)}
    out = {"source": "OpenFlights airports + routes (open data, ODbL; route list is a 2014 snapshot)",
           "fields": ["code", "name", "city", "country", "lat", "lng"], "airports": [aps[k] for k in used],
           "routes": [[idx[a], idx[b], n] for (a, b), n in pairs.items()]}
    try:
        NET_FILE.write_text(json.dumps(out, separators=(",", ":")))
    except OSError:
        pass
    return out


def _route_one(cs):
    r = _adsbdb("callsign/" + urllib.parse.quote(cs))
    fr = r.get("flightroute") if isinstance(r, dict) else None
    if not fr:
        return None
    apt = lambda a: a and a.get("latitude") is not None and {"code": a.get("iata_code") or a.get("icao_code"), "city": a.get("municipality"),
                                                             "country": a.get("country_name"), "lat": a.get("latitude"), "lng": a.get("longitude")}
    o, d = apt(fr.get("origin")), apt(fr.get("destination"))
    return {"o": o, "d": d, "airline": (fr.get("airline") or {}).get("name")} if o and d else None


def flight_routes(callsigns):
    """Scheduled origin/destination for many callsigns at once (adsbdb), each cached a day; failures are not cached."""
    def one(cs):
        try:
            return cs, stale_ok("rt:" + cs, 24 * 3600, lambda: _route_one(cs))[0]
        except Exception:  # noqa: BLE001
            return cs, None
    with ThreadPoolExecutor(6) as ex:
        return dict(ex.map(one, callsigns))


def flight_info(icao, callsign):
    """Scheduled route for a flight number and details (type, registration, photo) for an airframe, from adsbdb."""
    out = {"route": None, "aircraft": None}
    if callsign:
        r = _adsbdb("callsign/" + urllib.parse.quote(callsign))
        fr = r.get("flightroute") if isinstance(r, dict) else None
        if fr:
            apt = lambda a: a and {"name": a.get("name"), "city": a.get("municipality"), "iata": a.get("iata_code"), "icao": a.get("icao_code"),
                                   "country": a.get("country_name"), "lat": a.get("latitude"), "lng": a.get("longitude")}
            out["route"] = {"flight": fr.get("callsign_iata") or fr.get("callsign"), "airline": (fr.get("airline") or {}).get("name"),
                            "airline_country": (fr.get("airline") or {}).get("country"), "origin": apt(fr.get("origin")), "destination": apt(fr.get("destination"))}
    if icao:
        r = _adsbdb("aircraft/" + urllib.parse.quote(icao))
        ac = r.get("aircraft") if isinstance(r, dict) else None
        if ac:
            out["aircraft"] = {"type": ac.get("type"), "icao_type": ac.get("icao_type"), "manufacturer": ac.get("manufacturer"),
                               "registration": ac.get("registration"), "owner": ac.get("registered_owner"),
                               "owner_country": ac.get("registered_owner_country_name"), "photo": ac.get("url_photo"), "thumb": ac.get("url_photo_thumbnail")}
    return out


SAT_GROUPS = [("stations", "SPACE STATIONS"), ("weather", "WEATHER"), ("resource", "EARTH OBSERVATION")]


SAT_FILE = Path(__file__).with_name("sats_cache.json")


def _celestrak(group):
    # CelesTrak updates every ~2h and its server is intermittently returning 500s: retry a few times.
    last = None
    for attempt in range(5):
        try:
            return http_get(f"https://celestrak.org/NORAD/elements/gp.php?GROUP={group}&FORMAT=tle", timeout=30, plain=True)
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise last


def satellites():
    # Keep a copy on disk so restarts don't re-download (CelesTrak asks for at most one fetch per ~2h).
    try:
        disk = json.loads(SAT_FILE.read_text())
    except (OSError, ValueError):
        disk = None
    if disk and time.time() - disk["fetched"] < 6 * 3600:
        return disk["satellites"]
    if disk and not _sat_bg.get("busy"):
        # Orbits stay usable for days: answer now with the saved copy and refresh in the background.
        _sat_bg["busy"] = True

        def bg():
            try:
                _fetch_sats()
            except Exception:  # noqa: BLE001
                pass
            finally:
                _sat_bg["busy"] = False
        threading.Thread(target=bg, daemon=True).start()
        return disk["satellites"]
    if disk:
        return disk["satellites"]
    return _fetch_sats()


_sat_bg = {}


def _fetch_sats():
    try:
        sats = []
        for group, label in SAT_GROUPS:
            lines = [l.rstrip() for l in _celestrak(group).splitlines() if l.strip()]
            for i in range(0, len(lines) - 2, 3):
                if lines[i + 1].startswith("1 ") and lines[i + 2].startswith("2 "):
                    sats.append({"name": lines[i].strip(), "group": label, "l1": lines[i + 1], "l2": lines[i + 2]})
    except Exception:
        raise
    SAT_FILE.write_text(json.dumps({"fetched": time.time(), "satellites": sats}))
    return sats


DT = "https://meri.digitraffic.fi/api/ais/v1/"


def _vessel_meta():
    # Names and ship types change rarely: one call covers every vessel seen in the past week.
    since = int((time.time() - 7 * 86400) * 1000)
    return {v["mmsi"]: v for v in json.loads(http_get(f"{DT}vessels?from={since}", timeout=40, plain=True))}


# Digitraffic serves only each ship's latest position, so keep recent positions ourselves to draw wakes/trails.
_TRAILS = {}
_trail_lock = threading.Lock()


def _remember_trails(rows):
    cutoff = time.time() * 1000 - 6 * 3600 * 1000
    with _trail_lock:
        for r in rows:
            mmsi, lat, lng, t = r[0], r[3], r[4], r[10] or time.time() * 1000
            tr = _TRAILS.setdefault(mmsi, [])
            if not tr or (abs(tr[-1][0] - lat) + abs(tr[-1][1] - lng) > 0.0005 and t > tr[-1][2]):
                tr.append((lat, lng, t))
            while tr and tr[0][2] < cutoff:
                tr.pop(0)
            if len(tr) > 400:
                del tr[:-400]


def ship_info(mmsi):
    v = json.loads(http_get(f"{DT}vessels/{mmsi}", timeout=20, plain=True))
    eta = v.get("eta")
    eta_txt = None
    if eta:  # AIS packs ETA as month<<16 | day<<11 | hour<<6 | minute (UTC)
        mo, dy, hr, mi = eta >> 16 & 15, eta >> 11 & 31, eta >> 6 & 31, eta & 63
        if 1 <= mo <= 12 and 1 <= dy <= 31 and hr < 24 and mi < 60:
            eta_txt = f"{dy:02d} {['JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'][mo-1]} {hr:02d}:{mi:02d} UTC"
    a, b_, c, d = (v.get(k) or 0 for k in ("referencePointA", "referencePointB", "referencePointC", "referencePointD"))
    with _trail_lock:
        trail = [[la, lo, t] for la, lo, t in _TRAILS.get(mmsi, [])]
    return {"name": (v.get("name") or "").strip(), "call_sign": v.get("callSign"), "imo": v.get("imo") or None, "destination": (v.get("destination") or "").strip(),
            "eta": eta_txt, "draught_m": (v.get("draught") or 0) / 10 or None, "length_m": (a + b_) or None, "beam_m": (c + d) or None, "trail": trail}


# ---- worldwide ships: AISStream.io live websocket (free key the user gets at aisstream.io) ----
AIS_KEY_FILE = Path(__file__).with_name("aisstream_key.txt")
_AIS, _ais_lock, _ais_state = {}, threading.Lock(), {"status": "no key", "msgs": 0, "since": None}


def ais_key():
    k = os.environ.get("AISSTREAM_API_KEY") or (AIS_KEY_FILE.read_text().strip() if AIS_KEY_FILE.exists() else "")
    return k or None


def _ais_loop():
    import websocket  # websocket-client
    while True:
        key = ais_key()
        if not key:
            _ais_state["status"] = "no key"
            time.sleep(5)
            continue
        try:
            _ais_state["status"] = "connecting"
            ws = websocket.create_connection("wss://stream.aisstream.io/v0/stream", timeout=60)
            ws.send(json.dumps({"APIKey": key, "BoundingBoxes": [[[-90, -180], [90, 180]]],
                                "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport", "ShipStaticData"]}))
            _ais_state.update(status="live", since=time.time())
            while ais_key() == key:
                m = json.loads(ws.recv())
                if "error" in m:
                    _ais_state["status"] = "error: " + str(m["error"])[:80]
                    time.sleep(60)
                    break
                md, typ = m.get("MetaData") or {}, m.get("MessageType")
                mmsi = md.get("MMSI")
                if not mmsi:
                    continue
                _ais_state["msgs"] += 1
                body = (m.get("Message") or {}).get(typ) or {}
                with _ais_lock:
                    r = _AIS.setdefault(mmsi, {"name": "", "type": 0, "dest": ""})
                    if md.get("ShipName", "").strip():
                        r["name"] = md["ShipName"].strip()
                    if typ == "ShipStaticData":
                        r["type"] = body.get("Type") or r["type"]
                        r["dest"] = (body.get("Destination") or "").strip() or r["dest"]
                    else:
                        r.update(lat=md.get("latitude"), lng=md.get("longitude"), sog=body.get("Sog") or 0, cog=body.get("Cog") or 0,
                                 hd=body.get("TrueHeading"), nav=body.get("NavigationalStatus"), t=time.time() * 1000)
            ws.close()
        except Exception as e:  # noqa: BLE001 - network drop: reconnect
            _ais_state["status"] = f"reconnecting ({type(e).__name__})"
            time.sleep(10)


threading.Thread(target=_ais_loop, daemon=True).start()


def ais_ships():
    cut = time.time() * 1000 - 30 * 60 * 1000
    out = []
    with _ais_lock:
        for k in [k for k, r in _AIS.items() if r.get("t", 0) < cut - 3 * 3600 * 1000]:
            del _AIS[k]
        for mmsi, r in _AIS.items():
            if r.get("t", 0) < cut or r.get("lat") is None or abs(r["lat"]) > 90:
                continue
            hd = r.get("hd")
            out.append([mmsi, r["name"], r["type"], round(r["lat"], 4), round(r["lng"], 4), round(r["sog"], 1), round(r["cog"]),
                        hd if hd is not None and hd < 360 else round(r["cog"]), r.get("nav"), r["dest"], r["t"]])
    return out


def ships():
    # Fintraffic Digitraffic: open AIS for the Baltic Sea / Gulf of Finland, no key.
    since = int((time.time() - 2 * 3600) * 1000)
    try:
        d = json.loads(http_get(f"{DT}locations?from={since}", timeout=40, plain=True))
        meta, _ = stale_ok("ship_meta", 3600, _vessel_meta)
    except Exception:  # noqa: BLE001 - Baltic feed down: still serve worldwide ships if we have them
        if not ais_ships():
            raise
        d, meta = {}, {}
    out = []
    for f in d.get("features", []):
        p, (lng, lat) = f["properties"], f["geometry"]["coordinates"]
        m = meta.get(f["mmsi"], {})
        hd = p.get("heading")
        out.append([f["mmsi"], (m.get("name") or "").strip(), m.get("shipType") or 0, round(lat, 4), round(lng, 4),
                    p.get("sog") or 0, round(p.get("cog") or 0), hd if hd is not None and hd < 360 else round(p.get("cog") or 0),
                    p.get("navStat"), (m.get("destination") or "").strip(), p.get("timestampExternal")])
    seen = {r[0] for r in out}
    out += [r for r in ais_ships() if r[0] not in seen]
    _remember_trails(out)
    glob = _ais_state["status"] == "live"
    return {"updated": d.get("dataUpdatedTime"), "coverage": "Worldwide (AISStream.io, coastal receivers) + Baltic (Digitraffic)" if glob else "Baltic Sea (Finland, Estonia, Gulf of Bothnia)",
            "global": {"status": _ais_state["status"], "messages": _ais_state["msgs"]},
            "fields": ["mmsi", "name", "type", "lat", "lng", "sog_kn", "cog", "heading", "nav_status", "destination", "t_ms"], "ships": out}


# ---- public traffic cameras: official, openly published government feeds only ----
def _cams_tfl():
    out = []
    for c in json.loads(http_get("https://api.tfl.gov.uk/Place/Type/JamCam", timeout=30, plain=True)):
        p = {x["key"]: x["value"] for x in c.get("additionalProperties", [])}
        if p.get("available") == "true" and p.get("imageUrl"):
            out.append(["tfl:" + c["id"], "TfL London", c["commonName"], c["lat"], c["lon"], p["imageUrl"], p.get("videoUrl")])
    return out


def _cams_hk():
    root = ET.fromstring(http_get("https://static.data.gov.hk/td/traffic-snapshot-images/code/Traffic_Camera_Locations_En.xml", timeout=30, plain=True))
    return [["hk:" + i.findtext("key"), "HK Transport Dept", i.findtext("description"), float(i.findtext("latitude")),
             float(i.findtext("longitude")), i.findtext("url"), None] for i in root.iter("image")]


def _cams_fi():
    out = []
    for f in json.loads(http_get("https://tie.digitraffic.fi/api/weathercam/v1/stations", timeout=30, plain=True))["features"]:
        p, (lng, lat) = f["properties"], f["geometry"]["coordinates"][:2]
        pre = [x["id"] for x in p.get("presets") or [] if x.get("inCollection")]
        if pre and p.get("collectionStatus") == "GATHERING":
            out.append(["fi:" + p["id"], "Fintraffic", (p.get("names") or {}).get("en") or p["name"], lat, lng,
                        f"https://weathercam.digitraffic.fi/{pre[0]}.jpg", None])
    return out


def _cams_sg():
    d = json.loads(http_get("https://api.data.gov.sg/v1/transport/traffic-images", timeout=20, plain=True))
    return [["sg:" + c["camera_id"], "Singapore LTA", "Expressway camera " + c["camera_id"], c["location"]["latitude"],
             c["location"]["longitude"], c["image"], None] for it in d.get("items", []) for c in it.get("cameras", [])]


# Platforms used by many US states, Canadian provinces and South Africa ("511" sites).
# (host, label, region)
SITES_511 = [
    ("511ga.org", "Georgia 511", "North America"), ("www.511pa.com", "511PA Pennsylvania", "North America"),
    ("511on.ca", "Ontario 511", "North America"), ("www.nvroads.com", "Nevada DOT", "North America"),
    ("az511.gov", "Arizona 511", "North America"), ("511.idaho.gov", "Idaho 511", "North America"),
    ("newengland511.org", "New England 511", "North America"), ("511.alberta.ca", "Alberta 511", "North America"),
    ("www.511la.org", "Louisiana 511", "North America"), ("ctroads.org", "CTroads Connecticut", "North America"),
    ("511.alaska.gov", "Alaska 511", "North America"), ("www.i-traffic.co.za", "SANRAL i-traffic", "Africa"),
    ("fl511.com", "FL511 Florida", "North America"), ("hotline.gov.sk.ca", "Saskatchewan Highway Hotline", "North America"),
    ("511.gnb.ca", "New Brunswick 511", "North America"), ("511.novascotia.ca", "Nova Scotia 511", "North America"),
    ("www.511nl.ca", "Newfoundland & Labrador 511", "North America"), ("511yukon.ca", "Yukon 511", "North America"),
    ("511.gov.pe.ca", "PEI 511", "North America"),
]


def http_post(url, body, headers, timeout=60):
    req = urllib.request.Request(url, data=body.encode(), headers={"User-Agent": "Mozilla/5.0 GodsEye-health-map", **headers})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return _body(r)


def _body(r):
    b = r.read()
    if r.headers.get("Content-Encoding") == "gzip" or b[:2] == b"\x1f\x8b":  # some sites gzip even when not asked
        b = gzip.decompress(b)
    return b.decode("utf-8", "replace")


def _retry(fn, tries=3):
    for i in range(tries):
        try:
            return fn()
        except Exception:  # noqa: BLE001
            if i == tries - 1:
                raise
            time.sleep(2 * (i + 1))


def _get511(host, path, timeout=60):
    req = urllib.request.Request(f"https://{host}{path}", headers={"User-Agent": "Mozilla/5.0 GodsEye-health-map", "Referer": f"https://{host}/", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return _body(r)


def _cams_511(host, label, region):
    key = host.split(".")[-2] if host.count(".") > 1 else host.split(".")[0]
    try:  # newer sites: a paged list with names and one entry per camera view
        rows, start, total = [], 0, None
        while total is None or start < total:
            d = _retry(lambda: json.loads(http_post(f"https://{host}/List/GetData/Cameras", f"draw=1&start={start}&length=100",
                                                    {"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json", "Referer": f"https://{host}/"})))
            total = d.get("recordsTotal") or 0
            if not d.get("data"):
                break
            rows += d["data"]
            start += 100
        out = []
        for r in rows:
            m = re.search(r"POINT\s*\(\s*(-?[\d.]+)\s+(-?[\d.]+)", ((r.get("latLng") or {}).get("geography") or {}).get("wellKnownText") or "")
            if not m:
                continue
            place = r.get("location") or r.get("roadway") or f"Camera {r.get('id')}"
            for im in r.get("images") or []:
                if im.get("imageUrl") and not (im.get("disabled") or im.get("blocked")):
                    view = im.get("description") or ""
                    # live video only where the agency publishes it openly (no login/token on their side)
                    vid = im.get("videoUrl") if (im.get("videoUrl") and not im.get("isVideoAuthRequired") and not im.get("videoDisabled")
                                                 and "mpegurl" in (im.get("videoType") or "").lower()) else None
                    out.append([f"{key}:{im['id']}", label, view if view and place in view else (f"{place} — {view}" if view else place),
                                float(m.group(2)), float(m.group(1)), urllib.parse.urljoin(f"https://{host}/", im["imageUrl"]), vid, region])
        if out:
            return out
    except Exception:  # noqa: BLE001 - older sites have no list endpoint; use the map icons below
        pass
    d = json.loads(_get511(host, "/map/mapIcons/Cameras"))
    items = d.get("item2", []) if isinstance(d, dict) else d
    return [[f"{key}:{i['itemId']}", label, None, i["location"][0], i["location"][1], f"https://{host}/map/Cctv/{i['itemId']}", None, region]
            for i in items if isinstance(i.get("location"), list)]


def _cams_tfl():
    out = []
    for c in json.loads(http_get("https://api.tfl.gov.uk/Place/Type/JamCam", timeout=30, plain=True)):
        p = {x["key"]: x["value"] for x in c.get("additionalProperties", [])}
        if p.get("available") == "true" and p.get("imageUrl"):
            out.append(["tfl:" + c["id"], "TfL London", c["commonName"], c["lat"], c["lon"], p["imageUrl"], p.get("videoUrl"), "Europe"])
    return out


def _cams_hk():
    root = ET.fromstring(http_get("https://static.data.gov.hk/td/traffic-snapshot-images/code/Traffic_Camera_Locations_En.xml", timeout=30, plain=True))
    return [["hk:" + i.findtext("key"), "HK Transport Dept", i.findtext("description"), float(i.findtext("latitude")),
             float(i.findtext("longitude")), i.findtext("url"), None, "Asia"] for i in root.iter("image")]


def _cams_fi():
    out = []
    for f in json.loads(http_get("https://tie.digitraffic.fi/api/weathercam/v1/stations", timeout=30, plain=True))["features"]:
        p, (lng, lat) = f["properties"], f["geometry"]["coordinates"][:2]
        pre = [x["id"] for x in p.get("presets") or [] if x.get("inCollection")]
        if pre and p.get("collectionStatus") == "GATHERING":
            out.append(["fi:" + p["id"], "Fintraffic", (p.get("names") or {}).get("en") or p["name"], lat, lng,
                        f"https://weathercam.digitraffic.fi/{pre[0]}.jpg", None, "Europe"])
    return out


def _cams_sg():
    d = json.loads(http_get("https://api.data.gov.sg/v1/transport/traffic-images", timeout=20, plain=True))
    return [["sg:" + c["camera_id"], "Singapore LTA", "Expressway camera " + c["camera_id"], c["location"]["latitude"],
             c["location"]["longitude"], c["image"], None, "Asia"] for it in d.get("items", []) for c in it.get("cameras", [])]


def _cams_no():
    d = json.loads(http_get("https://ogckart-sn1.atlas.vegvesen.no/ogc/features/v1/collections/datex_3_1:CctvSimple/items?limit=3000&f=json", timeout=60, plain=True))
    out = []
    for f in d.get("features", []):
        p, (lng, lat) = f["properties"], f["geometry"]["coordinates"][:2]
        if p.get("stillImageUrl"):
            name = p.get("description") or p["cameraId"]
            if p.get("orientationDescription"):
                name += " — towards " + p["orientationDescription"]
            out.append(["no:" + p["cameraId"], "Statens vegvesen", name, lat, lng, p["stillImageUrl"], None, "Europe"])
    return out


def _cams_is():
    d = json.loads(http_get("https://gagnaveita.vegagerdin.is/api/vefmyndavelar2014_1", timeout=40, plain=True))
    return [[f"is:{c['Maelist_nr']}:{i}", "Vegagerðin Iceland", f"{c.get('Myndavel')} — {c.get('Skyring') or ''}".strip(" —"),
             c["Breidd"], c["Lengd"], c["Slod"], None, "Europe"] for i, c in enumerate(d) if c.get("Slod") and c.get("Breidd")]


def _cams_nsw():
    d = json.loads(http_get("https://www.livetraffic.com/datajson/all-feeds-web.json", timeout=40, plain=True))
    return [["nsw:" + x["id"], "Live Traffic NSW", x["properties"].get("title"), x["geometry"]["coordinates"][1], x["geometry"]["coordinates"][0],
             x["properties"]["href"], None, "Oceania"] for x in d if x.get("eventType") == "liveCams" and x.get("properties", {}).get("href")]


def _cams_de():
    d = json.loads(http_get("https://tmc.deldot.gov/json/videocamera.json", timeout=40, plain=True))
    return [["de:" + c["id"], "DelDOT Delaware", c["title"], c["lat"], c["lon"], None, (c.get("urls") or {}).get("m3u8s"), "North America"]
            for c in d.get("videoCameras", []) if c.get("enabled") and (c.get("urls") or {}).get("m3u8s")]


def _cams_bc():
    d = json.loads(http_get("https://www.drivebc.ca/api/webcams/", timeout=60, plain=True))
    out = []
    for c in d:
        if c.get("is_on") and c.get("should_appear") and (c.get("location") or {}).get("coordinates"):
            lng, lat = c["location"]["coordinates"][:2]
            name = c.get("name_override") or c.get("name") or f"Camera {c['id']}"
            cap = c.get("caption_override") or c.get("caption") or ""
            out.append([f"bc:{c['id']}", "DriveBC British Columbia", f"{name} — {cap}" if cap else name, lat, lng,
                        f"https://www.drivebc.ca/images/{c['id']}.jpg", None, "North America"])
    return out


def _cams_ia():
    d = json.loads(http_get("https://services.arcgis.com/8lRhdTsQyJpO52F1/arcgis/rest/services/Traffic_Cameras_View/FeatureServer/0/query"
                            "?where=1%3D1&outFields=*&outSR=4326&f=json&resultRecordCount=4000", timeout=60, plain=True))
    out = []
    for f in d.get("features", []):
        a = f["attributes"]
        vid = a.get("VideoURL") if (a.get("VideoURL") or "").endswith(".m3u8") else None
        if a.get("latitude") and (a.get("ImageURL") or vid):
            out.append([f"ia:{a.get('COMMON_ID') or a.get('device_id')}", "Iowa DOT", a.get("Desc_") or a.get("ImageName"), a["latitude"], a["longitude"],
                        a.get("ImageURL") or None, vid, "North America"])
    return out


def _cams_es():
    x = http_get("https://nap.dgt.es/datex2/v3/dgt/DevicePublication/camaras_datex2_v36.xml", timeout=90, plain=True)
    out = []
    for m in re.finditer(r'<ns2:device [^>]*id="(\d+)".*?</ns2:device>', x, re.S):
        b = m.group(0)
        if "<ns2:typeOfDevice>camera" not in b:
            continue
        la, lo, url = re.search(r"<loc:latitude>([^<]+)", b), re.search(r"<loc:longitude>([^<]+)", b), re.search(r"<fse:deviceUrl>([^<]+)", b)
        if not (la and lo and url):
            continue
        road = re.search(r"<loc:roadName>([^<]+)", b)
        dest = re.search(r"<loc:roadDestination>([^<]+)", b)
        km_ = re.search(r"<lse:kilometerPoint>([^<]+)", b)
        prov = re.search(r"<lse:province>([^<]+)", b)
        name = " ".join(filter(None, [road and road.group(1), km_ and f"km {km_.group(1)}", dest and f"→ {dest.group(1).title()}"])) or f"Camera {m.group(1)}"
        if prov:
            name += f" ({prov.group(1).title()})"
        out.append([f"es:{m.group(1)}", "DGT Spain", name, float(la.group(1)), float(lo.group(1)), url.group(1), None, "Europe"])
    return out


def _cams_oh():
    out = []
    for site in json.loads(http_get("https://api.ohgo.com/roadmarkers/cameras", timeout=60, plain=True)):
        for i, c in enumerate(site.get("Cameras") or []):
            img = c.get("LargeURL") or c.get("SmallURL")
            if img and site.get("Latitude"):
                view = c.get("Direction") or ""
                out.append([f"oh:{site['Id']}:{i}", "OHGO Ohio", site.get("Description") or site.get("Location") + (f" — {view}" if view and view != "View" else ""),
                            site["Latitude"], site["Longitude"], img, None, "North America"])
    return out


def _cams_or():
    d = json.loads(http_get("https://tripcheck.com/Scripts/map/data/cctvinventory.js", timeout=60, plain=True))
    return [[f"or:{a['cameraId']}:{a['publishedImageId']}", "ODOT TripCheck Oregon", (a.get("title") or "").strip(), a["latitude"], a["longitude"],
             "https://tripcheck.com/RoadCams/cams/" + urllib.parse.quote(a["filename"]), None, "North America"]
            for a in (f["attributes"] for f in d.get("features", [])) if a.get("filename") and a.get("latitude")]


def _cams_ott():
    d = json.loads(http_get("https://traffic.ottawa.ca/service/camera", timeout=40, plain=True))
    return [[f"ott:{c['id']}", "City of Ottawa", c.get("name"), c["latitude"], c["longitude"], f"https://traffic.ottawa.ca/map/camera?id={c['id']}", None, "North America"]
            for c in d.get("cameras", []) if c.get("latitude")]


def _cams_ca():
    from concurrent.futures import ThreadPoolExecutor

    def district(n):
        try:
            d = json.loads(http_get(f"https://cwwp2.dot.ca.gov/data/d{n}/cctv/cctvStatusD{n:02d}.json", timeout=120, plain=True))
        except Exception:  # noqa: BLE001 - one slow district shouldn't drop the rest
            return []
        out = []
        for x in d.get("data", []):
            c = x["cctv"]
            loc, img = c["location"], c.get("imageData") or {}
            url = (img.get("static") or {}).get("currentImageURL")
            if c.get("inService") == "true" and url and loc.get("latitude"):
                out.append([f"ca:{n}:{c.get('index')}", "Caltrans", f"{loc.get('locationName')} ({loc.get('nearbyPlace')})",
                            float(loc["latitude"]), float(loc["longitude"]), url, img.get("streamingVideoURL") or None, "North America"])
        return out

    with ThreadPoolExecutor(6) as pool:
        res = [c for part in pool.map(district, range(1, 13)) for c in part]
    if not res:
        raise RuntimeError("no Caltrans district answered")
    return res


# ---------- outbreak alerts from public-health agencies (RSS / official pages) ----------
DISEASE_RE = re.compile(r"(?i)ebola|marburg|cholera|lassa|measles|mpox|monkeypox|polio|diphtheria|meningitis|yellow fever|dengue|chikungunya|"
                        r"zika|malaria|influenza|avian|bird flu|h5n1|anthrax|plague|rabies|hantavirus|nipah|covid|mers|sars|typhoid|"
                        r"salmonella|listeria|outbreak|epidemic|virus|fever|pertussis|rubella|hepatitis|tuberculosis|oropouche|west nile|shamonda")
OUTBREAK_FEEDS = [  # (source label, RSS url, keep only disease items?)
    ("CDC Travel Notices", "https://wwwnc.cdc.gov/travel/rss/notices.xml", False),
    ("ECDC", "https://www.ecdc.europa.eu/en/taxonomy/term/1307/feed", True),
    ("Africa CDC", "https://africacdc.org/feed/", True),
    ("Outbreak News Today", "https://outbreaknewstoday.com/feed/", True),
]


def _rss_items(label, url, filt):
    from email.utils import parsedate_to_datetime
    root = ET.fromstring(_retry(lambda: http_get(url, timeout=30, plain=True)).encode())
    out = []
    for it in root.iter("item"):
        title = re.sub(r"\s+", " ", it.findtext("title") or "").strip()
        if not title or (filt and not DISEASE_RE.search(title)):
            continue
        try:
            t = int(parsedate_to_datetime(it.findtext("pubDate")).timestamp() * 1000)
        except Exception:  # noqa: BLE001
            t = None
        link = (it.findtext("link") or "").split("?utm_")[0]
        lvl = re.match(r"Level (\d)", title)
        out.append({"source": label, "title": re.sub(r"^Level \d - ", "", title), "url": link, "t": t,
                    "level": int(lvl.group(1)) if lvl else None})
    return out


def _ncdc_items():
    """Nigeria CDC: the newest situation report for each disease it tracks."""
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime
    base = "https://ncdc.gov.ng"
    home = _retry(lambda: http_get(base + "/diseases/sitreps", timeout=30, plain=True))
    cats = sorted(set(re.findall(r'href="(/diseases/sitreps/\?cat=\d+&name=[^"]+)"', home)))

    def latest(path):
        try:
            page = _retry(lambda: http_get(base + urllib.parse.quote(path, safe="/?=&"), timeout=30, plain=True), 2)
        except Exception:  # noqa: BLE001
            return None
        m = re.search(r"<td>\s*1\s*</td>\s*<td>(.*?)</td>\s*<!--<td>(.*?)</td>-->.*?href=\"([^\"]+\.pdf)\"", page, re.S)
        if not m:
            return None
        try:
            t = int(datetime.strptime(m.group(2).strip(), "%d %B %Y").timestamp() * 1000)
        except ValueError:
            t = None
        return {"source": "NCDC Nigeria", "title": re.sub(r"\s+", " ", m.group(1)).strip(), "url": base + m.group(3), "t": t,
                "level": None, "country": "Nigeria"}

    with ThreadPoolExecutor(6) as pool:
        return [x for x in pool.map(latest, cats) if x]


def outbreak_feeds():
    from concurrent.futures import ThreadPoolExecutor
    jobs = {lbl: (lambda l=lbl, u=url, f=filt: _rss_items(l, u, f)) for lbl, url, filt in OUTBREAK_FEEDS}
    jobs["NCDC Nigeria"] = _ncdc_items
    items, sources = [], {}

    def run(name):
        try:
            got, err = stale_ok("ofeed:" + name, 3 * 3600 if name == "NCDC Nigeria" else 1800, jobs[name])
            return name, got, err
        except Exception as e:  # noqa: BLE001
            return name, [], f"{type(e).__name__}: {e}"[:120]

    with ThreadPoolExecutor(len(jobs)) as pool:
        for name, got, err in pool.map(run, jobs):
            items += got
            sources[name] = {"count": len(got), "error": err}
    items.sort(key=lambda x: x.get("t") or 0, reverse=True)
    return {"items": items, "sources": sources}


# ---------- hospitals, clinics, pharmacies, blood banks (OpenStreetMap via Overpass) ----------
OVERPASS = ["https://overpass-api.de/api/interpreter", "https://overpass.kumi.systems/api/interpreter"]


def facilities(lat, lng, radius_km=25):
    r = int(min(radius_km, 40) * 1000)
    q = "[out:json][timeout:80];(" + "".join(f"nwr[{t}](around:{r},{lat},{lng});" for t in (
        "amenity=hospital", "amenity=clinic", "amenity=doctors", "amenity=pharmacy", "healthcare=blood_donation",
        "healthcare=blood_bank", "healthcare=laboratory")) + ");out center tags qt 3000;"
    last = None
    for ep in OVERPASS + OVERPASS[:1]:  # main server, mirror, then main again
        try:
            d = json.loads(http_post(ep, "data=" + urllib.parse.quote(q), {"Content-Type": "application/x-www-form-urlencoded", "Accept": "*/*",
                                                                          "User-Agent": "GodsEye-health-map/1.0"}, timeout=100))
            break
        except Exception as e:  # noqa: BLE001 - busy or down: try the next one
            last = e
            time.sleep(2)
    else:
        raise RuntimeError(f"OpenStreetMap search unavailable: {last}")
    out, seen = [], set()
    for e in d.get("elements", []):
        t = e.get("tags", {})
        la, lo = (e.get("lat"), e.get("lon")) if "lat" in e else ((e.get("center") or {}).get("lat"), (e.get("center") or {}).get("lon"))
        if la is None:
            continue
        a, h = t.get("amenity", ""), t.get("healthcare", "")
        kind = ("BLOOD BANK" if h in ("blood_donation", "blood_bank") or t.get("healthcare:speciality") == "blood_bank" else
                "HOSPITAL" if "hospital" in (a, h) else "PHARMACY" if a == "pharmacy" else "LAB" if h == "laboratory" else "CLINIC")
        name = t.get("name") or t.get("name:en") or t.get("operator") or ""
        key = (kind, name.lower(), round(la, 3), round(lo, 3))
        if key in seen:
            continue
        seen.add(key)
        dk = 6371 * 2 * math.asin(math.sqrt(math.sin(math.radians(la - lat) / 2) ** 2 + math.cos(math.radians(lat)) * math.cos(math.radians(la)) * math.sin(math.radians(lo - lng) / 2) ** 2))
        out.append({"kind": kind, "name": name or f"Unnamed {kind.lower()}", "lat": la, "lng": lo, "km": round(dk, 2),
                    "emergency": t.get("emergency") == "yes", "phone": t.get("phone") or t.get("contact:phone") or "",
                    "hours": t.get("opening_hours") or "", "beds": t.get("beds") or "", "operator": t.get("operator:type") or "",
                    "url": f"https://www.openstreetmap.org/{e['type']}/{e['id']}"})
    out.sort(key=lambda x: x["km"])
    return out


# ---------- disasters (GDACS), active fires (NASA FIRMS), country health statistics (World Bank) ----------
def disasters():
    x = _retry(lambda: http_get("https://www.gdacs.org/xml/rss.xml", timeout=60, plain=True))
    out = []
    for it in re.findall(r"<item>(.*?)</item>", x, re.S):
        f = lambda tag: (re.search(rf"<{tag}>(.*?)</{tag.split()[0]}>", it, re.S) or [None, ""])[1].strip()
        la, lo = f("geo:lat"), f("geo:long")
        if not la:
            continue
        try:
            t = int(parsedate_to_datetime(f("gdacs:fromdate") or f("pubDate")).timestamp() * 1000)
        except Exception:  # noqa: BLE001
            t = None
        pop = re.search(r'<gdacs:population[^>]*value="([\d.]+)"', it)
        sev = re.search(r'<gdacs:severity[^>]*>([^<]*)<', it)
        out.append({"type": f("gdacs:eventtype"), "alert": f("gdacs:alertlevel"), "title": re.sub(r"\s+", " ", f("title")),
                    "lat": float(la), "lng": float(lo), "t": t, "country": f("gdacs:country"), "current": f("gdacs:iscurrent") == "true",
                    "population": int(float(pop.group(1))) if pop else None, "severity": sev.group(1).strip() if sev else "",
                    "url": f("link").replace("&amp;", "&")})
    return out


def fires():
    """NASA FIRMS VIIRS (NOAA-20) detections from the last 24 h, grouped into 0.25° cells: [lat, lng, detections, max FRP MW]."""
    csv = http_get("https://firms.modaps.eosdis.nasa.gov/data/active_fire/noaa-20-viirs-c2/csv/J1_VIIRS_C2_Global_24h.csv", timeout=120, plain=True)
    cells = {}
    for line in csv.splitlines()[1:]:
        p = line.split(",")
        if len(p) < 13 or p[8] == "low":
            continue
        la, lo, frp = float(p[0]), float(p[1]), float(p[11] or 0)
        k = (round(la * 4) / 4, round(lo * 4) / 4)
        c = cells.get(k)
        cells[k] = [k[0], k[1], 1, frp] if not c else [k[0], k[1], c[2] + 1, max(c[3], frp)]
    return {"cells": list(cells.values()), "detections": sum(c[2] for c in cells.values()),
            "source": "NASA FIRMS · VIIRS NOAA-20 · last 24 h · nominal/high confidence"}


HEALTH_INDICATORS = {  # key: (World Bank code, label, unit, higher is better?)
    "u5": ("SH.DYN.MORT", "Child deaths under 5", "per 1,000 births", False),
    "le": ("SP.DYN.LE00.IN", "Life expectancy", "years", True),
    "vax": ("SH.IMM.IDPT", "Vaccinated (DTP3)", "% of infants", True),
    "doc": ("SH.MED.PHYS.ZS", "Doctors", "per 1,000 people", True),
    "beds": ("SH.MED.BEDS.ZS", "Hospital beds", "per 1,000 people", True),
    "nurse": ("SH.MED.NUMW.P3", "Nurses & midwives", "per 1,000 people", True),
    "spend": ("SH.XPD.CHEX.PC.CD", "Health spending", "US$ per person", True),
    "mal": ("SH.MLR.INCD.P3", "Malaria cases", "per 1,000 at risk", False),
    "water": ("SH.H2O.BASW.ZS", "Basic drinking water", "% of people", True),
    "san": ("SH.STA.BASS.ZS", "Basic sanitation", "% of people", True),
    "mmr": ("SH.STA.MMRT", "Maternal deaths", "per 100,000 births", False),
}


def health_stats():
    from concurrent.futures import ThreadPoolExecutor
    codes = json.loads(http_get("https://cdn.jsdelivr.net/npm/world-countries@5.1.0/countries.json", timeout=40, plain=True))
    num = {c["cca3"]: c.get("ccn3") for c in codes if c.get("ccn3")}
    out = {}

    def one(item):
        key, (code, *_rest) = item
        d = json.loads(_retry(lambda: http_get(f"https://api.worldbank.org/v2/country/all/indicator/{code}?format=json&mrnev=1&per_page=400", timeout=60, plain=True)))
        return key, d[1] or []

    with ThreadPoolExecutor(8) as pool:
        for key, rows in pool.map(one, HEALTH_INDICATORS.items()):
            for r in rows:
                n = num.get(r.get("countryiso3code"))
                if n and r.get("value") is not None:
                    out.setdefault(n, {"name": r["country"]["value"], "iso3": r["countryiso3code"], "v": {}})["v"][key] = [round(r["value"], 2), r["date"]]
    return {"indicators": {k: {"label": v[1], "unit": v[2], "higher_better": v[3], "code": v[0]} for k, v in HEALTH_INDICATORS.items()},
            "countries": out, "source": "World Bank World Development Indicators (latest year available per country)"}


# ---------- 7-day forecasts (Open-Meteo) feeding the disease-risk outlook ----------
FC_DAILY = "temperature_2m_mean,temperature_2m_max,temperature_2m_min,precipitation_sum,relative_humidity_2m_mean,apparent_temperature_max,uv_index_max"
RISK_FILE = Path(__file__).with_name("riskgrid_cache.json")


def _om(url):
    return json.loads(_retry(lambda: http_get(url, timeout=60, plain=True), 3))


def risk_grid(pts):
    """7-day weather outlook for many land points: [mean temp °C, 7-day rain mm, mean humidity %, max feels-like °C, wettest day mm]."""
    out = []
    for i in range(0, len(pts), 100):
        ch = pts[i:i + 100]
        url = ("https://api.open-meteo.com/v1/forecast?latitude=" + ",".join(str(p[0]) for p in ch) + "&longitude=" + ",".join(str(p[1]) for p in ch)
               + "&daily=temperature_2m_mean,precipitation_sum,relative_humidity_2m_mean,apparent_temperature_max&forecast_days=7&timezone=GMT")
        for attempt in range(4):  # the free API allows ~600 locations a minute: back off on 429
            try:
                d = json.loads(http_get(url, timeout=60, plain=True))
                break
            except urllib.error.HTTPError as e:
                if e.code != 429 or attempt == 3:
                    raise
                time.sleep(20 * (attempt + 1))
        for loc in (d if isinstance(d, list) else [d]):
            y = loc["daily"]
            avg = lambda a: round(sum(x for x in a if x is not None) / max(1, sum(x is not None for x in a)), 1)
            rain = [x or 0 for x in y["precipitation_sum"]]
            out.append([avg(y["temperature_2m_mean"]), round(sum(rain), 1), avg(y["relative_humidity_2m_mean"]),
                        max((x for x in y["apparent_temperature_max"] if x is not None), default=None), max(rain)])
        time.sleep(8)  # ~100 locations per 8 s stays under the free per-minute limit
    return out


def place_forecast(lat, lng):
    d = _om(f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lng}&daily={FC_DAILY}&forecast_days=7&timezone=auto")
    res = {"daily": d["daily"], "timezone": d.get("timezone"), "aq": None, "aq_error": None}
    try:
        a = _om(f"https://air-quality-api.open-meteo.com/v1/air-quality?latitude={lat}&longitude={lng}&hourly=us_aqi,pm2_5,dust&forecast_days=5&timezone=auto")["hourly"]
        days = {}
        for t, aqi, pm, du in zip(a["time"], a["us_aqi"], a["pm2_5"], a["dust"]):
            k = days.setdefault(t[:10], [None, None, None])
            for i, v in enumerate((aqi, pm, du)):
                if v is not None:
                    k[i] = v if k[i] is None else max(k[i], v)
        res["aq"] = {"dates": list(days), "aqi_max": [v[0] for v in days.values()], "pm25_max": [v[1] for v in days.values()], "dust_max": [v[2] for v in days.values()]}
    except Exception as e:  # noqa: BLE001 - air-quality API is rate-limited at times; weather still useful
        res["aq_error"] = f"{type(e).__name__}"
    return res


# name -> (fetch function, seconds between refreshes). Lists change slowly; image URLs stay the same.
EXTRA_FILE = Path(__file__).with_name("live_extra.json")


def _cams_hessen():
    d = json.loads(EXTRA_FILE.read_text())
    return [["he:" + s["url"].rsplit("/", 1)[-1].split(".")[0], "Hessen Mobil", s["name"].replace("Germany - Hessen - ", ""), s["lat"], s["lng"], None, s["url"], "Europe"]
            for s in d["streams"] if "hessen" in s["url"]]


def _cams_no_video():
    """Norway's road authority streams live HLS video for some of its cameras: attach it to the matching still cameras."""
    vids = {}
    for s in json.loads(EXTRA_FILE.read_text())["streams"]:
        m = re.search(r"kamera\.vegvesen\.no/public/([\w]+)/manifest\.m3u8", s["url"])
        if m:
            vids[m.group(1)] = s
    return vids


CAM_SOURCES = {"TfL London": (_cams_tfl, 3600), "HK Transport Dept": (_cams_hk, 3600), "Fintraffic": (_cams_fi, 3600),
               "Singapore LTA": (_cams_sg, 60), "Statens vegvesen": (_cams_no, 6 * 3600), "Vegagerðin Iceland": (_cams_is, 6 * 3600),
               "Live Traffic NSW": (_cams_nsw, 3600), "DelDOT Delaware": (_cams_de, 3600), "Caltrans": (_cams_ca, 12 * 3600),
               "DriveBC British Columbia": (_cams_bc, 6 * 3600),
               "Iowa DOT": (_cams_ia, 6 * 3600), "DGT Spain": (_cams_es, 6 * 3600), "OHGO Ohio": (_cams_oh, 6 * 3600),
               "ODOT TripCheck Oregon": (_cams_or, 6 * 3600), "City of Ottawa": (_cams_ott, 6 * 3600), "Hessen Mobil": (_cams_hessen, 24 * 3600)}
for _h, _label, _region in SITES_511:
    CAM_SOURCES[_label] = ((lambda h=_h, l=_label, r=_region: _cams_511(h, l, r)), 12 * 3600)

CAM_FILE = Path(__file__).with_name("cams_cache.json")
_cams = {}  # source -> {"t": fetched, "cams": [...], "error": str|None}
_cams_lock = threading.Lock()
try:
    _cams.update({k: v for k, v in json.loads(CAM_FILE.read_text()).items() if v.get("cams")})  # retry saved failures at once
except (OSError, ValueError):
    pass


def _refresh_cams(force=False):
    from concurrent.futures import ThreadPoolExecutor

    def one(item):
        name, (fn, ttl) = item
        with _cams_lock:
            have = _cams.get(name)
        if not force and have and time.time() - have["t"] < ttl:
            return
        try:
            cams = fn()
            with _cams_lock:
                _cams[name] = {"t": time.time(), "cams": cams, "error": None}
        except Exception as e:  # noqa: BLE001 - keep the last good list, note the error
            with _cams_lock:
                _cams[name] = {"t": time.time() - ttl + 600, "cams": (have or {}).get("cams", []), "error": type(e).__name__}

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(one, CAM_SOURCES.items()))
    with _cams_lock:
        snap = {k: v for k, v in _cams.items() if k != "Singapore LTA"}
    try:
        CAM_FILE.write_text(json.dumps(snap))
    except OSError:
        pass


def _cam_loop():
    while True:
        _refresh_cams()
        time.sleep(60)


threading.Thread(target=_cam_loop, daemon=True).start()


def _with_no_video(cams):
    try:
        vids = cached("novid", 86400, _cams_no_video)
    except Exception:  # noqa: BLE001
        return cams
    seen, out = set(), []
    for c in cams:
        v = vids.get(c[0][3:]) if c[0].startswith("no:") else None
        if v:
            seen.add(c[0][3:])
            c = c[:6] + [v["url"]] + c[7:]
        out.append(c)
    for k, v in vids.items():
        if k not in seen:
            out.append(["no:" + k, "Statens vegvesen", v["name"].replace("NO - ", ""), v["lat"], v["lng"], None, v["url"], "Europe"])
    return out


def cameras():
    with _cams_lock:
        items = list(_cams.items())
    return {"fields": ["id", "source", "name", "lat", "lng", "image", "video", "region"],
            "cameras": _with_no_video([c for _, v in items for c in v["cams"]]),
            "sources": {k: {"count": len(v["cams"]), "error": v["error"], "region": (v["cams"][0][7] if v["cams"] else None)} for k, v in items},
            "pending": [k for k in CAM_SOURCES if k not in dict(items)]}


def camera_name(cam_id):
    """Names for sites whose map list has none: read the camera's own pop-up once, then remember it."""
    hit = cached("camname:" + cam_id, 86400, lambda: None)
    if hit:
        return hit
    with _cams_lock:
        cam = next((c for v in _cams.values() for c in v["cams"] if c[0] == cam_id), None)
    if not cam or "/map/Cctv/" not in (cam[5] or ""):
        return None
    host, native = urllib.parse.urlparse(cam[5]).netloc, cam[5].rsplit("/", 1)[1]
    html = _get511(host, f"/tooltip/Cameras/{native}?lang=en&noCss=true", timeout=20)
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html)).strip()
    text = re.sub(r"^(Camera\s*)+", "", text).strip()[:160] or None
    with _cache_lock:
        _cache["camname:" + cam_id] = (time.time(), text)
    return text


def health_news():
    items, seen = [], set()
    for scope, q in NEWS_QUERIES:
        url = "https://news.google.com/rss/search?" + urllib.parse.urlencode({"q": q, "hl": "en-US", "gl": "US", "ceid": "US:en"})
        try:
            root = ET.fromstring(http_get(url))
        except Exception:
            continue
        for it in root.iter("item"):
            title = (it.findtext("title") or "").strip()
            src = it.find("source")
            source = (src.text or "").strip() if src is not None else ""
            if source and title.endswith(" - " + source):
                title = title[: -len(" - " + source)]
            key = title.lower()[:90]
            if not title or key in seen:
                continue
            seen.add(key)
            try:
                ts = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
            except Exception:
                ts = time.time()
            items.append({"scope": scope, "title": title, "source": source, "url": it.findtext("link") or "",
                          "source_url": src.get("url", "") if src is not None else "", "t": int(ts * 1000)})
    items.sort(key=lambda x: -x["t"])
    return items[:120]

ROOT = Path(__file__).resolve().parent / "pulse"
PUBLIC = os.environ.get("PULSE_PUBLIC", "").lower() in ("1", "true", "yes")
PORT = int(os.environ.get("PORT") or os.environ.get("PULSE_PORT") or "8765")
HOST = os.environ.get("PULSE_HOST") or ("0.0.0.0" if PUBLIC else "127.0.0.1")
SHARED_AI = PUBLIC and os.environ.get("PULSE_SHARED_AI", "").lower() in ("1", "true", "yes")
AI_DAILY = int(os.environ.get("PULSE_AI_DAILY", "5"))
AI_DAILY_TOTAL = int(os.environ.get("PULSE_AI_DAILY_TOTAL", "200"))
RATE = int(os.environ.get("PULSE_RATE", "240"))
MAX_BODY = 1_500_000
_hits, _ai_use, _lim_lock = {}, {}, threading.Lock()


def _rate_ok(ip):
    """Per-visitor sliding minute window (public mode only)."""
    now = time.time()
    with _lim_lock:
        q = [t for t in _hits.get(ip, []) if now - t < 60]
        ok = len(q) < RATE
        if ok:
            q.append(now)
        _hits[ip] = q
        if len(_hits) > 50000:
            _hits.clear()
        return ok


def _ai_take(ip):
    """Spend one shared-key question for this visitor today; False if over a limit."""
    day = time.strftime("%Y-%m-%d", time.gmtime())
    with _lim_lock:
        if _ai_use.get("day") != day:
            _ai_use.clear()
            _ai_use["day"] = day
        total = _ai_use.get("*", 0)
        mine = _ai_use.get(ip, 0)
        if mine >= AI_DAILY or total >= AI_DAILY_TOTAL:
            return False
        _ai_use[ip] = mine + 1
        _ai_use["*"] = total + 1
        return True
MODEL = "claude-opus-5-5"

SYSTEM = """You are HI, the assistant built into God’s Eye, a live 3D world health map.
You can see and drive the map through tools. Data on the map is live: WHO Disease Outbreak News (last 6 months), \
Open-Meteo air quality (US AQI, PM2.5) and apparent temperature, USGS earthquakes M4.5+ from the past week, \
hospitals, clinics, pharmacies and blood banks from OpenStreetMap, agency outbreak alerts (CDC travel notices, ECDC, Africa CDC, \
Nigeria CDC situation reports), current disasters from GDACS (floods, cyclones, droughts, volcanoes, wildfires), NASA satellite fire \
detections from the last 24 hours (smoke risk), World Bank country health statistics (child and maternal deaths, life expectancy, \
vaccination, doctors, malaria, water, sanitation), a live rain radar on the 2D map, the God’s Eye Health Threat Index (0-100 per country, use get_threat_index; it is a screening score, not an official assessment) with printable daily and country briefs (open_brief), hospital capacity and strain (get_hospital_capacity: estimate, not live bed counts), pandemic early-warning signals (get_early_warning: unexplained-illness reports, search spikes, news surges; signals to verify, not confirmed outbreaks), medicine shortages, recalls and WHO falsified-medicine alerts (get_medicine_supply; coverage is the US, EU and UK regulators plus WHO alerts worldwide, so say when a country has no national shortage feed), outbreak import risk (get_import_risk: air links and live flights out of outbreak countries; connectivity, not confirmed cases), 7-day weather-based disease-risk forecasts (malaria and dengue mosquito conditions, heat illness, cholera, meningitis season; conditions not case counts), recent health news headlines (Google News), live TV news channels, \
tracked satellites (CelesTrak; weather and earth-observation satellites such as Sentinel-5P, which measures air pollution) \
live flights (OpenSky ADS-B; squawk 7700 means an in-flight emergency) \
live ships from AIS (Digitraffic, Baltic Sea only; there is no free worldwide ship feed, so say so if asked about other seas), \
and about 34,000 official public traffic cameras on five continents (about 4,400 with live video) (South Africa; US states and Canadian provinces; \
UK, Nordics, Spain; Hong Kong, Singapore; Australia). There are none yet in Nigeria, West Africa or South America; say so if asked.

How to work:
- When the user names a place, move the map there (fly_to or pin_place) and use the tools to read live data \
before answering. Never invent readings, case counts or hospital names; quote what the tools return.
- pin_place gives a full briefing for a point (air, heat, outbreaks, nearby facilities). Use it for questions about \
a specific place. You may use your own knowledge of coordinates for places not in the city list.
- Turn layers on or off with set_layer when it helps the user see what you are describing.
- Keep answers short and plain: lead with the answer, then 2-5 bullet points. Mention the data source and how \
fresh it is when it matters.
- You give health information, not medical advice. For symptoms or emergencies, tell the user to contact a \
health worker or local emergency number.
- If a tool fails, say what is unavailable and answer with what you have."""


def tool(name, description, props, required=None):
    return {
        "name": name,
        "description": description,
        "strict": True,
        "input_schema": {
            "type": "object",
            "properties": props,
            "required": required if required is not None else list(props),
            "additionalProperties": False,
        },
    }


LAYER_NAMES = ["who", "meds", "ew", "shade", "olab", "aqgrid", "aqcity", "htgrid", "htcity", "hosp", "clin", "pharm", "blood", "eq", "gdacs", "fires", "radar", "feeds", "news", "sats", "flights", "ships", "cctv", "cctvvid", "hs_u5", "hs_le", "hs_vax", "hs_doc", "hs_mal", "hs_water", "hs_san", "hs_mmr", "rk_mal", "rk_den", "rk_heat", "rk_men", "borders", "spin", "atmo"]
TOOLS = [
    tool("get_view", "Read what the map shows now: camera position, pinned place, layers that are on, and headline numbers.", {}),
    tool("fly_to", "Move the camera to a point without pinning it.", {
        "lat": {"type": "number"}, "lng": {"type": "number"},
        "zoom": {"type": "string", "enum": ["city", "region", "country", "continent", "world"]}}),
    tool("pin_place", "Pin a point, open its Health Intel panel and return its live briefing: air quality, heat, WHO outbreak reports nearby, earthquakes within 500 km, and hospitals/clinics within 25 km.", {
        "lat": {"type": "number"}, "lng": {"type": "number"},
        "name": {"type": ["string", "null"], "description": "Place name to show, or null"}}),
    tool("find_cities", "Search the monitored city list by city or country name. Returns coordinates and current AQI and feels-like temperature.", {
        "query": {"type": "string"}}),
    tool("get_rankings", "Rank monitored cities by worst air (aqi) or highest feels-like temperature (heat), optionally within one region.", {
        "metric": {"type": "string", "enum": ["aqi", "heat"]},
        "region": {"type": "string", "enum": ["world", "africa", "nigeria", "europe", "asia", "americas", "middle_east", "oceania"]},
        "limit": {"type": "integer"}}),
    tool("get_outbreaks", "List WHO Disease Outbreak News reports, newest first. Filter by country (English name) or pass null for all.", {
        "country": {"type": ["string", "null"]}, "days": {"type": "integer", "description": "How far back, up to 365"}}),
    tool("get_health_forecast", "7-day health risk outlook for a point, built from the weather and air-quality forecast: conditions for malaria and dengue mosquitoes, heat illness, cholera/water-borne disease (rain + sanitation + recent cholera reports), and meningitis season in the African belt; plus daily feels-like temperature, rain, humidity, AQI and UV. These are conditions that favour disease, not case predictions; say so.", {
        "lat": {"type": "number"}, "lng": {"type": "number"}}),
    tool("show_flight", "Open the flight card for one aircraft in the air (by callsign like BAW117 or flight number like BA117, or ICAO hex), zoom to it, draw its route and optionally follow it. Returns airline, route, aircraft type, altitude, speed and progress.", {
        "query": {"type": "string"}, "follow": {"type": ["boolean", "null"]}}),
    tool("get_threat_index", "God’s Eye Health Threat Index: a 0-100 screening score per country combining outbreaks (WHO, CDC, ECDC, Africa CDC, NCDC), vulnerability (World Bank), disasters (GDACS, quakes), environment (air, heat, fires) and the 7-day weather-driven disease outlook. Give a country for its score, components, drivers and evidence, or none for the top-ranked countries. Shades the map.", {
        "country": {"type": ["string", "null"]}, "top": {"type": ["integer", "null"]}}),
    tool("get_import_risk", "Outbreak import risk: which countries are most connected by air to countries with active outbreaks right now, from the airline route network plus live flights currently leaving outbreak countries. Give a country to see how exposed it is (which outbreak countries feed it, routes, flights in the air), or a source outbreak country to see where its flights go. Draws the links on the map.", {
        "country": {"type": ["string", "null"]}, "top": {"type": ["integer", "null"]}}),
    tool("get_medicine_supply", "Medicine supply alerts from official open feeds: current US drug shortages (FDA), EU shortages of centrally authorised medicines (EMA), recent drug recalls (US FDA, UK MHRA) and WHO Medical Product Alerts on substandard or falsified medicines (which name the countries where they were found). Give a medicine name to search all sources, a country for WHO alerts and the national picture, or neither for a summary. Opens the medicines panel.", {
        "query": {"type": ["string", "null"]}, "country": {"type": ["string", "null"]}}),
    tool("get_hospital_capacity", "Hospital capacity and strain: which countries' hospitals are most likely to be overwhelmed now. Current threats (outbreaks, disasters, heat, air, smoke, 7-day disease outlook) weighed against hospital beds, doctors, nurses per 1,000 and health spending per person (World Bank, latest year). An estimate, not live bed occupancy. Give a country for its detail, or top N for the ranking.", {
        "country": {"type": ["string", "null"]}, "top": {"type": ["integer", "null"]}}),
    tool("get_early_warning", "Pandemic early warning: open signals that often move before official outbreak reports. Reports of unexplained illness or deaths in the news (English, French, Spanish, Portuguese) with the countries named, spikes in Wikipedia searches for about 30 dangerous diseases versus their 30-day baseline, and surges in news about each disease, combined with recent WHO and agency reports into a watchlist. Give a disease or country to focus, or neither for the overview. Signals, not confirmed outbreaks.", {
        "disease": {"type": ["string", "null"]}, "country": {"type": ["string", "null"]}}),
    tool("open_brief", "Open the printable God’s Eye health intelligence brief on screen (global daily brief, or a country brief) so the user can read it and save it as PDF.", {
        "country": {"type": ["string", "null"]}}),
    tool("show_satellite", "Open the satellite card (space stations, weather and earth-observation satellites, e.g. ISS, SENTINEL-5P, NOAA 20) by name or NORAD number, zoom to it, draw its orbit, and say when it next passes over the pinned place. Optionally follow it.", {
        "query": {"type": "string"}, "follow": {"type": ["boolean", "null"]}}),
    tool("show_ship", "Open the ship card for one vessel (Baltic Sea AIS) by name or MMSI, zoom to it, draw its recent track and optionally follow it. Returns type, status, speed, course, destination, ETA, size and flag.", {
        "query": {"type": "string"}, "follow": {"type": ["boolean", "null"]}}),
    tool("get_disasters", "List current disasters from GDACS (floods, tropical cyclones, droughts, volcanoes, wildfires, earthquakes) near a point, plus NASA satellite fire detections from the last 24 hours. Pass lat/lng null for the biggest alerts worldwide.", {
        "lat": {"type": ["number", "null"]}, "lng": {"type": ["number", "null"]}, "radius_km": {"type": ["number", "null"]}}),
    tool("get_country_health", "World Bank health statistics for a country (latest year): child deaths under 5, life expectancy, DTP3 vaccination, doctors per 1,000, malaria cases, drinking water, sanitation, maternal deaths. Can also rank all countries by one indicator.", {
        "country": {"type": ["string", "null"], "description": "English country name, or null to rank"},
        "rank_by": {"type": ["string", "null"], "enum": ["u5", "le", "vax", "doc", "mal", "water", "san", "mmr", None]}}),
    tool("get_earthquakes", "List USGS earthquakes from the past 7 days at or above a magnitude.", {
        "min_mag": {"type": "number"}}),
    tool("get_flights", "Count and list aircraft in the air right now (OpenSky ADS-B, refreshed every few minutes), optionally within a radius of a point. Emergency squawks (7700 general emergency, 7600 radio failure, 7500 hijack) are flagged.", {
        "lat": {"type": ["number", "null"]}, "lng": {"type": ["number", "null"]}, "radius_km": {"type": ["number", "null"]}}),
    tool("get_ships", "List ships at sea from live AIS (Digitraffic; covers the Baltic Sea only). Filter by kind: medical (hospital/medical transport and search-and-rescue), passenger, cargo, tanker, fishing, or any. Ships in distress (AIS-SART, aground, not under command) are flagged.", {
        "kind": {"type": "string", "enum": ["any", "medical", "passenger", "cargo", "tanker", "fishing"]}}),
    tool("get_cameras", "List official public traffic cameras (South Africa, North America, UK, Nordics, Hong Kong, Singapore, Australia) nearest to a point, with live snapshot links. Useful to see haze or smoke, flooding, or whether roads to a hospital are clear.", {
        "lat": {"type": "number"}, "lng": {"type": "number"}, "radius_km": {"type": ["number", "null"]}}),
    tool("show_camera", "Open the live camera viewer for the public camera nearest to a point (within 50 km). Some cameras have live video.", {
        "lat": {"type": "number"}, "lng": {"type": "number"}}),
    tool("get_satellites", "List tracked satellites (space stations, weather, earth observation) with their live position and altitude. Optionally filter by name, e.g. ISS or SENTINEL-5P (which measures air pollution).", {
        "name": {"type": ["string", "null"]}}),
    tool("get_alerts", "Read the Live Alerts list (outbreaks, bad air, extreme heat, strong quakes).", {
        "type": {"type": "string", "enum": ["ALL", "OUTBREAK", "AIR", "HEAT", "QUAKE"]}}),
    tool("set_layer", "Turn one map layer on or off. Layers: who (WHO outbreak rings), ew (early warning: unexplained-illness reports by country), meds (medicine alerts: WHO falsified-medicine alerts by country, US/EU shortages, UK recalls), shade (shade affected countries), olab (outbreak labels), aqgrid (global AQI dots), aqcity (city AQI labels), htgrid (global heat dots), htcity (city feels-like labels), hosp (hospitals near pin), clin (clinics near pin), eq (earthquakes), news (health news pins by country), borders, spin (auto-rotate), atmo (atmosphere).", {
        "layer": {"type": "string", "enum": LAYER_NAMES}, "on": {"type": "boolean"}}),
    tool("get_news", "Read recent health news headlines (Google News, last few days) with source and link. Filter by country name or pass null; scope narrows to GLOBAL, AFRICA or NIGERIA feeds.", {
        "country": {"type": ["string", "null"]},
        "scope": {"type": "string", "enum": ["ALL", "GLOBAL", "AFRICA", "NIGERIA"]}}),
    tool("set_view_mode", "Switch the map between the 3D globe and the flat 2D street map. 2D is better for zooming into a city, streets and hospitals.", {
        "mode": {"type": "string", "enum": ["3d", "2d"]}}),
    tool("open_panel", "Open a side panel for the user: meds (medicine shortages/recalls/falsified alerts), threat (threat index), alerts, rank (city rankings), search, intel (pinned place briefing), news (health headlines), tv (live news channels).", {
        "panel": {"type": "string", "enum": ["alerts", "rank", "search", "intel", "news", "tv", "cam", "meds", "threat"]}}),
]
# Cache the stable prefix (tools + system) across turns.
SYSTEM_BLOCKS = [{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}]

_default_client = None


def client_for(key):
    global _default_client
    if key:
        return anthropic.Anthropic(api_key=key)
    if _default_client is None:
        _default_client = anthropic.Anthropic()
    return _default_client


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=str(ROOT), **kw)

    def log_message(self, fmt, *args):
        pass

    def end_headers(self):
        # Always revalidate, so an updated page shows up on the next reload instead of a cached copy.
        self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def client_ip(self):
        # Behind a host's proxy the visitor is the first X-Forwarded-For address.
        fwd = (self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
        return fwd if PUBLIC and fwd else self.client_address[0]

    def _limited(self):
        if PUBLIC and self.path.startswith("/api/") and not _rate_ok(self.client_ip()):
            self.send_json(429, {"error": "rate_limited", "message": "Too many requests. Slow down a little."})
            return True
        return False

    def send_json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self._limited():
            return
        if self.path == "/api/status":
            has_env = bool(os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN") or os.environ.get("ANTHROPIC_PROFILE"))
            return self.send_json(200, {"model": MODEL, "public": PUBLIC, "server_credentials": has_env and (not PUBLIC or SHARED_AI),
                                        "shared_daily": AI_DAILY if SHARED_AI else 0})
        if self.path == "/api/news":
            return self.send_json(200, {"items": cached("news", 600, health_news)})
        if self.path == "/api/flights":
            try:
                data, note = stale_ok("flights", 60 if _adsb["thread"] else 300, flights_any)
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"flight feed unavailable: {type(e).__name__}"})
            return self.send_json(200, {**data, "note": note})
        if self.path == "/api/cams":
            return self.send_json(200, cameras())
        if self.path.startswith("/api/shipinfo?"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                mmsi = int((q.get("mmsi") or [""])[0])
            except ValueError:
                return self.send_json(400, {"error": "mmsi required"})
            try:
                return self.send_json(200, ship_info(mmsi))
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"vessel details unavailable: {type(e).__name__}"})
        if self.path == "/api/earlywarn":
            return self.send_json(200, early_warning_cached())
        if self.path == "/api/medicines":
            return self.send_json(200, medicines())
        if self.path == "/api/routenet":
            try:
                data, note = stale_ok("routenet", 7 * 86400, route_network)
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"route network unavailable: {type(e).__name__}"})
            return self.send_json(200, data)
        if self.path.startswith("/api/flightinfo?"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            icao = re.sub(r"[^0-9a-fA-F]", "", (q.get("icao") or [""])[0])[:6].upper()
            cs = re.sub(r"[^0-9A-Za-z]", "", (q.get("cs") or [""])[0])[:8].upper()
            if not icao and not cs:
                return self.send_json(400, {"error": "icao or cs required"})
            try:
                data, note = stale_ok(f"fi:{icao}:{cs}", 24 * 3600, lambda: flight_info(icao, cs))
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"flight details unavailable: {type(e).__name__}"})
            return self.send_json(200, {**data, "note": note})
        if self.path.startswith("/api/forecast?"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                lat, lng = round(float(q["lat"][0]), 2), round(float(q["lng"][0]), 2)
            except (KeyError, ValueError):
                return self.send_json(400, {"error": "lat and lng are required"})
            try:
                data, note = stale_ok(f"fc:{lat}:{lng}", 3 * 3600, lambda: place_forecast(lat, lng))
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"forecast unavailable: {type(e).__name__}"})
            return self.send_json(200, {**data, "note": note})
        if self.path in ("/api/disasters", "/api/fires", "/api/healthstats"):
            fn, ttl = {"/api/disasters": (disasters, 1800), "/api/fires": (fires, 3 * 3600), "/api/healthstats": (health_stats, 24 * 3600)}[self.path]
            try:
                data, note = stale_ok(self.path, ttl, fn)
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"{type(e).__name__}: {e}"[:200]})
            return self.send_json(200, {"data": data, "note": note})
        if self.path == "/api/outbreaks":
            return self.send_json(200, cached("outbreaks", 900, outbreak_feeds))
        if self.path.startswith("/api/facilities?"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try:
                lat, lng = float(q["lat"][0]), float(q["lng"][0])
                rk = float(q.get("km", ["20"])[0])
            except (KeyError, ValueError):
                return self.send_json(400, {"error": "lat and lng are required"})
            try:
                data = cached(f"fac:{lat:.2f}:{lng:.2f}:{rk:.0f}", 24 * 3600, lambda: facilities(lat, lng, rk))
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": str(e)[:200]})
            return self.send_json(200, {"items": data, "source": "OpenStreetMap contributors (Overpass API)"})
        if self.path.startswith("/api/camname?"):
            cid = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).get("id", [""])[0]
            try:
                return self.send_json(200, {"id": cid, "name": camera_name(cid)})
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": type(e).__name__})
        if self.path == "/api/ships":
            try:
                data, note = stale_ok("ships", 60, ships)
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"ship feed unavailable: {type(e).__name__}"})
            return self.send_json(200, {**data, "note": note})
        if self.path == "/api/sats":
            try:
                data, note = stale_ok("sats", 6 * 3600, satellites)
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"satellite feed unavailable: {type(e).__name__}"})
            return self.send_json(200, {"satellites": data, "note": note})
        if self.path == "/api/live":
            return self.send_json(200, {"channels": cached("live", 1200, live_channels)})
        return super().do_GET()

    def do_POST(self):
        if self._limited():
            return
        if int(self.headers.get("Content-Length", "0") or 0) > MAX_BODY:
            return self.send_json(413, {"error": "too_large", "message": "Request too large."})
        if self.path == "/api/aiskey" and PUBLIC:
            return self.send_json(403, {"error": "disabled", "message": "On the public site the ship key is set by the site owner (AISSTREAM_API_KEY)."})
        if self.path == "/api/aiskey":
            try:
                k = re.sub(r"[^0-9A-Za-z_-]", "", str(json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))["key"]))[:80]
            except (ValueError, KeyError, TypeError):
                return self.send_json(400, {"error": "bad request"})
            if k:
                AIS_KEY_FILE.write_text(k)
            elif AIS_KEY_FILE.exists():
                AIS_KEY_FILE.unlink()
            _ais_state.update(status="connecting" if k else "no key", msgs=0)
            return self.send_json(200, {"ok": True})
        if self.path == "/api/routes":
            try:
                cs = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))["cs"]
                cs = [c for c in dict.fromkeys(re.sub(r"[^0-9A-Z]", "", str(x).upper())[:8] for x in cs) if len(c) >= 4][:150]
            except (ValueError, KeyError, TypeError):
                return self.send_json(400, {"error": "bad request"})
            return self.send_json(200, {"routes": flight_routes(cs)})
        if self.path == "/api/riskgrid":
            try:
                pts = [[round(float(a), 1), round(float(b), 1)] for a, b in json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))["pts"]][:700]
            except (ValueError, KeyError, TypeError):
                return self.send_json(400, {"error": "bad request"})
            key = f"rg:{len(pts)}:{hashlib.md5(json.dumps(pts).encode()).hexdigest()[:12]}"
            with _cache_lock:  # survive restarts: the grid costs ~1,000 forecast calls
                if key not in _cache and RISK_FILE.exists():
                    try:
                        saved = json.loads(RISK_FILE.read_text())
                        if saved.get("key") == key:
                            _cache[key] = (saved["t"], saved["data"])
                    except (OSError, ValueError):
                        pass
            try:
                data, note = stale_ok(key, 6 * 3600, lambda: risk_grid(pts))
            except Exception as e:  # noqa: BLE001
                return self.send_json(502, {"error": f"forecast grid unavailable: {type(e).__name__}"})
            with _cache_lock:
                t = _cache.get(key, (time.time(),))[0]
            try:
                RISK_FILE.write_text(json.dumps({"key": key, "t": t, "data": data}))
            except OSError:
                pass
            return self.send_json(200, {"data": data, "generated": t, "note": note})
        if self.path != "/api/assist":
            return self.send_json(404, {"error": "not found"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))) or b"{}")
            messages = body["messages"]
        except (ValueError, KeyError):
            return self.send_json(400, {"error": "bad request"})
        key = (self.headers.get("X-Pulse-Key") or "").strip() or None
        if PUBLIC and not key:
            if not SHARED_AI:
                return self.send_json(401, {"error": "no_key", "message": "This public site doesn't pay for AI answers. Add your own Claude API key above (sent with each question, never stored)."})
            if not _ai_take(self.client_ip()):
                return self.send_json(429, {"error": "quota", "message": f"Free AI questions used up for today ({AI_DAILY} per visitor). Add your own Claude API key above to keep asking."})
        if PUBLIC and len(messages) > 80:
            return self.send_json(400, {"error": "bad_request", "message": "Conversation too long. Start a new one."})
        try:
            resp = client_for(key).beta.messages.create(
                model=MODEL,
                max_tokens=16000,
                system=SYSTEM_BLOCKS,
                tools=TOOLS,
                messages=messages,
                output_config={"effort": "medium"},
                # On a safety decline, the API re-runs the turn on a fallback model it picks.
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
            )
            return self.send_json(200, resp.to_dict())
        except anthropic.AuthenticationError:
            return self.send_json(401, {"error": "no_key", "message": "Claude rejected the API key."})
        except anthropic.PermissionDeniedError as e:
            return self.send_json(403, {"error": "forbidden", "message": str(e)})
        except anthropic.RateLimitError:
            return self.send_json(429, {"error": "rate_limited", "message": "Claude rate limit reached. Wait a moment and try again."})
        except anthropic.BadRequestError as e:
            return self.send_json(400, {"error": "bad_request", "message": str(e)})
        except anthropic.APIStatusError as e:
            return self.send_json(502, {"error": "api_error", "message": f"Claude API error {e.status_code}"})
        except anthropic.APIConnectionError:
            return self.send_json(502, {"error": "offline", "message": "Could not reach the Claude API."})
        except anthropic.AnthropicError as e:
            return self.send_json(500, {"error": "sdk_error", "message": str(e)})
        except TypeError as e:
            # The SDK raises TypeError when no credential can be found at all.
            if "authentication" in str(e):
                return self.send_json(401, {"error": "no_key", "message": "No Claude API key yet. Add one above."})
            raise


if __name__ == "__main__":
    print(f"God’s Eye running at http://{'localhost' if HOST == '127.0.0.1' else HOST}:{PORT}" + (" (public mode)" if PUBLIC else ""))
    def _ship_watch():  # keep ship trails growing even when no page is open
        while True:
            try:
                stale_ok("ships", 60, ships)
            except Exception:  # noqa: BLE001
                pass
            time.sleep(60)
    threading.Thread(target=_ship_watch, daemon=True).start()
    if PUBLIC:  # warm the flight feed so the first visitor doesn't wait on OpenSky timing out
        threading.Thread(target=_safe, args=(flights_any,), daemon=True).start()
    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
