"""Shared logic for WORLDINTEL: GDELT parsing, labels, and pure analytics.

Everything in this module is dependency-light (requests only) so the producer,
the Spark jobs, the dashboard fallback, and the unit tests can all import it.
"""
import io
import os
import re
import time
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import requests

MONGO = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
FMT = "%Y%m%d%H%M%S"                      # GDELT timestamp format (UTC)
BASE = "https://data.gdeltproject.org/gdeltv2/"
DOC_API = "https://api.gdeltproject.org/api/v2/doc/doc"

# Headline categories are the DOC API search that found the article.
HEADLINE_TOPICS = {
    "Conflict": "(war OR military OR attack)",
    "Politics": "(election OR government)",
    "Economy": "(economy OR inflation OR trade)",
    "Technology": "(technology OR cyber)",
}

STOPWORDS = set(
    "with from that this after over says said will into amid more than have "
    "what about their news year first also could would there where which "
    "while being been were they them then when your yours".split()
)


def category(root):
    """CAMEO root code (1-20) -> dashboard category."""
    r = int(root)
    if r <= 5:
        return "Diplomacy"
    if r <= 8:
        return "Cooperation"
    if r == 14:
        return "Protest"
    if r <= 13:
        return "Tension"
    return "Conflict"


def severity(goldstein):
    """Our severity rule on GDELT's Goldstein score (-10 hostile .. +10 cooperative)."""
    g = float(goldstein)
    return "Critical" if g <= -9 else "High" if g <= -5 else "Medium" if g < 0 else "Low"


def parse(fields):
    """One row of a GDELT 2.0 events file (61 tab-separated columns) -> record or None."""
    try:
        if len(fields) != 61 or not fields[56] or not fields[57]:
            return None
        goldstein = float(fields[30])
        location = fields[52].strip()
        return {
            "id": fields[0],
            "time": fields[59],
            "category": category(fields[28]),
            "severity": severity(goldstein),
            "goldstein": goldstein,
            "articles": int(fields[33]),
            "tone": float(fields[34]),
            "location": location,
            "country": location.rsplit(",", 1)[-1].strip() if location else "",
            "lat": float(fields[56]),
            "lon": float(fields[57]),
            "url": fields[60].strip(),
        }
    except (ValueError, IndexError):
        return None


def recent_files(n):
    """URLs of the latest n 15-minute GDELT event files, oldest first."""
    first = requests.get(BASE + "lastupdate.txt", timeout=30).text.split()[2]
    last = datetime.strptime(first.rsplit("/", 1)[-1][:14], FMT)
    return [
        f"{BASE}{(last - timedelta(minutes=15 * i)).strftime(FMT)}.export.CSV.zip"
        for i in range(n - 1, -1, -1)
    ]


def read_zip(url):
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        return z.read(z.namelist()[0]).decode("utf-8", "replace")


def fetch_events(n_files, workers=8):
    """Download recent event files in parallel -> deduplicated records, newest first.

    Used by the dashboard's direct-GDELT fallback. Files GDELT has listed but
    not uploaded yet (404) are skipped, not fatal.
    """
    def one(url):
        try:
            return [rec for line in read_zip(url).splitlines()
                    if (rec := parse(line.split("\t")))]
        except Exception:
            return []

    with ThreadPoolExecutor(max_workers=workers) as pool:
        batches = list(pool.map(one, recent_files(n_files)))
    by_id = {rec["id"]: rec for batch in batches for rec in batch}
    return sorted(by_id.values(), key=lambda r: r["time"], reverse=True)


def fetch_headlines(max_records=60, pause=6):
    """Latest English headlines per topic from the GDELT DOC API.

    The API allows roughly one request every 5 seconds and answers 429 when
    pushed; on 429 we stop and return what we already have.
    """
    out = []
    for i, (topic, query) in enumerate(HEADLINE_TOPICS.items()):
        if i:
            time.sleep(pause)
        try:
            r = requests.get(DOC_API, timeout=40, params={
                "query": query + " sourcelang:english", "mode": "ArtList",
                "format": "json", "maxrecords": max_records,
                "timespan": "1d", "sort": "datedesc"})
            if r.status_code == 429:
                break
            r.raise_for_status()
            for a in r.json().get("articles", []):
                if a.get("url") and a.get("title"):
                    out.append({
                        "id": a["url"], "url": a["url"], "title": a["title"],
                        "time": a.get("seendate", "").replace("T", "").replace("Z", ""),
                        "category": topic,
                        "country": a.get("sourcecountry", ""),
                        "domain": a.get("domain", ""),
                    })
        except Exception:
            continue
    return sorted(out, key=lambda a: a["time"], reverse=True)


# --------------------------------------------------------------------------
# Pure analytics (shared by dashboard + tests; no I/O)
# --------------------------------------------------------------------------

def trending_terms(titles, n=12):
    """Most frequent meaningful words across headlines, counted once per headline."""
    counts = Counter()
    for title in titles:
        counts.update({w for w in re.findall(r"[a-z]{4,}", title.lower())} - STOPWORDS)
    return counts.most_common(n)


def cluster_headlines(articles, limit=300, threshold=0.35, top=6):
    """Group headlines that share enough title words (Jaccard >= threshold).

    Greedy single-pass clustering: O(limit x clusters), fine for a few hundred
    headlines and easy to explain. Returns groups of 2+, largest first.
    """
    groups = []  # (word set of first member, [articles])
    for article in articles[:limit]:
        words = {w for w in re.findall(r"[a-z]{4,}", article["title"].lower())} - STOPWORDS
        for seed, members in groups:
            if words and len(words & seed) / len(words | seed) >= threshold:
                members.append(article)
                break
        else:
            groups.append((words, [article]))
    return sorted((m for _, m in groups if len(m) > 1), key=len, reverse=True)[:top]


def spike_alerts(hourly_counts, min_events=50, factor=1.5):
    """Topics whose latest hour is a spike vs their usual hourly rate.

    hourly_counts: {topic: [counts oldest..newest]} with the last entry the
    current (partial) hour. Needs >= 6 baseline hours before alerting.
    Returns [{topic, count, baseline}] sorted by count desc.
    """
    alerts = []
    for topic, counts in hourly_counts.items():
        baseline_hours = counts[:-1]
        if len(baseline_hours) < 6 or not counts:
            continue
        baseline = sum(baseline_hours) / len(baseline_hours)
        current = counts[-1]
        if current >= min_events and current >= factor * max(baseline, 1):
            alerts.append({"topic": topic, "count": current,
                           "baseline": round(baseline, 1)})
    return sorted(alerts, key=lambda a: a["count"], reverse=True)
