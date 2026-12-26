"""WORLDINTEL dashboard — geopolitical intelligence UI over real GDELT data.

Two data modes, always labelled on screen:
  * PIPELINE  — MongoDB, filled by Kafka -> Spark Structured Streaming.
  * FALLBACK  — direct GDELT download (parallel, cached 10 min) so the
                dashboard still demos if the Docker stack is not running.
Set WORLDINTEL_FORCE_FALLBACK=1 to force fallback mode.

Efficiency: Mongo aggregations run server-side; the browser only receives
the newest ~1,800 events / 250 headlines, the map plots at most 1,400
highest-coverage points, results are cached 45 s, and country/category
bars are plain HTML instead of extra chart widgets.
"""
import glob
import html
import os
import re
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # for `common`

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

from common import (FMT, MONGO, cluster_headlines, fetch_events,
                    fetch_headlines, spike_alerts, trending_terms)

try:  # Streamlit Cloud: MONGO_URI secret (e.g. MongoDB Atlas) enables PIPELINE mode
    MONGO = st.secrets.get("MONGO_URI", MONGO)
except Exception:
    pass

st.set_page_config("WORLDINTEL — Global News Intelligence", layout="wide",
                   initial_sidebar_state="collapsed")

SEV = {"Critical": "#ff4d4f", "High": "#ff9838", "Medium": "#f2cc45", "Low": "#35a7d6"}
CAT = {"Conflict": "#ff4d4f", "Tension": "#ff9838", "Protest": "#f2cc45",
       "Diplomacy": "#35a7d6", "Cooperation": "#3ecf8e",
       "Politics": "#9b8cff", "Economy": "#2ee6a8", "Technology": "#4cc9f0"}
EVENT_COLS = "id time category severity goldstein articles tone location country lat lon url".split()
ARTICLE_COLS = "id time category title domain country url".split()
MAP_POINTS = 1400

st.markdown("""<style>
:root{--bg:#05080d;--panel:#0a0f16;--panel2:#0d141f;--line:#1c2735;--txt:#d7e0ea;--mut:#7d8da1;--acc:#2ee6a8}
.stApp{background:var(--bg);color:var(--txt);font-family:"Segoe UI",system-ui,sans-serif}
header[data-testid="stHeader"],footer,#MainMenu{display:none}
.block-container{padding:.6rem .9rem 1rem;max-width:100%}
[data-testid="stHorizontalBlock"]{gap:.6rem}
[data-testid="stVerticalBlockBorderWrapper"]{background:var(--panel);border:1px solid var(--line);border-radius:4px}
h1,h2,h3{color:var(--txt)!important}
.mono,.topbar,.kpi,.panel-head,.tag,.meta,.bar-row,.chip{font-family:ui-monospace,"Cascadia Mono",Consolas,monospace}
.topbar{display:flex;align-items:center;gap:14px;background:var(--panel);border:1px solid var(--line);
 padding:8px 14px;border-radius:4px;flex-wrap:wrap}
.logo{font-size:1.25rem;font-weight:800;letter-spacing:.14em;color:#fff}
.logo span{color:var(--acc)}
.topbar .sub{font-size:.68rem;letter-spacing:.18em;color:var(--mut)}
.badge{font-size:.66rem;letter-spacing:.1em;padding:3px 8px;border:1px solid var(--line);border-radius:3px;color:var(--mut)}
.badge b{color:var(--acc)} .badge.warn b{color:#ffb020}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--acc);margin-right:5px;
 box-shadow:0 0 8px var(--acc)}
.kpis{display:flex;gap:.6rem;margin:.6rem 0;flex-wrap:wrap}
.kpi{flex:1;min-width:130px;background:var(--panel);border:1px solid var(--line);border-top:2px solid var(--acc);
 padding:8px 12px;border-radius:4px}
.kpi .v{font-size:1.45rem;font-weight:800;color:#fff;line-height:1.1}
.kpi .l{font-size:.62rem;letter-spacing:.16em;color:var(--mut)}
.panel-head{font-size:.7rem;font-weight:700;letter-spacing:.18em;color:var(--txt);
 border-bottom:1px solid var(--line);padding:2px 2px 7px;margin-bottom:8px}
.panel-head span{color:var(--mut);font-weight:400;letter-spacing:.05em}
.card{background:var(--panel2);border:1px solid var(--line);border-left:3px solid #35a7d6;
 padding:7px 9px;margin-bottom:6px;border-radius:3px;font-size:.83rem;line-height:1.35}
.card a{color:#e6edf6;text-decoration:none}.card a:hover{color:var(--acc);text-decoration:underline}
.tag{display:inline-block;font-size:.58rem;font-weight:700;letter-spacing:.1em;padding:1px 6px;
 border-radius:2px;margin-bottom:4px;color:#05080d}
.meta{color:var(--mut);font-size:.68rem;margin-top:3px}
.bar-row{display:grid;grid-template-columns:105px 1fr 52px;gap:8px;align-items:center;
 font-size:.72rem;margin:4px 0;color:var(--txt)}
.bar-track{background:#16202f;height:9px;border-radius:2px;overflow:hidden}
.bar-fill{height:100%}
.bar-row .n{text-align:right;color:var(--mut)}
.chip{display:inline-block;border:1px solid var(--line);background:var(--panel2);border-radius:20px;
 padding:2px 9px;margin:0 4px 5px 0;font-size:.7rem;color:var(--txt)}
.chip b{color:var(--acc)}
.brief{font-size:.85rem;line-height:1.55;color:var(--txt)}
.brief b{color:#fff}
label[data-testid="stWidgetLabel"] p{font-size:.64rem!important;letter-spacing:.14em;color:var(--mut)!important;
 text-transform:uppercase;font-family:ui-monospace,Consolas,monospace}
div[data-testid="stRadio"] label p{font-size:.8rem}
.stTextInput input,.stMultiSelect div[data-baseweb="select"]>div{background:var(--panel)!important;
 border-color:var(--line)!important;color:var(--txt)!important}
.foot{color:var(--mut);font-size:.7rem;border-top:1px solid var(--line);padding-top:8px;margin-top:10px}
</style>""", unsafe_allow_html=True)


# --------------------------------------------------------------------------
# Small rendering helpers
# --------------------------------------------------------------------------

def esc(x):
    return html.escape(str(x))


def when(t):
    try:
        return f"{datetime.strptime(str(t), FMT):%d %b %H:%M} UTC"
    except (ValueError, TypeError):
        return str(t)


def panel(title, note=""):
    st.markdown(f'<div class="panel-head">{esc(title)}'
                + (f' <span>{esc(note)}</span>' if note else "") + "</div>",
                unsafe_allow_html=True)


def card(title, meta, url="", color="#35a7d6", tag=""):
    body = esc(title)
    if str(url).startswith("http"):
        body = f'<a href="{esc(url)}" target="_blank" rel="noopener">{body}</a>'
    tag_html = (f'<span class="tag" style="background:{color}">{esc(tag)}</span><br>'
                if tag else "")
    st.markdown(f'<div class="card" style="border-left-color:{color}">{tag_html}{body}'
                f'<div class="meta">{esc(meta)}</div></div>', unsafe_allow_html=True)


def bars(pairs, colors=None):
    if not pairs:
        st.caption("No data in this range.")
        return
    top = max(n for _, n in pairs) or 1
    rows = []
    for name, n in pairs:
        color = (colors or {}).get(name, "#35a7d6")
        rows.append(f'<div class="bar-row"><span>{esc(name)}</span>'
                    f'<div class="bar-track"><div class="bar-fill" '
                    f'style="width:{100 * n / top:.1f}%;background:{color}"></div></div>'
                    f'<span class="n">{n:,}</span></div>')
    st.markdown("".join(rows), unsafe_allow_html=True)


def style(fig, height):
    fig.update_layout(height=height, margin=dict(l=0, r=0, t=8, b=0),
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                      font=dict(color="#c5d1e0", size=11),
                      legend=dict(orientation="h", y=1.12, font=dict(size=10)),
                      xaxis=dict(gridcolor="#16202f"), yaxis=dict(gridcolor="#16202f"))
    return fig


def world_map(ev):
    """Scatter-geo with a soft halo under each marker (the reference look)."""
    plot = ev.nlargest(MAP_POINTS, "articles") if len(ev) > MAP_POINTS else ev
    fig = go.Figure()
    for cat, color in CAT.items():
        d = plot[plot.category == cat]
        if d.empty:
            continue
        size = (d.articles.clip(1, 80) ** 0.5) + 4
        fig.add_scattergeo(lat=d.lat, lon=d.lon, mode="markers", showlegend=False,
                           hoverinfo="skip",
                           marker=dict(color=color, size=size * 2.1, opacity=0.14))
        fig.add_scattergeo(
            lat=d.lat, lon=d.lon, mode="markers", name=f"{cat} ({len(d):,})",
            customdata=d.id,
            text=d.location + "<br>" + d.severity + " · " + d.articles.astype(str) + " articles",
            hoverinfo="text",
            marker=dict(color=color, size=size, opacity=0.85,
                        line=dict(color="#05080d", width=0.5)))
    fig.update_geos(bgcolor="#070c13", landcolor="#141e2c", oceancolor="#070c13",
                    showocean=True, showcountries=True, countrycolor="#2a3a50",
                    coastlinecolor="#2a3a50", lakecolor="#070c13",
                    projection_type="natural earth",
                    lataxis_range=[-58, 84], lonaxis_range=[-180, 180])
    fig.update_layout(height=545, margin=dict(l=0, r=0, t=0, b=0),
                      paper_bgcolor="rgba(0,0,0,0)",
                      font=dict(color="#c5d1e0", size=10),
                      legend=dict(orientation="h", y=-0.04, x=0.5, xanchor="center"))
    return fig, len(plot)


# --------------------------------------------------------------------------
# Data layer
# --------------------------------------------------------------------------

def _frame(rows, cols):
    df = pd.DataFrame(rows).reindex(columns=cols)
    for col in ("articles", "lat", "lon", "tone", "goldstein"):
        if col in df:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.fillna({"articles": 0, "location": "", "country": "", "title": "",
                    "domain": "", "url": "", "category": "", "severity": ""})
    for col in ("id", "time", "category", "severity", "location", "country",
                "url", "title", "domain"):
        if col in df:      # empty frames arrive as float64; .str needs strings
            df[col] = df[col].fillna("").astype(str).replace("nan", "")
    return df


def _summarise(ev_full, ar, alerts, mode, note):
    """Aggregate a full (filtered) event frame into everything the UI needs."""
    hourly = (ev_full.assign(hour=ev_full.time.str[:10])
              .groupby(["hour", "category"]).size().reset_index(name="events")
              if not ev_full.empty else pd.DataFrame(columns=["hour", "category", "events"]))
    return {
        "mode": mode, "note": note,
        "ev": ev_full.head(3000), "ar": ar.head(400),
        "total": len(ev_full),
        "sev": ev_full.severity.value_counts().to_dict(),
        "cat": ev_full.category.value_counts().to_dict(),
        "countries": [(c, int(n)) for c, n in
                      ev_full[ev_full.country != ""].country.value_counts().head(8).items()],
        "countries_n": int(ev_full[ev_full.country != ""].country.nunique()),
        "avg_tone": float(ev_full.tone.mean()) if not ev_full.empty else 0.0,
        "hourly": hourly, "alerts": alerts,
        "newest": ev_full.time.iloc[0] if not ev_full.empty else "",
    }


@st.cache_resource
def _mongo():
    return MongoClient(MONGO, serverSelectionTimeoutMS=1500).worldintel


@st.cache_data(ttl=30, show_spinner=False)
def mongo_ready(since):
    # Env var locally/Docker; Streamlit secret on Streamlit Community Cloud,
    # where there is no Kafka/MongoDB and the dashboard runs in FALLBACK mode.
    try:
        forced = str(st.secrets.get("WORLDINTEL_FORCE_FALLBACK", ""))
    except Exception:
        forced = ""
    if os.getenv("WORLDINTEL_FORCE_FALLBACK") == "1" or forced == "1":
        return False
    try:
        return _mongo().events.count_documents({"time": {"$gte": since}}, limit=1) > 0
    except Exception:
        return False


@st.cache_data(ttl=45, show_spinner=False)
def load_mongo(since, search, cats, sevs):
    db = _mongo()
    match = {"time": {"$gte": since}}
    if cats:
        match["category"] = {"$in": list(cats)}
    if sevs:
        match["severity"] = {"$in": list(sevs)}
    if search:
        match["location"] = {"$regex": re.escape(search), "$options": "i"}

    def grouped(field, extra=None):
        pipe = [{"$match": match}, {"$group": {"_id": f"${field}", "n": {"$sum": 1}}},
                {"$sort": {"n": -1}}] + (extra or [])
        return [(d["_id"], d["n"]) for d in db.events.aggregate(pipe) if d["_id"]]

    totals = next(db.events.aggregate([
        {"$match": match},
        {"$group": {"_id": None, "total": {"$sum": 1}, "tone": {"$avg": "$tone"},
                    "countries": {"$addToSet": "$country"}}}]), {})
    hourly_rows = db.events.aggregate([
        {"$match": match},
        {"$group": {"_id": {"h": {"$substr": ["$time", 0, 10]}, "c": "$category"},
                    "n": {"$sum": 1}}}, {"$sort": {"_id.h": 1}}])
    ar_match = {"time": {"$gte": since}}
    if cats:
        ar_match["category"] = {"$in": list(cats)}
    if search:
        ar_match["title"] = {"$regex": re.escape(search), "$options": "i"}
    ev = _frame(list(db.events.find(match, {"_id": 0}).sort("time", -1).limit(3000)),
                EVENT_COLS)
    ar = _frame(list(db.articles.find(ar_match, {"_id": 0}).sort("time", -1).limit(400)),
                ARTICLE_COLS)
    alerts = [{"topic": a["topic"], "count": a["count"], "baseline": a["baseline"],
               "time": a["time"]}
              for a in db.topic_alerts.find({"time": {"$gte": since}})
              .sort("time", -1).limit(5)]
    countries = [c for c in totals.get("countries", []) if c]
    return {
        "mode": "pipeline", "note": "Kafka → Spark Streaming → MongoDB",
        "ev": ev, "ar": ar, "total": totals.get("total", 0),
        "sev": dict(grouped("severity")), "cat": dict(grouped("category")),
        "countries": grouped("country", [{"$limit": 8}]),
        "countries_n": len(countries), "avg_tone": totals.get("tone") or 0.0,
        "hourly": pd.DataFrame([{"hour": d["_id"]["h"], "category": d["_id"]["c"],
                                 "events": d["n"]} for d in hourly_rows]),
        "alerts": alerts, "newest": ev.time.iloc[0] if not ev.empty else "",
    }


@st.cache_data(ttl=600, show_spinner="Downloading real GDELT data (cached for 10 minutes)…")
def _fallback_raw(window_h):
    from concurrent.futures import ThreadPoolExecutor
    files = min(window_h * 4, 32)          # cap: latest ~8 h, fetched in parallel
    with ThreadPoolExecutor(max_workers=2) as pool:   # events + headlines together
        events = pool.submit(fetch_events, files)
        headlines = pool.submit(fetch_headlines)
        return events.result(), headlines.result()


def load_fallback(window_h, search, cats, sevs):
    events, headlines = _fallback_raw(window_h)
    ev = _frame(events, EVENT_COLS)
    ar = _frame(headlines, ARTICLE_COLS)
    if cats:
        ev, ar = ev[ev.category.isin(cats)], ar[ar.category.isin(cats)]
    if sevs:
        ev = ev[ev.severity.isin(sevs)]
    if search:
        ev = ev[ev.location.str.contains(search, case=False, regex=False)]
        ar = ar[ar.title.str.contains(search, case=False, regex=False)]
    # Spike alerts from the hourly series we actually downloaded.
    alerts = []
    if not ev.empty:
        hours = sorted(ev.time.str[:10].unique())
        counts = (ev.assign(hour=ev.time.str[:10])
                  .groupby(["category", "hour"]).size().unstack(fill_value=0)
                  .reindex(columns=hours, fill_value=0))
        alerts = spike_alerts({c: counts.loc[c].tolist() for c in counts.index})
    note = ("direct GDELT download — pipeline not connected"
            + (f"; showing latest ~8 h of the {window_h} h window" if window_h > 8 else ""))
    return _summarise(ev, ar, alerts, "fallback", note)


# --------------------------------------------------------------------------
# UI sections
# --------------------------------------------------------------------------

def feed_cards(data, n=50):
    """Headlines if we have them; otherwise the latest events (never blank)."""
    ar, ev = data["ar"], data["ev"]
    if not ar.empty:
        for a in ar.head(n).itertuples():
            card(a.title, f"{a.domain} · {a.country} · {when(a.time)}", a.url,
                 CAT.get(a.category, "#35a7d6"), a.category.upper())
    elif not ev.empty:
        st.caption("Headline API unavailable right now — showing latest GDELT events.")
        for e in ev.head(n).itertuples():
            card(f"{e.category} event — {e.location or e.country}",
                 f"{e.articles} articles · {when(e.time)}", e.url,
                 SEV.get(e.severity, "#35a7d6"), e.severity.upper())
    else:
        st.info("No records match these filters yet.")


def brief(data):
    """Auto-generated situation brief — arithmetic on the aggregates, no AI claims."""
    if not data["total"]:
        return "No events in this range yet."
    top_cat, top_n = max(data["cat"].items(), key=lambda kv: kv[1])
    hot = data["sev"].get("Critical", 0) + data["sev"].get("High", 0)
    parts = [f"<b>{top_cat}</b> dominates coverage with <b>{top_n:,}</b> events "
             f"({100 * top_n / data['total']:.0f}% of the window)."]
    if data["countries"]:
        c, n = data["countries"][0]
        parts.append(f"Most reported location country: <b>{esc(c)}</b> ({n:,} events).")
    parts.append(f"<b>{hot:,}</b> events are Critical/High severity "
                 f"({100 * hot / data['total']:.0f}%). Average news tone is "
                 f"<b>{data['avg_tone']:.1f}</b> "
                 f"({'negative/hostile' if data['avg_tone'] < 0 else 'positive/cooperative'}).")
    hourly = data["hourly"]
    if not hourly.empty and hourly.hour.nunique() >= 6:
        hours = sorted(hourly.hour.unique())
        recent = hourly[hourly.hour.isin(hours[-3:])].groupby("category").events.sum()
        before = hourly[hourly.hour.isin(hours[-6:-3])].groupby("category").events.sum()
        rising = [(c, recent.get(c, 0) / max(before.get(c, 0), 1)) for c in recent.index]
        cat, ratio = max(rising, key=lambda kv: kv[1])
        if ratio >= 1.2:
            parts.append(f"Fastest rising: <b>{esc(cat)}</b>, "
                         f"<b>{ratio:.1f}×</b> its previous 3-hour rate.")
    return " ".join(parts)


def velocity_chart(data, height=230):
    hourly = data["hourly"]
    if hourly.empty:
        st.caption("Not enough hourly data yet.")
        return
    t = hourly.assign(hour=pd.to_datetime(hourly.hour, format="%Y%m%d%H"))
    fig = px.area(t, x="hour", y="events", color="category", color_discrete_map=CAT)
    fig.update_traces(line=dict(width=1.2))
    st.plotly_chart(style(fig, height), use_container_width=True,
                    config={"displayModeBar": False})


def dashboard_page(data):
    ev, ar = data["ev"], data["ar"]
    left, mid, right = st.columns([1.05, 2.65, 1.15])

    with left:
        with st.container(border=True):
            panel("◉ LIVE FEED", f"{len(ar):,} headlines" if not ar.empty else "events")
            with st.container(height=735):
                feed_cards(data, 60)

    with mid:
        with st.container(border=True):
            panel("GLOBAL SITUATION", "marker = event · size = article count · click a marker")
            fig, plotted = world_map(ev)
            pick = st.plotly_chart(fig, use_container_width=True, on_select="rerun",
                                   key="map", config={"displayModeBar": False,
                                                      "scrollZoom": True})
            st.caption(f"Plotting {plotted:,} of {data['total']:,} events in window "
                       "(highest article coverage first). Locations are GDELT's "
                       "machine-coded estimates.")
        with st.container(border=True):
            points = (pick or {}).get("selection", {}).get("points", [])
            chosen = ev[ev.id == str(points[0].get("customdata"))] if points else \
                ev[ev.severity.isin(["Critical", "High"])].nlargest(4, "articles")
            panel("PRIORITY EVENTS" if not points else "SELECTED EVENT",
                  "Critical/High, most covered" if not points else "")
            if chosen.empty:
                st.caption("No Critical/High events in this range.")
            cols = st.columns(2)
            for i, e in enumerate(chosen.head(4).itertuples()):
                with cols[i % 2]:
                    card(f"{e.category} — {e.location or e.country}",
                         f"{when(e.time)} · {e.articles} articles · tone {e.tone:.1f} · source ↗",
                         e.url, SEV.get(e.severity, "#35a7d6"), e.severity.upper())

    with right:
        with st.container(border=True):
            panel("INTELLIGENCE BRIEF", "auto-generated from aggregates")
            st.markdown(f'<div class="brief">{brief(data)}</div>', unsafe_allow_html=True)
        with st.container(border=True):
            panel("⚠ COVERAGE ALERTS", "≥50/hr and ≥1.5× usual rate")
            if data["alerts"]:
                for a in data["alerts"]:
                    card(f"{a['topic']}: {a['count']} events in one hour",
                         f"usual {a['baseline']}/hr" +
                         (f" · {when(a['time'])}" if a.get("time") else ""),
                         color=SEV["Critical"], tag="SPIKE")
            else:
                st.caption("No sudden increases detected in this range.")
        with st.container(border=True):
            panel("TOP COUNTRIES", "event location")
            bars(data["countries"])
        with st.container(border=True):
            panel("CATEGORY MIX")
            bars(sorted(data["cat"].items(), key=lambda kv: -kv[1]), CAT)
        with st.container(border=True):
            panel("TRENDING TERMS", "in headlines")
            terms = trending_terms(ar.title.tolist()) if not ar.empty else []
            if terms:
                st.markdown("".join(f'<span class="chip">{esc(w)} <b>{n}</b></span>'
                                    for w, n in terms), unsafe_allow_html=True)
            else:
                st.caption("No headlines loaded to mine for terms.")

    with st.container(border=True):
        panel("COVERAGE VELOCITY", "events per hour by category")
        velocity_chart(data)


def news_page(data):
    ar = data["ar"]
    left, right = st.columns([1.5, 1])
    with left:
        with st.container(border=True):
            panel("RELATED STORIES", "grouped by shared headline words (Jaccard ≥ 0.35)")
            groups = cluster_headlines(ar.to_dict("records")) if not ar.empty else []
            if not groups:
                st.caption("No headline clusters yet — need more headlines.")
            for g in groups:
                with st.expander(f"{g[0]['title']}  ·  {len(g)} articles"):
                    for a in g:
                        card(a["title"], f"{a['domain']} · {a['country']}", a["url"],
                             CAT.get(a["category"], "#35a7d6"), a["category"].upper())
    with right:
        with st.container(border=True):
            panel("LATEST HEADLINES")
            with st.container(height=700):
                feed_cards(data, 80)


def timeline_page(data):
    with st.container(border=True):
        panel("EVENT TIMELINE", "coverage over time, then newest events")
        velocity_chart(data, 280)
    cols = st.columns(2)
    for i, e in enumerate(data["ev"].head(60).itertuples()):
        with cols[i % 2]:
            card(f"{e.category} — {e.location or e.country}",
                 f"{when(e.time)} · {e.articles} articles · source ↗", e.url,
                 SEV.get(e.severity, "#35a7d6"), e.severity.upper())


def analytics_page(data):
    ev, ar = data["ev"], data["ar"]
    a, b, c = st.columns(3)
    with a:
        with st.container(border=True):
            panel("EVENTS BY CATEGORY")
            if data["cat"]:
                fig = px.bar(x=list(data["cat"]), y=list(data["cat"].values()),
                             color=list(data["cat"]), color_discrete_map=CAT)
                fig.update_layout(showlegend=False, xaxis_title="", yaxis_title="events")
                st.plotly_chart(style(fig, 300), use_container_width=True,
                                config={"displayModeBar": False})
    with b:
        with st.container(border=True):
            panel("SEVERITY MIX", "our rule on Goldstein score")
            if data["sev"]:
                fig = go.Figure(go.Pie(labels=list(data["sev"]),
                                       values=list(data["sev"].values()), hole=0.55,
                                       marker=dict(colors=[SEV[s] for s in data["sev"]])))
                st.plotly_chart(style(fig, 300), use_container_width=True,
                                config={"displayModeBar": False})
    with c:
        with st.container(border=True):
            panel("PUBLISHER COUNTRIES", "of headlines")
            if not ar.empty and (ar.country != "").any():
                bars([(k, int(v)) for k, v in
                      ar[ar.country != ""].country.value_counts().head(10).items()])
            else:
                st.caption("No headlines loaded.")
    with st.container(border=True):
        panel("HISTORICAL RESULTS", "Spark batch job → Parquet (HDFS module)")
        shown = False
        for name in ("by_country", "by_category", "by_hour"):
            files = sorted(glob.glob(f"output/batch/{name}/*.parquet"))
            if files:
                shown = True
                st.caption(name.replace("_", " ").title())
                st.dataframe(pd.read_parquet(files[0]).head(15), use_container_width=True)
        if not shown:
            st.info("Run the historical module (see README) to fill this section. "
                    "The live dashboard above does not depend on it.")
    with st.container(border=True):
        panel("HOW TO READ THE LABELS", "methodology")
        st.markdown(
            "- Events, locations and article counts come from **GDELT** — nothing is simulated.\n"
            "- GDELT is machine-coded from news, so some events/locations are wrong; "
            "this is coverage monitoring, not fact-checking.\n"
            "- **Category** = CAMEO event root code. **Severity** = our rule on the "
            "Goldstein score (≤−9 Critical, ≤−5 High, <0 Medium, else Low).\n"
            "- Headline category = the search query that found it; headline country = publisher's.\n"
            "- **Alert** = a category reaches ≥50 events in an hour at ≥1.5× its usual hourly rate.")


# --------------------------------------------------------------------------
# Page shell
# --------------------------------------------------------------------------

controls = st.columns([2.2, 1.3, 1.8, 1.6, 1.3])
page = controls[0].radio("View", ["Dashboard", "News Feed", "Event Timeline", "Analytics"],
                         horizontal=True)
window_label = controls[1].radio("Time window", ["24h", "48h", "7 days"], horizontal=True)
search = controls[2].text_input("Search headlines / locations", placeholder="e.g. Pakistan, election…")
cats = controls[3].multiselect("Categories", list(CAT))
sevs = controls[4].multiselect("Event severity", list(SEV))
WINDOW_H = {"24h": 24, "48h": 48, "7 days": 168}[window_label]


@st.fragment(run_every="60s")
def body():
    now = datetime.now(timezone.utc)
    since = (now - timedelta(hours=WINDOW_H)).strftime(FMT)
    data = (load_mongo(since, search.strip(), tuple(cats), tuple(sevs))
            if mongo_ready(since)
            else load_fallback(WINDOW_H, search.strip(), tuple(cats), tuple(sevs)))

    age_min = None
    if data["newest"]:
        age_min = (now.replace(tzinfo=None)
                   - datetime.strptime(data["newest"], FMT)).total_seconds() / 60
    live = age_min is not None and age_min < 45
    mode_badge = ("PIPELINE · KAFKA → SPARK → MONGO" if data["mode"] == "pipeline"
                  else "FALLBACK · DIRECT GDELT")
    st.markdown(
        f'<div class="topbar"><div class="logo">WORLD<span>INTEL</span></div>'
        f'<div class="sub">GLOBAL NEWS INTELLIGENCE &amp; EVENT DETECTION</div>'
        f'<span class="badge"><span class="dot"></span><b>{"LIVE" if live else "DELAYED"}</b>'
        f' · latest event {esc(when(data["newest"])) if data["newest"] else "—"}</span>'
        f'<span class="badge{" warn" if data["mode"] != "pipeline" else ""}">'
        f'<b>{mode_badge}</b></span>'
        f'<span class="badge">{now:%a %d %b %Y · %H:%M} UTC</span>'
        f'<span class="badge">SOURCE · GDELT 2.0</span></div>',
        unsafe_allow_html=True)
    st.caption(f"Data: {data['note']}. Real GDELT records, machine-coded and not "
               "fact-checked. Refreshes every 60 s.")

    sev = data["sev"]
    kpis = [("EVENTS IN WINDOW", f"{data['total']:,}", "#2ee6a8"),
            ("CRITICAL", f"{sev.get('Critical', 0):,}", SEV["Critical"]),
            ("HIGH", f"{sev.get('High', 0):,}", SEV["High"]),
            ("COUNTRIES", f"{data['countries_n']:,}", "#35a7d6"),
            ("HEADLINES", f"{len(data['ar']):,}", "#9b8cff"),
            ("AVG TONE", f"{data['avg_tone']:.1f}", "#f2cc45")]
    st.markdown('<div class="kpis">' + "".join(
        f'<div class="kpi" style="border-top-color:{c}"><div class="v">{v}</div>'
        f'<div class="l">{label}</div></div>' for label, v, c in kpis) + "</div>",
        unsafe_allow_html=True)

    if data["total"] == 0:
        st.warning("No events match yet. If the pipeline just started, give the "
                   "producer/stream a few minutes; otherwise widen the window or "
                   "clear the filters.")
        return
    {"Dashboard": dashboard_page, "News Feed": news_page,
     "Event Timeline": timeline_page, "Analytics": analytics_page}[page](data)
    st.markdown('<div class="foot">WORLDINTEL · GDELT → Kafka → Spark Structured '
                'Streaming → MongoDB/Parquet → Streamlit · Historical: HDFS → '
                'MapReduce + Spark RDD/DataFrame/SQL → Parquet. '
                'Severity/category/alert rules are documented in Analytics → '
                'How to read the labels.</div>', unsafe_allow_html=True)


body()
