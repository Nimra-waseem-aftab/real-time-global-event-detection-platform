# WORLDINTEL — Global News Intelligence & Event Detection Platform

A Big Data semester project that monitors world news like an intelligence desk:
a dark, three-panel dashboard (live feed · world event map · intelligence
brief) over **real GDELT data**, backed by a Kafka → Spark Structured
Streaming → MongoDB pipeline for near-real-time monitoring and an
HDFS → MapReduce + Spark batch module for historical analytics.

Nothing on the dashboard is simulated. The screen always says which mode it
is in: **PIPELINE** (Kafka → Spark → MongoDB) or **FALLBACK** (direct GDELT
download, used automatically if the pipeline is not running).

## Quick start

### Option A — dashboard only, no Docker (2 minutes, demo-safe)

```powershell
.\run-dashboard-only.ps1
```

Opens http://localhost:8501 in fallback mode: the latest ~8 hours of GDELT
events downloaded in parallel and cached for 10 minutes, plus live headlines.

### Option B — full live pipeline (the actual Big Data system)

Needs Docker Desktop running with ~6 GB RAM available.

```powershell
.\run-live.ps1
# = docker compose up -d --build producer stream dashboard
```

Open http://localhost:8501. The first load takes a few minutes: the producer
backfills 26 hours of GDELT event files (~75k events) so spike detection has
a baseline, Spark streams them into MongoDB, and the dashboard switches
itself from FALLBACK to PIPELINE once MongoDB has data.

```powershell
docker compose logs -f producer stream   # watch it work
docker compose stop producer stream      # pause ingestion (data is kept)
```

### Option C — historical module (HDFS + MapReduce + Spark batch)

Stop the live module first so the laptop carries one stack at a time:

```powershell
docker compose stop producer stream
.\run-historical.ps1
```

That downloads 1 day of GDELT files (96 files; use `download.py 2` for 2 days on a bigger machine), uploads them to HDFS, runs the
MapReduce country counter, then the Spark RDD → DataFrame → SQL batch job.
Results land in `output/batch/` as Parquet and appear on the dashboard's
Analytics page. HDFS UI: http://localhost:9870 · Jupyter: http://localhost:8888

### Option D — Streamlit Community Cloud (public dashboard link)

Deploy from this GitHub repository with main file `app/dashboard.py` and
secret `WORLDINTEL_FORCE_FALLBACK = "1"`. Streamlit Cloud cannot run the
Kafka/Spark/MongoDB/HDFS Docker stack, so the hosted app runs in clearly
labelled **FALLBACK** mode (direct real GDELT download). The full Big Data
pipeline (PIPELINE mode) runs locally with Docker as in Option B.

## Architecture

```
LIVE (near-real-time)
  GDELT event files (every 15 min) ─┐
  GDELT DOC API headlines ──────────┤
                                    ▼
                              producer.py ──► Kafka topics: events, articles
                                                    │
                                                    ▼
                                        Spark Structured Streaming (stream.py)
                                          dedupe by id · spike alerts
                                                    │
                                    ┌───────────────┴───────────────┐
                                    ▼                               ▼
                                MongoDB                          Parquet
                          (events/articles/alerts)         output/stream/
                                    │
                                    ▼
                          Streamlit dashboard (dashboard.py)
                          aggregations run in MongoDB, not the browser

HISTORICAL (batch)
  download.py ─► data/*.CSV ─► HDFS /raw ─┬─► MapReduce (mapper/reducer.py)
                                          └─► Spark RDD → DataFrame → SQL (batch.py)
                                                    │
                                                    ▼
                                            Parquet output/batch/
```

## How the proposal maps to the code

| Proposal objective | Where it lives |
| --- | --- |
| Collect historical + recent GDELT data | `app/download.py`, `app/producer.py` |
| Store large datasets in HDFS | `namenode` + 3 `datanode` services, `/raw` |
| MapReduce aggregation | `app/mapper.py` + `app/reducer.py` (events per country) |
| Spark RDD cleaning/dedup | `app/batch.py` RDD stage |
| Spark DataFrame + SQL analytics | `app/batch.py` queries → Parquet |
| Kafka ingestion | `producer.py` → `events` / `articles` topics |
| Spark Structured Streaming | `app/stream.py` (60 s micro-batches, checkpointed) |
| MongoDB records + alerts | `events`, `articles`, `topic_alerts` collections |
| Trending topics / event detection | trending terms + headline clustering (`app/common.py`) |
| Spike alerts | ≥50 events/hr at ≥1.5× usual rate (`stream.py`, tested in `tests/`) |
| Dashboard | `app/dashboard.py` — feed, map, brief, alerts, analytics |

## What the labels mean (say this in the viva)

- Events, locations and article counts come from **GDELT**. Nothing is simulated.
- GDELT is machine-coded from news, so some events and locations are wrong.
  This is coverage monitoring, not fact-checking.
- **Category** comes from the CAMEO event root code; **severity** is our rule
  on the Goldstein score (≤ −9 Critical, ≤ −5 High, < 0 Medium, else Low).
- Headline category is the search query that found it; headline country is
  the publisher's country, not necessarily where the story happened.
- **Alert:** a category reaches ≥50 events in an hour at ≥1.5× its usual
  hourly rate, after at least 6 hours of baseline history.
- The "Intelligence Brief" is arithmetic on the aggregates (shares, top
  country, fastest-rising category) — no AI model is claimed.

More viva Q&A: [docs/VIVA.md](docs/VIVA.md). Step-by-step teacher demo:
[docs/DEMO_GUIDE.md](docs/DEMO_GUIDE.md), plus a Jupyter notebook at
`notebooks/worldintel_demo.ipynb` (open it in the jupyter container).

## Why it is efficient

- **Producer:** remembers downloaded files, gzip-compresses Kafka messages,
  batches sends; backfill happens once, then only new 15-minute files.
- **Streaming:** bounded micro-batches (`maxOffsetsPerTrigger`), 4 shuffle
  partitions instead of Spark's default 200, dedupe + MongoDB upserts so
  replays never double-count, coalesced Parquet writes (no tiny-file spam).
- **Dashboard:** counts/charts are MongoDB aggregation pipelines (server-side);
  the browser gets at most ~3,000 events / 400 headlines, the map plots the
  1,400 highest-coverage points, results cache for 45 s, and bars/chips are
  plain HTML instead of extra chart widgets. Fallback downloads 32 GDELT
  files in parallel and caches them for 10 minutes.
- **Docker:** healthchecks so services start in order, named volumes so
  Kafka/MongoDB data survives restarts (HDFS is reformatted per container;
  the historical script re-uploads and recomputes), memory limits per container.

## Tests

```powershell
python -m unittest discover -s tests -v
```

Covers GDELT row parsing, category/severity boundaries, trending terms,
headline clustering and spike detection. No network or Docker needed.

## Troubleshooting

- **PowerShell says the script "is not digitally signed"** — run
  `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` in the same
  window first, then rerun the script. It only affects that window.
- **pip tries to compile pandas and fails looking for Visual Studio** — your
  Python is newer than the package versions allow. `requirements.txt` uses
  version ranges so pip picks a prebuilt wheel for Python 3.11+; if you hit
  this with an older copy, delete the `.venv` folder and rerun the launcher.
- **`stream` restarting with `spark-submit: command not found`** — the
  Jupyter image entrypoint drops root to the jovyan user via sudo and loses
  PATH. The compose file therefore does not set `user: root` on `stream`
  and calls `/usr/local/spark/bin/spark-submit` by full path.
- **Namenode exits with `InconsistentFSStateException`** — do not mount a
  named volume over `/tmp/hadoop/dfs/name`; a fresh volume is root-owned and
  the namenode cannot access it. Let the image format its own directory.
- **Dashboard port 8501 already in use** — an earlier dashboard-only
  Streamlit is still running. Stop it (Ctrl+C in its window) or kill the
  listener: `Get-NetTCPConnection -LocalPort 8501 -State Listen | ForEach-Object { Stop-Process -Id $_.OwningProcess -Force }`
- **MapReduce and Python** — the stock `apache/hadoop` image (CentOS 7) has
  no Python at all, so Hadoop Streaming runs `app/mapper.sh`/`app/reducer.sh`
  (awk versions of the same logic). `app/mapper.py`/`app/reducer.py` are the
  Python versions demonstrated in the notebook; both produce identical output.
- **`stream` restart-looping with `UnknownTopicOrPartitionException`** — the
  `articles` Kafka topic does not exist yet (headline API returned nothing,
  so the producer never sent an article and the topic was never created).
  The producer now creates both topics at startup. Manual fix:
  `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic articles --partitions 1 --replication-factor 1`
  then `docker compose restart stream`.
- **Dashboard says FALLBACK** — MongoDB has no events yet. Check
  `docker compose logs -f producer stream`; give the first backfill a few
  minutes. The dashboard switches to PIPELINE by itself.
- **Headlines empty / 429 in logs** — the GDELT DOC API allows ~1 request per
  5 seconds per IP. The producer paces itself and retries next cycle; the
  feed panel shows latest events meanwhile.
- **Port already in use (8501/9092/27017/9870/8888)** — stop the other app or
  change the left-hand port number in `docker-compose.yml`.
- **Docker is slow / out of memory** — run live and historical modules
  separately (stop one before starting the other), and give Docker Desktop
  ~6 GB RAM in Settings → Resources.
- **Map looks sparse** — widen the time window or clear category/severity
  filters; the caption under the map says how many events are plotted.
- **Start completely fresh** — `docker compose down -v` deletes the named
  volumes (Kafka and MongoDB data) as well as the containers.

## Project layout

```
app/
  common.py     GDELT parsing, labels, trending/clustering/spike logic (shared)
  producer.py   GDELT -> Kafka
  stream.py     Kafka -> Spark Structured Streaming -> MongoDB + Parquet + alerts
  download.py   historical GDELT files -> data/
  mapper.py     MapReduce mapper (events per country)
  reducer.py    MapReduce reducer
  batch.py      HDFS -> Spark RDD/DataFrame/SQL -> Parquet
  dashboard.py  Streamlit intelligence dashboard (pipeline + fallback modes)
tests/          unit tests for common.py
notebooks/      Jupyter demo notebook (runs in the jupyter container)
docs/VIVA.md    viva questions and honest answers
docs/DEMO_GUIDE.md  what to show your teacher, in order
docker-compose.yml / Dockerfile / Dockerfile.spark / hadoop.env
run-*.ps1       one-command launchers (Windows PowerShell)
```
