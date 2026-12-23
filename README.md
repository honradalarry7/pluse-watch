# PulseWatch — Real-Time Event Intelligence Pipeline

Finds breaking real-world events (earthquakes, fires, floods, violence, outages, accidents) in a high-volume
stream of public posts, scores each one with **parallel multi-model inference**, groups related reports into
**incidents**, and sends prioritized alerts to a live dashboard in **under a second**.

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/honradalarry7/pluse-watch?quickstart=1)

**▶ Live demo:** https://honradalarry7.github.io/pluse-watch/ (dashboard in demo mode with a simulated stream)

![stack](https://img.shields.io/badge/Kafka-6.2-black) ![go](https://img.shields.io/badge/Go-1.17-00ADD8)
![python](https://img.shields.io/badge/Python-3.9-3776AB) ![pytorch](https://img.shields.io/badge/PyTorch-1.10-EE4C2C)
![spring](https://img.shields.io/badge/Spring%20WebFlux-2.6-6DB33F) ![react](https://img.shields.io/badge/React-17-61DAFB)

## Architecture

```mermaid
flowchart LR
  A[Go ingest<br/>feed replay] -->|raw-events<br/>keyed by city| K[(Kafka)]
  K --> P1[Stream processor x N<br/>dedup · enrich · micro-batch]
  P1 -->|HTTP batch| M[Model service · FastAPI]
  M --> S[TF-IDF + LogReg]
  M --> N[PyTorch EmbeddingBag]
  P1 -->|scored-events| K
  P1 -.->|failures| DLQ[(scored-events-dlq)]
  K --> R[Alert router<br/>Spring WebFlux + Reactor Kafka]
  R -->|SSE| D[React dashboard]
  A & P1 & M & R -.metrics.-> PR[Prometheus] --> G[Grafana]
```

| Service | Tech | Responsibility |
|---|---|---|
| `ingest-go` | Go, kafka-go | Replays a social/news/sensor feed at a set rate; hash-partitions by city to keep per-location ordering |
| `stream-processor` | Python, kafka-python | Consumer-group workers: dedup within a time window, feature enrichment, micro-batching, retries with backoff, dead-letter queue, at-least-once commits |
| `model-service` | FastAPI, PyTorch, scikit-learn | Runs two models **in parallel** (thread pool + `asyncio.gather`), combines them with a weighted ensemble, reports whether the models agree |
| `alert-router` | Java 11, Spring Boot WebFlux, Reactor Kafka | Non-blocking consumer with bounded rate (backpressure), severity scoring, incident clustering (category × city × 10-minute window), channel routing, SSE fan-out |
| `dashboard` | React 17, TypeScript, Vite | Live feed, incident map, latency KPIs; batches render updates to stay smooth under bursts |
| `monitoring` | Prometheus, Grafana | Throughput, per-model latency, end-to-end p95/p99, DLQ/duplicate rates |

### Design notes
- **Parallel ensemble:** the linear model handles lexical precision, while the neural model generalizes over word
  combinations ("concert was *fire*" ≠ a fire). The `agreement` flag between the two models adds to severity.
- **Severity** = event score × category impact + agreement bonus + log(number of corroborating reports), so a single
  vague post stays `low`, and 20 matching reports of gunfire in one city become `critical` → pager.
- **Reliability:** offsets are committed only after the downstream write. Model calls are retried with exponential
  backoff, and anything still failing goes to a DLQ instead of blocking the partition.
- **Scale-out:** topics have 6 partitions. Add `stream-processor` replicas, and Kafka rebalances partitions across them.

## Run the full pipeline in your browser (GitHub Codespaces)

Click **Open in GitHub Codespaces** above. The codespace builds and starts every service automatically
(about 10 minutes on first start). Then open the **Ports** tab and click the globe icon on **3000 � Dashboard**.
Use `docker compose ps` to check status and `docker compose logs -f stream-processor` to watch events flow.
Codespaces is free for personal GitHub accounts within the monthly quota. Stop the codespace when you're done.

## Run it locally (free, no API keys)

Needs Docker with about 6 GB of RAM.

```bash
docker compose up --build
```

| URL | What |
|---|---|
| http://localhost:3000 | Live dashboard |
| http://localhost:8080/api/incidents | Active incidents (JSON) |
| http://localhost:8000/docs | Model service OpenAPI |
| http://localhost:3001 | Grafana → *PulseWatch Pipeline* dashboard |
| http://localhost:9090 | Prometheus |

Try the model directly:

```bash
curl -s localhost:8000/predict -H 'Content-Type: application/json' \
  -d '{"items":[{"id":"1","text":"BREAKING: shots fired near the station in London"},
                {"id":"2","text":"that concert in London was fire tonight"}]}'
```

Speed up the firehose: `RATE_PER_SEC=200 docker compose up -d ingest` · scale out: `docker compose up -d --scale stream-processor=4`

## Data

`data/generate.py` creates a reproducible, license-free training set (`train.csv`) and replay stream
(`stream.jsonl`), including hard negatives ("my inbox is flooded"). To use real crisis data such as
CrisisLex / CrisisNLP, export it to the same `text,label` CSV format and rebuild `model-service`. The models are
trained during the Docker build (`model-service/train.py`), and per-class precision and recall are printed in the build log.

## Online demo (GitHub Pages)

`.github/workflows/pages.yml` builds the dashboard with `VITE_DEMO=true`, which uses an in-browser simulator
that produces the same output as the alert router. To enable it, go to **Settings → Pages → Source: GitHub Actions**,
then push to `main`.

## Project layout

```
ingest-go/          Go Kafka producer
stream-processor/   Python consumer-group workers
model-service/      FastAPI + PyTorch/scikit-learn (train.py, app.py)
alert-router/       Spring Boot WebFlux (Reactor Kafka, SSE)
dashboard/          React + TypeScript (Vite)
monitoring/         Prometheus config, Grafana provisioning
data/               Synthetic data generator + generated datasets
```

## License

MIT © Larry Honrada
