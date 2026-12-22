# Technical Specification & Architecture Blueprint: Hybrid AI Antifraud Engine

## 1. Executive Summary & System Vision
Build a self-contained, plug-and-play ("out-of-the-box") real-time antifraud and risk-scoring engine designed for iGaming, fintech, and high-throughput transactional platforms. 

### Core Architectural Principles
* **Single Binary Core (Zero External Dependencies by Default):** The primary decision engine and Admin UI compile into a single Go binary (~25–40 MB) using embedded storage (`BadgerDB`) and embedded frontend assets (`//go:embed`).
* **Tiered Horizontal Scalability:** Storage layers are abstracted behind clean Go interfaces, allowing seamless configuration-driven upgrades from local `BadgerDB` (Tier 1) to distributed `Redis` + `PostgreSQL` + `ClickHouse` (Tier 3) without altering core business logic.
* **Hybrid Decision Pipeline (Rules + ML + LLM):**
  * **Deterministic Rules (`expr`):** Ultra-fast (< 0.1 ms) hard filters for known fraud patterns.
  * **Hot Path ML (Native Go Inference):** Synchronous (< 2 ms) tabular anomaly detection (`Isolation Forest`) and supervised gradient boosting (`LightGBM` via `leaves` or codegen) running inside the Go process without CGO overhead.
  * **Cold Path AI (Asynchronous Workers):** Background LLM analysis for `MANUAL_REVIEW` cases, natural-language rule generation, and cluster discovery.
* **Closed-Loop Active Learning (Human-in-the-Loop):** Built-in Admin UI workflow to solve the "Cold Start Problem" by progressing safely from `SHADOW` -> `ADVISORY` -> `ACTIVE` model modes through operator labeling.

---

## 2. System Architecture & Data Flow

```text
                       [ Incoming Event (HTTP / gRPC / Kafka) ]
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                        HOT PATH CORE (Go Single Binary, < 5ms)                    |
|                                                                                   |
|  1. Feature Extraction  ---> [ StateStore Interface: BadgerDB | Redis ]           |
|     (Counters, sliding windows, ratios, velocity, device/IP graphs)               |
|                                          |                                        |
|  2. Hot ML Scorer       ---> [ Native Go Inference: leaves / Codegen ]            |
|     (Runs Isolation Forest / LightGBM -> returns ml_score [0.0..1.0])             |
|                                          |                                        |
|  3. Rule Engine (expr)  ---> Combines deterministic rules + ml_score + weights    |
|     (Applies Mode: SHADOW | ADVISORY | ACTIVE)                                    |
+-----------------------------------------------------------------------------------+
          |                                                       |
          | (Synchronous Response: ALLOW / BLOCK / MANUAL_REVIEW) | (Non-blocking Ring Buffer)
          v                                                       v
  [ Client Platform ]                              [ Async Batch Writer Worker ]
                                                                  |
                                                                  v
                                    [ EventSink Interface: BadgerDB | SQLite | ClickHouse ]
                                                                  |
                         +----------------------------------------+----------------------------------------+
                         |                                                                                 |
                         v                                                                                 v
     [ Admin UI & Review Queue (Embedded Go + SPA) ]                           [ Cold Path Workers (Optional Python/Go) ]
     * Operator labels MANUAL_REVIEW (Fraud=1 / Legit=0)                       * LLM Risk Analyst (summarizes grey-zone cases)
     * Adjusts rule/ML weights & model modes                                   * ML Trainer Worker (Isolation Forest -> LightGBM)
     * Triggers retraining & validates Quality Gate                            * Hot-reloads new model file into Go Core
```

---

## 3. Tiered Storage Abstraction (Scalability Blueprint)

To support both effortless single-binary deployment and enterprise highload, split persistence into two distinct Go interfaces:

### 3.1 Go Storage Interfaces (`internal/storage`)

```go
package storage

import (
	"context"
	"time"
)

// StateStore handles low-latency (< 1ms) mutable player state, velocity counters, and sliding windows.
type StateStore interface {
	IncrementCounter(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
	GetCounter(ctx context.Context, key string) (int64, error)
	UpdatePlayerProfile(ctx context.Context, playerID string, delta FeatureDelta) error
	GetFeatureVector(ctx context.Context, playerID string) ([]float64, map[string]any, error)
	Close() error
}

// EventSink handles high-throughput asynchronous decision logs, manual review queues, and ground-truth labels.
type EventSink interface {
	WriteBatch(ctx context.Context, records []DecisionRecord) error
	FetchReviewQueue(ctx context.Context, limit int, offset int) ([]DecisionRecord, error)
	SubmitLabel(ctx context.Context, eventID string, label int, reviewerID string, notes string) error
	ExportTrainingDataset(ctx context.Context, labeledOnly bool, limit int) ([]TrainingRow, error)
	Close() error
}
```

### 3.2 Deployment Tiers Matrix

| Tier | Target Load | `StateStore` Implementation | `EventSink` Implementation | Deployment Topology |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1: Starter** | Up to ~500 RPS | `BadgerDB` (in-process KV with TTL) | `BadgerDB` (prefixed `log:` + 30d TTL) or pure-Go `SQLite` | Single binary (`./antifraud-engine`) |
| **Tier 2: Growth** | 500 – 3,000 RPS | `Redis` / `Dragonfly` | `PostgreSQL` | Multiple Go replicas + shared DBs |
| **Tier 3: Enterprise** | 3,000 – 50,000+ RPS | `Redis Cluster` | `PostgreSQL` (Review UI) + `ClickHouse` (Analytics/ML) | Distributed cluster + dedicated ML/LLM workers |

### 3.3 Asynchronous Ring Buffer
* Hot path goroutines **never** block on `EventSink` I/O.
* Decisions are pushed into a buffered channel (`chan DecisionRecord`, capacity e.g. `10000`).
* A background flusher commits records in batches (e.g., every `500` items or `1s`).

---

## 4. Machine Learning & MLOps Lifecycle (Solving Cold Start)

### 4.1 Model Execution Modes (Hot Core Configuration)
Every loaded ML model runs under an explicit operational mode controlled via Admin UI / config:
1. **`SHADOW`:** Model computes `ml_score` and logs it to `EventSink`, but its weight in final decision rules is `0.0`. Safe for newly trained models.
2. **`ADVISORY`:** Model cannot trigger `HARD_BLOCK`. If `ml_score > advisory_threshold`, the event is routed to `MANUAL_REVIEW` for human verification. Used during initial `Isolation Forest` phase.
3. **`ACTIVE`:** Model contributes directly to the final risk score (`final_score = rules_score * w_rules + ml_score * w_ml`) and can trigger automated blocks.

### 4.2 Two-Stage Model Progression
* **Phase 1: Unsupervised Anomaly Detection (`Isolation Forest`)**
  * *When:* Day 7+ (once baseline traffic logs exist, before confirmed fraud labels are collected).
  * *Mechanism:* Isolates statistical outliers using short random tree paths. Operates strictly in `ADVISORY` mode so legitimate high-rollers (VIPs) are flagged for review rather than auto-banned.
  * *Output:* Surfaces the top 1% most anomalous sessions to the Admin Review Queue to rapidly build a labeled dataset.
* **Phase 2: Supervised Gradient Boosting (`LightGBM` / `XGBoost`)**
  * *When:* Once `>= 200` confirmed fraud cases (`label = 1`) and verified legitimate cases (`label = 0`) accumulate in `EventSink`.
  * *Mechanism:* Learns non-linear interactions across 40–100 behavioral features (bet variance, inter-event time entropy, deposit-to-wager ratio, subnet density) to distinguish malicious bot farms from legitimate VIPs.
  * *Cold-Start Accelerator (Optional):* Python worker can generate synthetic fraud samples by injecting known abuse patterns into clean baseline logs for Day-1 supervised pre-training.

### 4.3 Native Go Inference & Hot Reload
* **No Python on Hot Path:** Python is isolated to the offline `ml-trainer` worker.
* **Go Inference Engine:** Use [`leaves`](https://github.com/dmitryikh/leaves) (pure Go, zero CGO) to execute exported `LightGBM`/`XGBoost` text models directly in Go memory within `0.5–2 ms` (or optionally compile decision trees into generated `.go` source code for `< 50 µs` latency).
* **Atomic Hot Reload:** Go core watches the `/models` directory via `fsnotify` (or an internal admin RPC endpoint) and swaps the active model pointer atomically (`atomic.Pointer[ModelBundle]`) without dropping requests.

---

## 5. Cold Path AI Workers (Asynchronous Intelligence)

Optional background workers consume `MANUAL_REVIEW` events and periodic analytics dumps:
1. **AI Risk Analyst (LLM Summarizer):**
   * Fetches the last 24h of player events, compresses them into structured JSON, and queries an LLM (OpenAI/Anthropic API or local `Ollama`/`vLLM` with Qwen/Llama for data privacy).
   * Attaches a human-readable investigation brief and recommended action directly to the ticket in the Admin UI.
2. **Text-to-Expr Co-Pilot:**
   * Allows risk managers to type natural language policies in the UI, translates them into valid `expr` syntax, and runs historical backtesting against `EventSink` before activation.
3. **Nightly Cluster Discovery:**
   * Runs unsupervised clustering (DBSCAN / embeddings) on recent payouts to detect emerging coordinated fraud rings.

---

## 6. Feature Engineering Schema (Shared Contract)

Both Go feature extraction and Python training must rely on a single versioned feature schema (`features_v1.json`) to prevent training-serving skew:

```json
{
  "schema_version": "v1",
  "features": [
    "account_age_seconds",
    "deposits_count_1h",
    "deposits_sum_24h",
    "withdrawals_count_24h",
    "deposit_to_wager_ratio",
    "bets_count_10m",
    "avg_bet_amount_1h",
    "bet_amount_stddev_1h",
    "avg_odds_1h",
    "inter_bet_interval_mean_sec",
    "inter_bet_interval_stddev_sec",
    "unique_ips_24h",
    "unique_devices_7d",
    "shared_device_accounts_count",
    "is_datacenter_or_proxy_ip"
  ]
}
```

---

## 7. Recommended Repository Structure

```text
antifraud-engine/
├── cmd/
│   └── engine/
│       └── main.go                  # Single-binary entrypoint (API + Hot Core + Embedded UI)
├── internal/
│   ├── api/                         # HTTP/gRPC ingestion & Admin REST API
│   ├── config/                      # YAML/ENV configuration & dynamic weight hot-reload
│   ├── core/
│   │   ├── engine.go                # Main decision orchestrator (< 5ms SLA)
│   │   ├── rules.go                 # expr rule compiler & evaluator
│   │   └── features.go              # Real-time feature vector builder
│   ├── ml/
│   │   ├── scorer.go                # ScorerPlugin interface & atomic hot-reload manager
│   │   ├── leaves_runner.go         # Pure-Go LightGBM/XGBoost inference wrapper
│   │   └── iforest_runner.go        # Pure-Go Isolation Forest inference runner
│   ├── storage/
│   │   ├── interfaces.go            # StateStore & EventSink contracts
│   │   ├── badger/                  # Tier 1 embedded KV implementation
│   │   ├── redis/                   # Tier 2/3 distributed StateStore
│   │   ├── postgres/                # Tier 2/3 Review Queue & Ground Truth store
│   │   └── clickhouse/              # Tier 3 high-volume analytical EventSink
│   └── worker/
│       └── batch_flusher.go         # Non-blocking ring buffer consumer
├── web/                             # Admin UI (React/Vite) -> compiled to web/dist & embedded
│   └── src/
│       ├── pages/ReviewQueue.tsx    # Human-in-the-loop labeling & LLM insights
│       ├── pages/RulesEditor.tsx    # expr rules & Text-to-Expr co-pilot
│       └── pages/ModelControl.tsx   # Mode switcher (Shadow/Advisory/Active), weights, retrain trigger
├── ml-trainer/                      # Optional Python MLOps Worker (Dockerized)
│   ├── requirements.txt             # lightgbm, scikit-learn, pandas, numpy, fastapi
│   ├── train.py                     # Auto-selects IsolationForest (<200 labels) vs LightGBM (>=200)
│   ├── evaluate.py                  # Holdout validation & Quality Gate metrics
│   └── llm_analyst.py               # Cold-path async investigator worker
├── configs/
│   ├── config.starter.yaml          # Tier 1 single-binary config (BadgerDB)
│   └── config.enterprise.yaml       # Tier 3 distributed config (Redis + PG + ClickHouse)
├── docker-compose.yml               # Full-stack bundle (Go Engine + optional ML/LLM workers)
└── Makefile                         # Build frontend, embed assets, compile single Go binary
```

---

## 8. Phased Implementation Roadmap for AI Coding Agent

* **Step 1: Core Go Engine & Tier 1 Storage (`BadgerDB`)**
  * Define `StateStore`, `EventSink`, and `DecisionRecord` structs.
  * Implement `BadgerDB` backend with TTL support and async batch flusher.
  * Implement `expr` rule evaluator and real-time feature vector extraction (`features_v1`).
* **Step 2: Native ML Inference & Model Lifecycle**
  * Implement `ScorerPlugin` with `SHADOW`, `ADVISORY`, and `ACTIVE` modes.
  * Integrate `leaves` for pure-Go model execution and `fsnotify` for zero-downtime model hot-reload.
* **Step 3: Admin UI & Active Learning API**
  * Build REST endpoints for `ReviewQueue` (fetch grey-zone events, submit `0`/`1` labels), dynamic weights/modes update, and training triggers.
  * Build lightweight SPA frontend and embed into Go binary via `//go:embed`.
* **Step 4: Python ML Trainer & Quality Gate**
  * Implement `ml-trainer/train.py` supporting automatic fallback between `IsolationForest` and `LightGBM` based on labeled sample count, exporting validated model artifacts + evaluation metrics JSON.
* **Step 5: Enterprise Storage Adapters & Cold Path LLM**
  * Add `Redis`, `PostgreSQL`, and `ClickHouse` adapters implementing `StateStore` and `EventSink`.
  * Add optional async LLM Risk Analyst worker for `MANUAL_REVIEW` enrichment.
