# Distributed LRU Cache for URL Shortener (NoSQL Final Project)

## 1) Project Overview
This project implements a distributed cache layer for a URL shortener dataset (100,000 shorturl -> longurl mappings) with:
- Local LRU cache on each node
- Gossip-based cache invalidation between nodes
- PostgreSQL as persistent source of truth
- Zipfian workload generator to simulate real traffic skew

Goal: evaluate cache hit ratio, consistency delay, and failure behavior when one node is down.

## 2) Architecture
- Node A/B/C: Flask services, each has:
  - Local `LRUCache`
  - `GossipManager` for invalidation propagation
  - DB access via `PostgreSQLDatabase` (compatible alias `FakeDatabase`)
- PostgreSQL: stores 100,000 mappings (`urls` table)

Data path:
1. `GET /lookup/<short_url>`:
   - cache hit -> return immediately
   - cache miss -> read DB -> put into cache -> return
2. `POST /update`:
   - update DB
   - publish invalidation event
   - peers receive `/gossip` and evict stale key

## 3) Repository Structure
- `lru_cache.py`: LRU cache implementation and stats
- `gossip.py`: gossip protocol and invalidation events
- `database.py`: PostgreSQL-backed database layer (100K bootstrap)
- `node_server.py`: node HTTP API (`/lookup`, `/update`, `/gossip`, `/stats`)
- `workload.py`: Zipf traffic/workload generation
- `simulation.py`: experiment runner (offline + distributed modes)
- `dashboard.py`: web UI for controlling request volume and workload mix
- `templates/dashboard.html`: dashboard page template
- `static/dashboard.css`: dashboard styling
- `final_report.json`: experiment output summary
- `cache_size_impact.png`: hit ratio chart
- `docker-compose.yml`: PostgreSQL container
- `requirements.txt`: Python dependencies

## 4) Prerequisites
- Python 3.10+
- Docker + Docker Compose
- macOS/Linux terminal

## 5) Setup and Run
### 5.1 Create virtual environment and install deps
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 5.2 Start PostgreSQL
```bash
docker compose up -d
```

### 5.3 Start 3 cache nodes (3 terminals)
Terminal 1:
```bash
source .venv/bin/activate
NODE_ID=node_a PORT=8000 python node_server.py
```

Terminal 2:
```bash
source .venv/bin/activate
NODE_ID=node_b PORT=8001 python node_server.py
```

Terminal 3:
```bash
source .venv/bin/activate
NODE_ID=node_c PORT=8002 python node_server.py
```

### 5.4 Run simulation
Terminal 4:
```bash
source .venv/bin/activate
python simulation.py
```

### 5.5 Run the web dashboard
Open a fifth terminal and run:
```bash
source .venv/bin/activate
python dashboard.py
```

Then open `http://localhost:5001` in your browser. If you want another port, set `DASHBOARD_PORT` before running.
Use the form to control:
- total number of requests
- write ratio of the workload
- concurrency level

The dashboard calls the simulation pipeline directly and writes the result to `final_report.json`.

Notes:
- Default run executes offline Experiment 2 and uses mock values for Experiment 1 and 3.
- To run real distributed Experiment 1 and 3, set env flags:
```bash
source .venv/bin/activate
RUN_DISTRIBUTED_EXPERIMENTS=1 MIN_ACTIVE_NODES=3 python simulation.py
```
- For degraded mode (allow 1 node down):
```bash
source .venv/bin/activate
RUN_DISTRIBUTED_EXPERIMENTS=1 MIN_ACTIVE_NODES=2 python simulation.py
```

## 6) API Endpoints
- `GET /lookup/<short_url>`: lookup URL (cache first)
- `POST /update` body:
```json
{
  "short_url": "s000123",
  "new_long_url": "https://example.com/new",
  "version": 123456789
}
```
- `POST /gossip`: internal gossip event batch
- `GET /stats`: cache + gossip metrics
- `POST /reset_stats`: reset metrics before experiments

## 7) Reproducible Experiments
### Experiment 1: Baseline hit/miss (distributed)
- Cache size: 10,000 entries per node
- Workload: configurable request count, Zipf skew, configurable write ratio
- Output: overall hit ratio + per-node stats

### Experiment 2: Cache-size impact (offline)
- Cache sizes tested: 1%, 5%, 10%, 20%, 30% of dataset
- Output: `cache_size_impact.png` and JSON values

### Experiment 3: Gossip consistency delay (distributed)
- Update key at source node
- Poll target node until new value observed
- Output: consistency delay (ms), stale reads before convergence

## 8) Failure Case Demo Script (3-5 min proof video)
Suggested demo flow:
1. Start DB + 3 nodes, show `/stats` from all nodes.
2. Run distributed simulation (`MIN_ACTIVE_NODES=3`) and show generated report.
3. Kill Node B (Ctrl+C on node_b terminal).
4. Re-run distributed simulation with degraded mode:
```bash
RUN_DISTRIBUTED_EXPERIMENTS=1 MIN_ACTIVE_NODES=2 python simulation.py
```
5. Show system still serves traffic from Node A and C.
6. Trigger update on Node A, observe eventual consistency at active nodes.
7. Restart Node B, show it rejoins and receives fresh data after new requests/invalidations.

Expected behavior when Node B is down:
- Availability: system continues with active nodes.
- Consistency: eventual consistency among active nodes.
- Gossip logs show failed peer sends but no total outage.

## 9) Analysis Guidance (Ozsu and Valduriez mapping)
Use this section in your report to justify design choices:
- Data distribution and replication concerns in distributed DB systems.
- Cache as performance layer reducing read latency and backend load.
- Eventual consistency trade-off for higher availability.
- Inconsistency window measured by propagation delay and stale-read count.
- Fault tolerance under partial failure (node down) and recovery behavior.

## 10) Grading-Oriented Checklist
Before final submission, ensure all items are complete:
- [ ] Project proposal based on lecturer template
- [ ] 2-page design document (architecture + protocol + failure assumptions)
- [ ] Code repository with clear run instructions (this README)
- [ ] Analysis report linked to Ozsu/Valduriez theory
- [ ] 3-5 minute screen recording with failure-case demonstration
- [ ] Final exam presentation preparation
- [ ] Submission form completed (when lecturer releases it)

## 11) Common Troubleshooting
- `ImportError: cannot import name FakeDatabase`
  - Ensure latest `database.py` is used (contains compatibility alias).
- DB connection refused:
  - Verify Docker is running and `docker compose up -d` completed.
- Distributed experiments not running:
  - Set `RUN_DISTRIBUTED_EXPERIMENTS=1`.
- Not enough active nodes:
  - Lower `MIN_ACTIVE_NODES` to `2` for degraded-mode tests.

## 12) Deliverables Folder Suggestion
Recommended folder names for final packaging:
- `proposal/`
- `design-doc/`
- `analysis-report/`
- `proof-video/`

This keeps final submission clean and easy to grade.
