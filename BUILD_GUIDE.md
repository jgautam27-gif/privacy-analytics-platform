# Privacy-Preserving Customer Analytics Platform
## Complete Build Guide — Vibe Coding Edition

---

## Prerequisites

Install these before starting:

```bash
# Python 3.11+
python --version

# Node.js 18+ (for React frontend)
node --version

# Docker Desktop (for Postgres, Redis, Kafka)
docker --version

# pip packages
pip install -r requirements.txt
```

---

## Project Structure

```
privacy-analytics-platform/
├── data-generator/
│   └── generate.py              ← Synthetic data generator
├── ingestion/
│   ├── kafka_producer.py        ← Publishes events to Kafka
│   └── kafka_consumer.py        ← Consumes, scrubs PII, writes to Postgres
├── ml-pipeline/
│   ├── segmentation.py          ← K-means customer segmentation
│   └── anomaly_detection.py     ← Z-score anomaly detection on feedback
├── privacy-layer/
│   └── privacy.py               ← DP noise, RBAC, audit logging, caching
├── api/
│   └── main.py                  ← FastAPI application
├── frontend/                    ← React dashboard (you'll create this)
├── scripts/
│   └── init.sql                 ← Database schema
├── docker-compose.yml           ← Infrastructure services
├── requirements.txt
└── README.md
```

All files marked ← are already created and included in this package.

---

## PHASE 1: Infrastructure Setup (30 minutes)

### Step 1.1 — Start Docker services

```bash
cd privacy-analytics-platform
docker-compose up -d
```

Verify everything is running:

```bash
docker-compose ps
# Should show: postgres, redis, zookeeper, kafka — all "Up"

# Test Postgres connection
psql -h localhost -U analytics_user -d analytics -c "SELECT COUNT(*) FROM raw_events;"
# Password: analytics_pass
# Should return 0 (empty tables)

# Test Redis
redis-cli ping
# Should return PONG

# Test Kafka
docker exec analytics-kafka kafka-topics --bootstrap-server localhost:9092 --list
# Should show empty list or default topics
```

If any service fails, check logs:
```bash
docker-compose logs postgres
docker-compose logs kafka
```

---

## PHASE 2: Generate Sample Data (10 minutes)

### Step 2.1 — Run the data generator

```bash
python data-generator/generate.py
```

Expected output:
```
============================================================
PRIVACY-PRESERVING ANALYTICS - DATA GENERATOR
============================================================

Generating 5000 customer profiles...
  Created 5000 customers
Generating 50000 interaction events...
  Generated 10000/50000 events...
  ...
  Created 50000 events
Generating 2000 feedback entries...
  Created 2000 feedback entries

DATA GENERATION SUMMARY
============================================================
Customers:  5000
Events:     50000
Feedback:   2000

Device distribution:
  iPhone: 2250 (45.0%)
  Mac: 1000 (20.0%)
  ...
```

### Step 2.2 — Verify generated files

```bash
ls -la data/generated/
# Should see:
#   customers.json         (~2 MB, 5000 customer profiles)
#   events.jsonl           (~15 MB, 50000 events, one per line)
#   feedback.json          (~500 KB, 2000 feedback entries)
#   feedback_training.csv  (~100 KB, for ML training)
```

Inspect sample data:

```bash
# First customer
head -c 500 data/generated/customers.json

# First 3 events
head -3 data/generated/events.jsonl

# Feedback distribution
cat data/generated/feedback_training.csv | cut -d',' -f2 | sort | uniq -c | sort -rn
```

---

## PHASE 3: Data Ingestion Pipeline (20 minutes)

### Step 3.1 — Publish events to Kafka

Open terminal 1:
```bash
python ingestion/kafka_producer.py
```

Expected output:
```
KAFKA PRODUCER - Publishing Events
============================================================
Kafka is ready!
Publishing events from data/generated/events.jsonl...
  Published 5000 events...
  Published 10000 events...
  ...
  Published 50000 total events
Publishing feedback from data/generated/feedback.json...
  Published 2000 total feedback entries
Done! Published 50000 events + 2000 feedback = 52000 total messages
```

### Step 3.2 — Consume and write to Postgres

Open terminal 2:
```bash
python ingestion/kafka_consumer.py
```

Expected output:
```
KAFKA CONSUMER - Processing Events
============================================================
Connected to PostgreSQL
Consuming from topic 'customer-events'...
  Processed: 5000 events, 0 feedback
  ...
  Processed: 50000 events, 2000 feedback
```

Press Ctrl+C after it stops processing new messages.

### Step 3.3 — Verify data in Postgres

```bash
psql -h localhost -U analytics_user -d analytics
```

```sql
-- Check counts
SELECT COUNT(*) FROM raw_events;        -- Should be ~50000
SELECT COUNT(*) FROM feedback;          -- Should be ~2000

-- Verify PII is scrubbed (customer_id is hashed)
SELECT hashed_customer_id, event_type, properties
FROM raw_events LIMIT 5;

-- Verify feedback has no raw text
SELECT hashed_customer_id, sentiment, confidence, product_line
FROM feedback LIMIT 5;

-- Event type distribution
SELECT event_type, COUNT(*)
FROM raw_events
GROUP BY event_type
ORDER BY COUNT(*) DESC;

-- Sentiment distribution
SELECT sentiment, COUNT(*)
FROM feedback
GROUP BY sentiment
ORDER BY COUNT(*) DESC;
```

---

## PHASE 4: ML Pipeline (30 minutes)

### Step 4.1 — Run customer segmentation

```bash
python ml-pipeline/segmentation.py
```

Expected output:
```
CUSTOMER SEGMENTATION PIPELINE
============================================================

Extracting behavioral features...
  Extracted features for ~4500 customers
Running elbow method and silhouette analysis...
  k=2: inertia=..., silhouette=0.35
  k=3: inertia=..., silhouette=0.38
  k=4: inertia=..., silhouette=0.42
  ...

Using k=4 for final segmentation
Running K-means with k=4...
  Silhouette score: 0.42

Segment Summary:
----------------------------------------------------------------------
  Power Users (n=~800):
    Avg sessions: 25.3
    Avg purchases: 4.2
    ...
  Casual Browsers (n=~1500):
    ...
  New Explorers (n=~1200):
    ...
  At-Risk Churning (n=~1000):
    ...

Saving segments to PostgreSQL...
  Saved 4 segments, ~4500 assignments
```

Check the generated visualizations:
```bash
open data/generated/elbow_analysis.png
open data/generated/segments_pca.png
```

### Step 4.2 — Run anomaly detection

```bash
python ml-pipeline/anomaly_detection.py
```

Expected output:
```
ANOMALY DETECTION
============================================================

Running anomaly detection...
Found X anomalies:
  [MEDIUM] Apple Music on 2025-03-15: actual=5, expected=2.3, z=2.15
  [HIGH] App Store on 2025-04-02: actual=8, expected=2.1, z=3.42
  ...
```

### Step 4.3 — Verify in Postgres

```sql
-- Check segments
SELECT segment_label, segment_id, customer_count,
       avg_purchase_rate, avg_feature_breadth
FROM segments ORDER BY segment_id;

-- Check anomalies
SELECT * FROM anomaly_alerts ORDER BY z_score DESC LIMIT 10;
```

---

## PHASE 5: Privacy Layer + API (30 minutes)

### Step 5.1 — Set up the privacy module

The privacy layer (privacy-layer/privacy.py) needs to be importable by the API.
Create a symlink or copy:

```bash
cp privacy-layer/privacy.py api/privacy_layer_module.py
```

### Step 5.2 — Start the API

```bash
cd api
uvicorn main:app --reload --port 8000
```

Expected output:
```
Privacy-Preserving Analytics API starting...
Test tokens (for development):
  analyst: eyJhbGciOiJIUzI1NiIs...
  admin: eyJhbGciOiJIUzI1NiIs...
  auditor: eyJhbGciOiJIUzI1NiIs...
API ready at http://localhost:8000
```

### Step 5.3 — Test the API

First, get test tokens:
```bash
curl http://localhost:8000/api/tokens | python -m json.tool
```

Save the analyst token:
```bash
export TOKEN="<paste analyst token here>"
```

Test each endpoint:

```bash
# Segments (with DP noise)
curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:8000/api/segments | python -m json.tool

# Trends
curl -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8000/api/trends?metric=event_count&days=30" | python -m json.tool

# Anomalies
curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:8000/api/anomalies | python -m json.tool

# Privacy budget
curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:8000/api/privacy-budget | python -m json.tool

# Feedback classification
curl -X POST -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"text": "App keeps crashing after the update"}' \
  http://localhost:8000/api/feedback/classify | python -m json.tool
```

Test RBAC (auditor can't access segments):
```bash
export AUDITOR_TOKEN="<paste auditor token>"
curl -H "Authorization: Bearer $AUDITOR_TOKEN" \
  http://localhost:8000/api/segments
# Should return 403 Forbidden
```

Test audit log (admin only):
```bash
export ADMIN_TOKEN="<paste admin token>"
curl -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:8000/api/audit-log | python -m json.tool
# Should show all previous queries logged
```

### Step 5.4 — Verify differential privacy is working

Run the same segments query 5 times and compare:
```bash
for i in {1..5}; do
  echo "Query $i:"
  curl -s -H "Authorization: Bearer $TOKEN" \
    http://localhost:8000/api/segments | python -c "
import json, sys
data = json.load(sys.stdin)
for s in data['segments']:
    print(f\"  {s['segment_label']}: count={s['customer_count']}\")
"
  echo ""
done
```

You should see slightly different counts each time — that's the DP noise working.
The true count is never exposed; each query returns a noised version.

### Step 5.5 — Check API docs

Open in browser: http://localhost:8000/docs

This is auto-generated by FastAPI. You get a full interactive API reference
showing all endpoints, parameters, and response schemas. Screenshot this
for your portfolio.

---

## PHASE 6: React Frontend (Vibe Code This)

This is the phase where you lean heavily on AI-assisted development.
Use Claude, Cursor, or Copilot with the following prompts.

### Step 6.1 — Scaffold the React app

```bash
npx create-react-app frontend
cd frontend
npm install plotly.js react-plotly.js axios react-router-dom
```

Add proxy to package.json:
```json
{
  "proxy": "http://localhost:8000"
}
```

### Step 6.2 — Vibe code the dashboard

Use this prompt in Claude or Cursor:

```
Build a React dashboard for a privacy-preserving customer analytics
platform. The API runs at http://localhost:8000 and requires a Bearer
token in the Authorization header.

Create 4 pages with react-router-dom and a sidebar navigation:

PAGE 1 - Segments Overview (/segments):
- Fetch GET /api/segments
- Show a Plotly scatter plot of segments (use feature_means for x/y axes)
- Below the chart, show cards for each segment: name, customer_count,
  avg_purchase_rate, avg_feature_breadth
- Show a bar chart of segment sizes

PAGE 2 - Trend Explorer (/trends):
- Dropdowns: metric (event_count, session_count, purchase_count), days (7, 14, 30, 60, 90)
- Fetch GET /api/trends?metric=X&days=Y
- Render a Plotly time-series line chart with the data

PAGE 3 - Anomaly Alerts (/anomalies):
- Fetch GET /api/anomalies
- Show cards: product_line, alert_date, severity badge (red for high, yellow for medium),
  actual vs expected count, z_score

PAGE 4 - Audit Log (/audit):
- Fetch GET /api/audit-log
- Sortable table: timestamp, user_id, role, endpoint, epsilon_consumed
- Show a gauge chart of privacy budget (fetch GET /api/privacy-budget)

REQUIREMENTS:
- Store the auth token in a state variable, let users paste it on a login screen
- Clean minimal design, use a blue/gray color scheme
- Show "DP Protected" badge on pages that have noised data
- Handle loading states and errors gracefully
- No browser localStorage - keep everything in React state
```

### Step 6.3 — Run the frontend

```bash
cd frontend
npm start
# Opens at http://localhost:3000
```

### Step 6.4 — Verify the full stack

With the API running (port 8000) and frontend (port 3000):
1. Open http://localhost:3000
2. Paste the analyst test token from Step 5.3
3. Navigate to each page and verify data loads
4. Take screenshots for your portfolio

---

## PHASE 7: Dockerize Everything (Vibe Code This)

Use this prompt:

```
Create Dockerfiles for a privacy-preserving analytics platform:

1. api/Dockerfile — Python 3.11-slim, install requirements.txt,
   copy api/ and privacy-layer/, run uvicorn main:app --host 0.0.0.0 --port 8000

2. frontend/Dockerfile — Multi-stage: Node 18 build stage (npm run build),
   then nginx:alpine serving the build output

3. ingestion/Dockerfile — Python 3.11-slim, install kafka-python and psycopg2-binary,
   copy ingestion/, entrypoint is kafka_consumer.py

4. ml-pipeline/Dockerfile — Python 3.11-slim, install scikit-learn pandas psycopg2-binary
   matplotlib, copy ml-pipeline/

Then update docker-compose.yml to add these 4 application services
alongside the existing postgres/redis/kafka services. Use depends_on
with health checks so services start in the right order.
```

---

## PHASE 8: Testing (Vibe Code This)

Use this prompt:

```
Write pytest tests for a privacy-preserving analytics platform:

test_privacy.py:
- test_dp_noise_adds_randomness: call add_dp_noise_to_count(100) 100 times,
  verify results vary (not all identical) and mean is close to 100
- test_dp_noise_magnitude: verify noise scale matches expected Laplace distribution
- test_epsilon_budget_enforcement: consume epsilon until exhausted,
  verify next request is rejected

test_pii_scrubbing.py:
- test_customer_id_is_hashed: verify scrub_event hashes the customer_id
- test_long_text_stripped: verify text fields >100 chars are removed
- test_feedback_text_discarded: verify scrub_feedback drops raw text

test_rbac.py:
- test_analyst_can_access_segments: verify 200 response
- test_auditor_cannot_access_segments: verify 403 response
- test_admin_can_access_audit_log: verify 200 response
- test_analyst_cannot_access_audit_log: verify 403 response

test_api_integration.py:
- test_segments_endpoint_returns_noised_data: hit /api/segments twice,
  verify customer_counts differ (DP noise applied)
- test_trends_endpoint: hit /api/trends, verify response structure
- test_audit_log_records_queries: hit /api/segments, then check
  /api/audit-log contains the query
```

Run tests:
```bash
pip install pytest httpx
pytest tests/ -v
```

---

## PHASE 9: README & Portfolio (30 minutes)

### Step 9.1 — Vibe code the README

```
Write a README.md for a privacy-preserving customer analytics platform.
Include:

1. One-paragraph project overview
2. Architecture diagram using Mermaid syntax showing:
   Data Generator → Kafka → Consumer → PostgreSQL → FastAPI → React
   With a Privacy Layer (OpenDP) sitting between FastAPI and PostgreSQL
3. Tech stack table with columns: Component, Technology, Why This Choice
4. Quick start section with docker-compose up instructions
5. API endpoints table
6. How differential privacy works section (3 paragraphs, non-technical)
7. Screenshots section (placeholder)
8. Testing section
```

### Step 9.2 — Take screenshots

With the full stack running, screenshot:
1. Segments Overview page (scatter plot + cards)
2. Trend Explorer (line chart)
3. Anomaly Alerts (alert cards)
4. Audit Log (table + privacy budget gauge)
5. FastAPI /docs page
6. Terminal showing elbow_analysis.png and segments_pca.png

### Step 9.3 — Push to GitHub

```bash
git init
git add .
git commit -m "Privacy-preserving customer analytics platform"
git remote add origin <your-github-repo-url>
git push -u origin main
```

---

## Quick Reference: What You Must Be Able to Explain

### Architecture Tradeoffs
| Question | Your Answer |
|----------|-------------|
| Why Kafka over direct DB writes? | Durable event log, replayable for model retraining, decouples producer/consumer |
| Why FastAPI over Flask? | Async-native for concurrent analytics queries, auto-generated OpenAPI docs |
| Why PostgreSQL over MongoDB? | Analytics queries are relational (joins, aggregations, time-series) |
| Why Redis for caching? | Native TTL support, prevents redundant epsilon consumption for repeated queries |
| Why K-means over deep learning? | Interpretable, fast, sufficient accuracy for ~5K customers with ~10 features |
| Why DistilBERT over full BERT? | 60% faster inference, 97% accuracy retention, better for real-time classification |
| Why OpenDP over custom DP? | Formally verified, peer-reviewed, avoids subtle mathematical bugs in privacy guarantees |

### Differential Privacy Cheat Sheet
| Concept | Explanation |
|---------|-------------|
| Epsilon (ε) | Privacy budget — lower = more noise = more private |
| Laplace mechanism | Noise ~ Laplace(0, sensitivity/ε) added to query results |
| Sensitivity | Max impact one person's data has on a query result. Count query = 1 |
| Composition | Multiple queries = sum of epsilons. That's why you track budget |
| Budget exhaustion | Once daily ε is spent, further queries blocked until reset |

### Key Numbers to Remember
| Metric | Value |
|--------|-------|
| Customers generated | 5,000 |
| Events generated | 50,000 |
| Feedback entries | 2,000 |
| Segments | 4 (Power Users, Casual Browsers, New Explorers, At-Risk) |
| Silhouette score target | >0.4 |
| Default daily epsilon | 10.0 |
| Cache TTL | 5 minutes |
| PII hash algorithm | SHA-256 with salt |

---

## Execution Checklist

- [ ] Docker services running (Postgres, Redis, Kafka)
- [ ] Data generated (5K customers, 50K events, 2K feedback)
- [ ] Events published to Kafka
- [ ] Consumer processed events into Postgres
- [ ] Verified PII scrubbing (no raw customer_id in DB)
- [ ] Segmentation pipeline ran (4 segments, PCA plot saved)
- [ ] Anomaly detection ran (alerts in DB)
- [ ] FastAPI running with all endpoints responding
- [ ] DP noise verified (same query returns different results)
- [ ] RBAC verified (auditor blocked from /segments)
- [ ] Audit log recording all queries
- [ ] React frontend showing all 4 pages
- [ ] Screenshots taken for portfolio
- [ ] README written
- [ ] Pushed to GitHub
