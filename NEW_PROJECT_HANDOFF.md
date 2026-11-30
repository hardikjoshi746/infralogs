# New Project Handoff — Log Intelligence Platform

## About the Developer
- 1 year experience, software background
- Strong system design knowledge (consistent hashing, CAP, sharding, CDN — rated 8.5/10)
- Built two production projects already:
  1. **DevDocs Copilot** (this repo) — RAG system, FastAPI, Redis, Docker, CI/CD, JWT, rate limiting, semantic caching
  2. **JobHunt AI** (github.com/hardikjoshi746/job_scrapper) — full-stack, FastAPI + React, agentic resume loop, SSE streaming, S3, PostgreSQL, deployed on Railway + Vercel
- Teaching style: build together, user writes code, Claude reviews and corrects, explain the "why"

---

## System Design Concepts Covered (don't re-explain these)

### Consistent Hashing — 9/10
- Hash ring (0 to 2³²-1), clockwise key assignment
- Virtual nodes fix uneven distribution
- Why `hash(key) % N` breaks on resize — consistent hashing moves only 1/N data

### CAP Theorem — 7.5/10
- C = consistency, A = availability, P = partition tolerance
- P is always present — during a partition you choose C or A
- Postgres = CP (refuses writes on minority side), Cassandra = AP (eventual consistency)
- Weak point: language gets imprecise — needs to say "during a partition" not "always"

### Database Sharding — 9/10
- Hash-based: `hash(user_id) % N` or consistent hashing — even distribution, bad for range queries
- Range-based: by date/zip/alpha — fast range queries, hotspot risk
- Correctly connected consistent hashing to sharding resize problem

### CDN — 8.5/10
- Edge servers (PoPs) cache content closer to users
- Can't cache: mutating requests, private user data, JWT-auth responses
- Correctly identified CDN goes in front of API gateway, not database

### Caching — covered in depth
- Exact cache: SHA-256 hash of question → Redis GET/SET
- Semantic cache: embed question → cosine similarity → return if > 0.92 threshold
- Cache key must include tenant scope (allowed_repos) to prevent cross-tenant leaks
- Embedding cost ($0.000002) vs pipeline cost ($0.05) — always worth it above 1% hit rate

### Rate Limiting — built in DevDocs Copilot
- Token bucket algorithm (Redis Lua script, atomic)
- Capacity: 10 tokens, refill: 1/6 per second = 10/min steady state
- Per-tenant key: `tokenbucket:{sub}`

### Auth — built in DevDocs Copilot
- JWT Bearer tokens, HS256 signing
- Token revocation via Redis set (SHA-256 hash of raw token)
- Fail closed: 503 if JWT_SIGNING_SECRET missing

### Async Concurrency — built throughout
- `asyncio.gather` for parallel retrieval/evaluation
- Lazy imports to avoid module-level side effects in containers

### Observability — built in DevDocs Copilot
- OpenTelemetry tracing with spans
- Structured logging
- OTLP exporter (Phoenix in dev)

### Containerization — built in DevDocs Copilot
- Single-stage Dockerfile with uv --system
- docker-compose for multi-service local dev
- Layer caching: copy pyproject.toml before source
- OSError 35 VirtioFS bug fix: lazy loading on macOS Docker Desktop

---

## DevDocs Copilot — Current State

**What it does:** RAG system for querying code documentation across multiple repos

**Pipeline:**
```
POST /query
  → validate_input (normalize + LLM injection check)
  → rate limit check (Redis token bucket)
  → semantic cache check (Redis vector similarity)
  → route(query) → content_type: code/doc/issue/general
  → rewrite(query) → HyDE response
  → hybrid_search(hyde, repos, content_type) → 20 candidates
      ├── dense_search (Chroma + OpenAI embeddings)
      └── sparse_search (BM25)
  → rerank(original_query, docs) → top 5
  → evaluate(query, docs) → GOOD/EXPAND/ABSTAIN
  → generate(query, docs) → answer + citations
  → check_faithfulness(answer, docs) → filtered answer
  → check_canary_leak(answer)
  → mask_pii(answer)
  → set_cached (Redis semantic cache)
  → return QueryResponse
```

**Stack:**
- FastAPI + uvicorn
- OpenAI text-embedding-3-small
- Chroma (vector store)
- BM25 (sparse retrieval)
- cross-encoder/ms-marco-MiniLM-L-6-v2 (reranker, local, ~4GB torch)
- Claude Sonnet 4.6 (generation, faithfulness)
- Claude Haiku (router, rewriter, evaluator)
- Redis (rate limiting, token revocation, semantic cache)
- Presidio (PII masking)
- OpenTelemetry + OTLP
- Docker + docker-compose
- GitHub Actions CI (119 tests passing, test_retrieval.py excluded — needs live corpus)

**Image size:** 10.3 GB (torch from sentence-transformers is the culprit)

**Cost per request:** ~$0.045-0.05 (90% is generation + faithfulness check on Sonnet)

**Repo:** github.com/hardikjoshi746/devdocs-copilot

---

## Remaining Work on DevDocs Copilot

- Session 6: Streaming responses (POST /query/stream)
- Session 7: Circuit breakers for LLM clients
- Session 8: Real health check (Redis + Chroma + LLM)
- Session 10: Deploy to EC2 / Azure Container Apps
- Session 11: S3 for data
- Cohere reranker swap (removes torch, shrinks image to ~4-5GB, unblocks Docker Hub push)
- .env.example file

---

## New Project — Log Intelligence Platform

### What it is
Self-hosted log aggregation + LLM-powered anomaly detection + root cause analysis.
Plugs into existing AWS CloudWatch / Azure Monitor as an intelligence layer on top.

### Why it's valuable
- Datadog costs $15-23/host/month — this is a self-hosted alternative
- CloudWatch tells you "ERROR spike" — this tells you WHY and WHAT TO DO
- LLM layer does cross-service correlation automatically
- Target: what Datadog AI / Dynatrace charge enterprise money for

### Architecture
```
Fake services (3-4 FastAPI apps simulating payment/user/order services)
        ↓ (generate realistic logs with errors, spikes, timeouts)
Log Shipper Agent (collects logs, ships to queue)
        ↓
Redis Streams (persistent message queue with consumer groups)
        ↓
┌─────────────────────────────────────┐
│  Processor Workers                  │  parse, filter, enrich logs
│  Anomaly Detector (LLM)             │  classify errors, find patterns
│  Cross-service Correlator           │  link related errors across services
│  Alert Manager                      │  dedup, route, explain + suggest fix
└─────────────────────────────────────┘
        ↓
PostgreSQL (log storage, alert history)
        ↓
Real-time Dashboard (WebSocket)
        ↓
Slack / PagerDuty (alerts with LLM explanation + fix suggestion)
```

### New system design concepts to cover
- **Redis Streams** — persistent queue with consumer groups (vs Redis pub/sub which loses messages)
- **Circuit breakers** — stop alerting if Slack/PagerDuty is down
- **Backpressure** — slow consumers don't crash the queue
- **Leader election** — only one alert manager sends notifications (avoid duplicate alerts)
- **Health checks** — liveness (is process alive?) vs readiness (is it ready to serve?)
- **Auto-scaling** — spawn more workers when queue depth grows
- **Idempotency** — process same log exactly once even on retry

### Tech stack (planned)
- FastAPI (fake services + API)
- Redis Streams (message queue)
- PostgreSQL (storage)
- Claude Haiku (anomaly classification, root cause analysis)
- WebSocket (real-time dashboard)
- Docker + docker-compose (all services)
- Terraform (optional — provision infra as code)

### Teaching approach
- Same as DevDocs Copilot: user writes code, Claude reviews
- Explain every system design decision
- Build fake services first, then the pipeline

---

## User Preferences (important)
- Explain the "why" behind every decision
- Test understanding with questions before moving on
- Don't re-explain concepts already covered (see system design section above)
- Keep responses concise
- User writes code, Claude catches bugs and explains fixes
- Don't commit/push without user confirmation