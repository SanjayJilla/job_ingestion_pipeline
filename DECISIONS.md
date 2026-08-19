# Engineering Decisions & Design Rationale

### 1. Why this ingestion strategy over the obvious alternative?
* **Rejected Alternative:** Headless browser automation (Playwright/Puppeteer/Selenium) scraping full desktop web DOMs.
* **Why Rejected:** Heavy browser automation has massive compute overhead (100MB+ RAM per instance), runs aggressive client-side anti-bot telemetry scripts (Datadome/Turnstile), and breaks fragile CSS selectors whenever frontend class names change.
* **Chosen Strategy:** Direct HTTP Feed/API & Guest Endpoint Ingestion paired with an **Anti-Fingerprint Resilient Client** (browser header entropy, Poisson jitter, exponential backoff, and Circuit Breakers).
* **Rationale:** It is 20x faster, consumes minimal CPU/memory, bypasses client-side JavaScript fingerprinting entirely, and processes structured data with strict schema contracts.

---

### 2. Trade-offs under time limit vs. A real production week
* **Trade-off Made:** Used single-node local SQLite storage and synchronous in-memory Circuit Breakers instead of a distributed task orchestrator.
* **With a Real Week, I would:**
  1. **Distributed Queue & Broker:** Migrate to **Celery / Temporal + Redis / RabbitMQ** to partition ingestion runs into distributed worker pools with per-domain rate-limiting queues.
  2. **Rotating Residential / 4G Proxy Mesh:** Integrate a commercial rotating proxy pool (e.g. BrightData/Oxylabs) with automatic ASN health scoring and session pinning per batch.
  3. **Automated Schema Evolution / LLM Parser Fallback:** Add an automated parser generation pipeline where broken payloads trigger an LLM-based structured extractor before routing to the Dead-Letter Queue (DLQ).
  4. **PostgreSQL + Vector Search:** Migrate to PostgreSQL with pgvector for semantic job matching and salary normalization.

---

### 3. AI Tool Usage & Personal Verification
* **Where AI was used:** Scaffolding FastAPI routes, Pydantic schemas, and pytest boilerplate.
* **What I verified & fixed:**
  - Fixed `NoneType` hash generation bug so missing fields cleanly trigger Pydantic validation errors.
  - Resolved Python 3.12 `datetime.utcnow()` deprecation warnings to timezone-aware UTC.
  - Added runtime SQLite column migrations to prevent 500 errors on schema updates.
  - Verified live API scraping, Swagger UI docs, and apply URL redirects end-to-end.
