# Resilient Job Ingestion Pipeline

A production-grade pipeline service for resilient, anti-detection job listing ingestion.

## Key Features
- **Anti-Detection:** Browser header entropy (Sec-CH-UA), Poisson jitter delays (0.8–2.0s), and Circuit Breaker protection (trips on 3 failures).
- **Resilience & Drift:** Pydantic v2 validation, Dead-Letter Queue (DLQ), and automated schema drift alerts (>15%).
- **Idempotency:** SHA-256 deduplication fingerprinting prevents duplicate job records.
- **Live Ingestion:** Ingests live developer jobs via open public APIs (`india_jobs`, `jobicy_india`, `arbeitnow`, and `sandbox`).

## Quickstart
```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```
- **API Docs:** `http://localhost:8000/docs`
- **Run Ingestion:** `python -m app.cli run --source india_jobs`
- **View Status & DLQ:** `python -m app.cli status` / `python -m app.cli dlq`
- **Run Tests:** `pytest -v`
