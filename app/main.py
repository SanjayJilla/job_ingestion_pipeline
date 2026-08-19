"""
FastAPI REST API application exposing ingestion endpoints, observability metrics,
circuit breaker status, schema drift analysis, and job queries.
"""
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
import logging
from typing import Any, Dict, List, Optional
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import func
from sqlalchemy.orm import Session
from app.config import settings
from app.database import (
    DeadLetterDB,
    IngestionRunDB,
    JobDB,
    get_db,
    init_db,
)
from app.models.schema import (
    CanonicalJob,
    CircuitBreakerStatus,
    DriftAnalysisReport,
    IngestionRunReport,
    JobSource,
    PipelineHealthReport,
)
from app.pipeline.client import ResilientHTTPClient
from app.pipeline.runner import PipelineRunner

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("api.main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initializes database tables on application startup."""
    logger.info("Initializing database schema...")
    init_db()
    yield
    logger.info("Shutting down application...")


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description=(
        "Production-grade, resilient job-listing ingestion pipeline service. "
        "Implements anti-fingerprinting client heuristics, rate pacing with jitter, "
        "idempotent deduplication, strict Pydantic schema normalization, schema drift detection, "
        "circuit breaker protection, and Dead-Letter Queue (DLQ) routing."
    ),
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/", summary="Service Root", tags=["General"])
def root():
    """Root endpoint welcoming users and directing to Swagger UI."""
    return {
        "service": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "status": "operational",
        "documentation": "/docs",
        "health": "/health",
        "metrics": "/metrics",
        "jobs": "/jobs",
    }


# ==========================================
# Ingestion Trigger Endpoints
# ==========================================

@app.post(
    "/pipeline/run",
    response_model=IngestionRunReport,
    summary="Trigger Ingestion Run",
    description="Synchronously executes an ingestion pipeline run for the specified source and returns the run telemetry report.",
    tags=["Pipeline"],
)
async def trigger_ingestion_run(
    source: JobSource = Query(JobSource.ARBEITNOW, description="Target job source"),
    max_pages: int = Query(2, ge=1, le=10, description="Max pages to ingest"),
    inject_sandbox_drift: bool = Query(
        False,
        description="Inject simulated corrupted payloads to test drift detection (only active when source=sandbox)",
    ),
    db: Session = Depends(get_db),
):
    runner = PipelineRunner(db)
    report = await runner.execute_run(
        source=source,
        max_pages=max_pages,
        inject_sandbox_drift=inject_sandbox_drift,
    )
    return report


@app.post(
    "/pipeline/run-async",
    summary="Trigger Asynchronous Ingestion Run",
    description="Enqueues an ingestion pipeline run as a background task.",
    tags=["Pipeline"],
)
async def trigger_async_run(
    background_tasks: BackgroundTasks,
    source: JobSource = Query(JobSource.ARBEITNOW, description="Target job source"),
    max_pages: int = Query(2, ge=1, le=10, description="Max pages to ingest"),
    db: Session = Depends(get_db),
):
    async def _async_task():
        from app.database import SessionLocal
        task_db = SessionLocal()
        try:
            runner = PipelineRunner(task_db)
            await runner.execute_run(source=source, max_pages=max_pages)
        finally:
            task_db.close()

    background_tasks.add_task(_async_task)
    return {
        "message": f"Asynchronous ingestion run enqueued for {source.value}",
        "status": "queued",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ==========================================
# Observability, Health & Telemetry
# ==========================================

@app.get(
    "/health",
    response_model=PipelineHealthReport,
    summary="Service Health & Circuit Breaker Status",
    tags=["Observability"],
)
def get_health(db: Session = Depends(get_db)):
    total_jobs = db.query(JobDB).count()
    total_runs = db.query(IngestionRunDB).count()
    breakers_raw = ResilientHTTPClient.get_all_breakers_status()

    circuit_breakers = {
        name: CircuitBreakerStatus(**data) for name, data in breakers_raw.items()
    }

    return PipelineHealthReport(
        status="healthy",
        app_version=settings.APP_VERSION,
        total_jobs_stored=total_jobs,
        total_runs_executed=total_runs,
        circuit_breakers=circuit_breakers,
    )


@app.get(
    "/metrics",
    summary="Aggregated Ingestion Metrics",
    tags=["Observability"],
)
def get_metrics(db: Session = Depends(get_db)):
    total_runs = db.query(IngestionRunDB).count()
    successful_runs = db.query(IngestionRunDB).filter(IngestionRunDB.status == "success").count()
    total_fetched = db.query(func.sum(IngestionRunDB.items_fetched)).scalar() or 0
    total_persisted = db.query(func.sum(IngestionRunDB.items_persisted)).scalar() or 0
    total_duplicates = db.query(func.sum(IngestionRunDB.items_duplicates)).scalar() or 0
    total_invalid = db.query(func.sum(IngestionRunDB.items_invalid)).scalar() or 0
    avg_duration = db.query(func.avg(IngestionRunDB.duration_seconds)).scalar() or 0.0

    return {
        "pipeline_metrics": {
            "total_runs": total_runs,
            "successful_runs": successful_runs,
            "success_rate_percent": round((successful_runs / total_runs * 100), 2) if total_runs > 0 else 0.0,
            "total_items_fetched": int(total_fetched),
            "total_items_persisted": int(total_persisted),
            "total_duplicates_deduped": int(total_duplicates),
            "total_invalid_dlq": int(total_invalid),
            "average_run_duration_seconds": round(float(avg_duration), 2),
        }
    }


@app.get(
    "/drift-report",
    response_model=DriftAnalysisReport,
    summary="Schema Drift Analysis Report",
    description="Evaluates recent validation failure rates per source to detect upstream schema modifications.",
    tags=["Observability"],
)
def get_drift_report(
    source: JobSource = Query(JobSource.ARBEITNOW, description="Source to analyze"),
    db: Session = Depends(get_db),
):
    recent_runs = (
        db.query(IngestionRunDB)
        .filter(IngestionRunDB.source == source.value)
        .order_by(IngestionRunDB.start_time.desc())
        .limit(5)
        .all()
    )

    total_fetched = sum(r.items_fetched for r in recent_runs)
    total_invalid = sum(r.items_invalid for r in recent_runs)

    failure_rate = (total_invalid / total_fetched * 100.0) if total_fetched > 0 else 0.0
    is_drifted = failure_rate >= settings.DRIFT_WARNING_THRESHOLD_PERCENT

    # Check dead letter reasons for this source
    dlq_items = (
        db.query(DeadLetterDB)
        .filter(DeadLetterDB.source == source.value)
        .order_by(DeadLetterDB.created_at.desc())
        .limit(20)
        .all()
    )
    reasons_breakdown: Dict[str, int] = {}
    for item in dlq_items:
        reasons_breakdown[item.rejection_reason] = reasons_breakdown.get(item.rejection_reason, 0) + 1

    recommendation = (
        "Schema is healthy and matching canonical contracts."
        if not is_drifted
        else f"Warning: Validation failure rate is {failure_rate:.1f}% (above {settings.DRIFT_WARNING_THRESHOLD_PERCENT}% threshold). Review Dead-Letter Queue and update source extractor mappings."
    )

    return DriftAnalysisReport(
        source=source,
        total_evaluated_samples=total_fetched,
        validation_failure_rate_percent=round(failure_rate, 2),
        is_drift_flagged=is_drifted,
        missing_fields_breakdown=reasons_breakdown,
        recommendation=recommendation,
    )


@app.get(
    "/dlq",
    summary="List Dead-Letter Queue Items",
    description="Returns rejected and malformed payloads with failure diagnostics.",
    tags=["Observability"],
)
def get_dead_letter_records(
    source: Optional[JobSource] = None,
    limit: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    query = db.query(DeadLetterDB)
    if source:
        query = query.filter(DeadLetterDB.source == source.value)
    items = query.order_by(DeadLetterDB.created_at.desc()).limit(limit).all()
    return [item.to_dict() for item in items]


# ==========================================
# Job Listings Query Endpoints
# ==========================================

@app.get(
    "/jobs",
    summary="Query Canonical Job Listings",
    description="Retrieve ingested job listings with search, city/country filtering, source filtering, and pagination.",
    tags=["Jobs"],
)
def get_jobs(
    source: Optional[JobSource] = None,
    city: Optional[str] = Query(None, description="Filter by Indian city (e.g. Bengaluru, Hyderabad, Pune, Mumbai, Delhi NCR)"),
    country: Optional[str] = Query("India", description="Filter by country (defaults to India)"),
    search: Optional[str] = Query(None, description="Search term in title, company, or tags"),
    is_remote: Optional[bool] = Query(None, description="Filter by remote eligibility"),
    skip: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    query = db.query(JobDB)

    if source:
        query = query.filter(JobDB.source == source.value)
    if country:
        query = query.filter(JobDB.country.ilike(f"%{country}%"))
    if city:
        query = query.filter(JobDB.city.ilike(f"%{city}%"))
    if is_remote is not None:
        query = query.filter(JobDB.is_remote == is_remote)
    if search:
        search_fmt = f"%{search}%"
        query = query.filter(
            (JobDB.title.ilike(search_fmt))
            | (JobDB.company.ilike(search_fmt))
            | (JobDB.tags_json.ilike(search_fmt))
            | (JobDB.city.ilike(search_fmt))
        )

    total = query.count()
    jobs = query.order_by(JobDB.ingested_at.desc()).offset(skip).limit(limit).all()

    return {
        "total": total,
        "skip": skip,
        "limit": limit,
        "items": [j.to_dict() for j in jobs],
    }


@app.get(
    "/jobs/{dedup_hash}",
    summary="Get Job Listing by Deduplication Hash",
    description="Retrieve full details for an individual job listing including full snippet, salary, company, and original apply URL.",
    tags=["Jobs"],
)
def get_job_by_hash(dedup_hash: str, db: Session = Depends(get_db)):
    job = db.query(JobDB).filter(JobDB.dedup_hash == dedup_hash).first()
    if not job:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    return job.to_dict()


@app.get(
    "/jobs/{dedup_hash}/apply",
    summary="Apply / Redirect to Original Job Posting",
    description="Redirects browser directly to the company's live job application URL.",
    tags=["Jobs"],
)
def apply_to_job(dedup_hash: str, db: Session = Depends(get_db)):
    from fastapi.responses import RedirectResponse
    job = db.query(JobDB).filter(JobDB.dedup_hash == dedup_hash).first()
    if not job or not job.url:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job posting URL not found")
    return RedirectResponse(url=job.url, status_code=status.HTTP_307_TEMPORARY_REDIRECT)


@app.get(
    "/runs",
    summary="List Ingestion Runs",
    tags=["Pipeline"],
)
def get_ingestion_runs(
    limit: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    runs = db.query(IngestionRunDB).order_by(IngestionRunDB.start_time.desc()).limit(limit).all()
    return [r.to_dict() for r in runs]
