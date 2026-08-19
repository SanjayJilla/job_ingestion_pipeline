"""
Pydantic Schemas for Schema Normalization, Validation, Metrics, and Ingestion Reports.
"""
import hashlib
import re
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, field_validator, model_validator


class JobSource(str, Enum):
    INDIA_JOBS = "india_jobs"
    HASJOB = "hasjob"
    JOBICY_INDIA = "jobicy_india"
    ARBEITNOW = "arbeitnow"
    REMOTEOK = "remoteok"
    SANDBOX = "sandbox"


class CanonicalJob(BaseModel):
    """
    Canonical normalized job listing representation across all heterogeneous sources.
    """
    dedup_hash: str = Field(description="SHA-256 hash calculated from normalized key fields")
    source: JobSource = Field(description="Origin source of the listing")
    external_id: Optional[str] = Field(default=None, description="Original platform-specific identifier")
    title: str = Field(min_length=2, description="Normalized job title")
    company: str = Field(min_length=1, description="Normalized company name")
    location: str = Field(default="Bengaluru, India", description="Job location (City, India or Remote India)")
    city: Optional[str] = Field(default="Bengaluru", description="Indian city (e.g., Bengaluru, Hyderabad, Pune, Delhi NCR, Mumbai, Remote)")
    country: str = Field(default="India", description="Country (India)")
    is_remote: bool = Field(default=False, description="Whether position is remote-friendly")
    url: str = Field(description="Canonical direct URL to original listing")
    salary_raw: Optional[str] = Field(default=None, description="Raw salary representation (e.g., ₹18-28 LPA, INR)")
    tags: List[str] = Field(default_factory=list, description="Categorization tags/skills")
    description_snippet: str = Field(default="", description="Cleaned, text-only snippet of job description")
    posted_at: Optional[datetime] = Field(default=None, description="Standardized posting timestamp (UTC)")
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc), description="Ingestion timestamp (UTC)")
    raw_payload_sample: Optional[Dict[str, Any]] = Field(default=None, description="Sample of raw upstream payload for debugging")

    @field_validator("title", mode="before")
    @classmethod
    def clean_title(cls, v: Any) -> str:
        if not v or not isinstance(v, str):
            raise ValueError("Title must be a non-empty string")
        # Strip excessive whitespace and HTML entities
        cleaned = re.sub(r"\s+", " ", v).strip()
        if len(cleaned) < 2:
            raise ValueError("Title is too short after cleansing")
        return cleaned

    @field_validator("company", mode="before")
    @classmethod
    def clean_company(cls, v: Any) -> str:
        if not v or not isinstance(v, str):
            return "Unknown Company"
        cleaned = re.sub(r"\s+", " ", v).strip()
        return cleaned or "Unknown Company"

    @field_validator("description_snippet", mode="before")
    @classmethod
    def strip_html_tags(cls, v: Any) -> str:
        if not v or not isinstance(v, str):
            return ""
        # Strip HTML tags and collapse whitespace
        text_only = re.sub(r"<[^>]+>", " ", v)
        text_only = re.sub(r"&[a-z]+;", " ", text_only)
        text_only = re.sub(r"\s+", " ", text_only).strip()
        return text_only[:500]  # Store concise snippet

    @staticmethod
    def generate_dedup_hash(source: Optional[str], company: Optional[str], title: Optional[str], url: Optional[str]) -> str:
        """
        Generates a deterministic SHA-256 fingerprint for deduplication.
        Safely handles None/non-string inputs.
        """
        s_val = str(source or "").strip()
        c_val = re.sub(r"[^a-zA-Z0-9]", "", str(company or "").lower())
        t_val = re.sub(r"[^a-zA-Z0-9]", "", str(title or "").lower())
        u_val = str(url or "").split("?")[0].strip().lower()  # Strip query tracking parameters
        
        fingerprint_basis = f"{s_val}|{c_val}|{t_val}|{u_val}"
        return hashlib.sha256(fingerprint_basis.encode("utf-8")).hexdigest()


class IngestionRunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    PARTIAL = "partial_success"
    FAILED = "failed"
    CIRCUIT_BROKEN = "circuit_broken"


class IngestionRunReport(BaseModel):
    """
    Observability report for an individual pipeline execution.
    """
    run_id: str
    source: JobSource
    status: IngestionRunStatus
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_seconds: Optional[float] = None
    items_fetched: int = 0
    items_valid: int = 0
    items_invalid: int = 0
    items_duplicates: int = 0
    items_persisted: int = 0
    schema_drift_detected: bool = False
    drift_score_percent: float = 0.0
    error_message: Optional[str] = None
    pages_processed: int = 0


class CircuitBreakerStatus(BaseModel):
    state: str = Field(description="CLOSED, OPEN, or HALF_OPEN")
    failure_count: int
    last_failure_time: Optional[datetime] = None
    cooldown_remaining_seconds: float = 0.0


class PipelineHealthReport(BaseModel):
    status: str
    app_version: str
    total_jobs_stored: int
    total_runs_executed: int
    circuit_breakers: Dict[str, CircuitBreakerStatus]
    system_time_utc: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class DriftAnalysisReport(BaseModel):
    source: JobSource
    total_evaluated_samples: int
    validation_failure_rate_percent: float
    is_drift_flagged: bool
    missing_fields_breakdown: Dict[str, int]
    recommendation: str
