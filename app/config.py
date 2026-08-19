"""
Application Configuration and Pipeline Settings.
"""
import os
from pydantic import BaseModel, Field

class Settings(BaseModel):
    # Service Information
    APP_NAME: str = "Resilient Job Ingestion Pipeline"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = os.getenv("DEBUG", "False").lower() in ("true", "1")
    
    # Database
    DATABASE_URL: str = os.getenv("DATABASE_URL", "sqlite:///./jobs.db")
    
    # Ingestion Pacing & Rate Limiting
    REQUEST_TIMEOUT_SECONDS: float = float(os.getenv("REQUEST_TIMEOUT_SECONDS", "15.0"))
    MAX_RETRIES_PER_REQUEST: int = int(os.getenv("MAX_RETRIES_PER_REQUEST", "3"))
    BASE_RETRY_DELAY_SECONDS: float = float(os.getenv("BASE_RETRY_DELAY_SECONDS", "1.5"))
    INTER_REQUEST_JITTER_MIN: float = float(os.getenv("INTER_REQUEST_JITTER_MIN", "0.8"))
    INTER_REQUEST_JITTER_MAX: float = float(os.getenv("INTER_REQUEST_JITTER_MAX", "2.0"))
    
    # Circuit Breaker Configuration
    CIRCUIT_BREAKER_FAIL_THRESHOLD: int = int(os.getenv("CIRCUIT_BREAKER_FAIL_THRESHOLD", "3"))
    CIRCUIT_BREAKER_RESET_SECONDS: float = float(os.getenv("CIRCUIT_BREAKER_RESET_SECONDS", "60.0"))
    
    # Resilience & Schema Drift Thresholds
    DRIFT_WARNING_THRESHOLD_PERCENT: float = float(os.getenv("DRIFT_WARNING_THRESHOLD_PERCENT", "15.0"))

settings = Settings()
