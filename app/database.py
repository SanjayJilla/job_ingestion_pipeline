"""
Database setup, connection pooling, and SQLAlchemy ORM models.
"""
from datetime import datetime, timezone
import json
from typing import Generator
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    create_engine,
    Index,
)
from sqlalchemy.orm import declarative_base, sessionmaker, Session
from app.config import settings

Base = declarative_base()


class JobDB(Base):
    """
    Persisted canonical job listing table.
    """
    __tablename__ = "jobs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    dedup_hash = Column(String(64), unique=True, index=True, nullable=False)
    source = Column(String(32), index=True, nullable=False)
    external_id = Column(String(128), nullable=True)
    title = Column(String(256), index=True, nullable=False)
    company = Column(String(256), index=True, nullable=False)
    location = Column(String(256), default="Bengaluru, India")
    city = Column(String(128), default="Bengaluru", index=True)
    country = Column(String(64), default="India", index=True)
    is_remote = Column(Boolean, default=False)
    url = Column(Text, nullable=False)
    salary_raw = Column(String(128), nullable=True)
    tags_json = Column(Text, default="[]")  # JSON string of list
    description_snippet = Column(Text, default="")
    posted_at = Column(DateTime, nullable=True)
    ingested_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), index=True)
    last_updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        Index("idx_source_posted", "source", "posted_at"),
        Index("idx_company_title", "company", "title"),
        Index("idx_city_country", "city", "country"),
    )

    def to_dict(self):
        return {
            "id": self.id,
            "dedup_hash": self.dedup_hash,
            "source": self.source,
            "external_id": self.external_id,
            "title": self.title,
            "company": self.company,
            "location": self.location,
            "city": self.city,
            "country": self.country,
            "is_remote": self.is_remote,
            "url": self.url,
            "salary_raw": self.salary_raw,
            "tags": json.loads(self.tags_json) if self.tags_json else [],
            "description_snippet": self.description_snippet,
            "posted_at": self.posted_at.isoformat() if self.posted_at else None,
            "ingested_at": self.ingested_at.isoformat() if self.ingested_at else None,
        }


class IngestionRunDB(Base):
    """
    Tracks telemetry and metrics for every pipeline ingestion execution.
    """
    __tablename__ = "ingestion_runs"

    run_id = Column(String(64), primary_key=True, index=True)
    source = Column(String(32), index=True, nullable=False)
    status = Column(String(32), index=True, nullable=False)
    start_time = Column(DateTime, nullable=False, default=lambda: datetime.now(timezone.utc))
    end_time = Column(DateTime, nullable=True)
    duration_seconds = Column(Float, nullable=True)
    items_fetched = Column(Integer, default=0)
    items_valid = Column(Integer, default=0)
    items_invalid = Column(Integer, default=0)
    items_duplicates = Column(Integer, default=0)
    items_persisted = Column(Integer, default=0)
    pages_processed = Column(Integer, default=0)
    schema_drift_detected = Column(Boolean, default=False)
    drift_score_percent = Column(Float, default=0.0)
    error_message = Column(Text, nullable=True)

    def to_dict(self):
        return {
            "run_id": self.run_id,
            "source": self.source,
            "status": self.status,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "duration_seconds": self.duration_seconds,
            "items_fetched": self.items_fetched,
            "items_valid": self.items_valid,
            "items_invalid": self.items_invalid,
            "items_duplicates": self.items_duplicates,
            "items_persisted": self.items_persisted,
            "pages_processed": self.pages_processed,
            "schema_drift_detected": self.schema_drift_detected,
            "drift_score_percent": self.drift_score_percent,
            "error_message": self.error_message,
        }


class DeadLetterDB(Base):
    """
    Dead-Letter Queue (DLQ) storing unparseable, malformed, or rejected records for debugging.
    """
    __tablename__ = "dead_letter_queue"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(String(64), index=True, nullable=False)
    source = Column(String(32), index=True, nullable=False)
    raw_payload = Column(Text, nullable=False)
    rejection_reason = Column(Text, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    def to_dict(self):
        return {
            "id": self.id,
            "run_id": self.run_id,
            "source": self.source,
            "raw_payload": self.raw_payload,
            "rejection_reason": self.rejection_reason,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


# Database Engine and Session Factory
connect_args = {"check_same_thread": False} if settings.DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(settings.DATABASE_URL, connect_args=connect_args, echo=settings.DEBUG)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
from sqlalchemy import text


def init_db():
    """Initializes all database tables and ensures schema consistency."""
    Base.metadata.create_all(bind=engine)
    with engine.connect() as conn:
        try:
            conn.execute(text("ALTER TABLE jobs ADD COLUMN city VARCHAR(128) DEFAULT 'Bengaluru'"))
            conn.commit()
        except Exception:
            pass
        try:
            conn.execute(text("ALTER TABLE jobs ADD COLUMN country VARCHAR(64) DEFAULT 'India'"))
            conn.commit()
        except Exception:
            pass


def get_db() -> Generator[Session, None, None]:
    """Dependency injection helper for database sessions."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
