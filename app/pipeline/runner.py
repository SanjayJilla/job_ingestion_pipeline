"""
Pipeline Orchestrator: Runs extraction, validation, deduplication, and persistence
while tracking telemetry and schema drift.
"""
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Optional
from sqlalchemy.orm import Session
from app.config import settings
from app.database import DeadLetterDB, IngestionRunDB, JobDB
from app.models.schema import (
    CanonicalJob,
    IngestionRunReport,
    IngestionRunStatus,
    JobSource,
)
from app.pipeline.client import CircuitBreakerOpenException
from app.pipeline.extractor import get_extractor
from app.pipeline.normalizer import JobNormalizer

logger = logging.getLogger("ingestion.runner")


class PipelineRunner:
    """
    Coordinates end-to-end resilient ingestion runs for any designated source.
    """

    def __init__(self, db: Session):
        self.db = db

    async def execute_run(
        self,
        source: JobSource,
        max_pages: int = 2,
        inject_sandbox_drift: bool = False,
    ) -> IngestionRunReport:
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        start_time = datetime.now(timezone.utc)
        logger.info(f"[{run_id}] Starting ingestion run for source: {source.value}")

        report = IngestionRunReport(
            run_id=run_id,
            source=source,
            status=IngestionRunStatus.RUNNING,
            start_time=start_time,
        )

        # Record initial pending run record in DB
        db_run = IngestionRunDB(
            run_id=run_id,
            source=source.value,
            status=IngestionRunStatus.RUNNING.value,
            start_time=start_time,
        )
        self.db.add(db_run)
        self.db.commit()

        try:
            extractor = get_extractor(source, inject_drift=inject_sandbox_drift)
            pages_count = 0

            async for batch in extractor.extract_batches(max_pages=max_pages):
                pages_count += 1
                report.items_fetched += len(batch)
                logger.info(f"[{run_id}] Processing batch of {len(batch)} items from page {pages_count}")

                for raw_item in batch:
                    job, error_msg = JobNormalizer.normalize_record(source, raw_item)

                    if not job:
                        report.items_invalid += 1
                        # Route malformed payload to Dead-Letter Queue
                        dlq_entry = DeadLetterDB(
                            run_id=run_id,
                            source=source.value,
                            raw_payload=json.dumps(raw_item),
                            rejection_reason=error_msg or "Unknown validation failure",
                        )
                        self.db.add(dlq_entry)
                        continue

                    report.items_valid += 1

                    # Idempotent Deduplication Check
                    existing_job = self.db.query(JobDB).filter(JobDB.dedup_hash == job.dedup_hash).first()
                    if existing_job:
                        report.items_duplicates += 1
                        # Update last seen timestamp without creating duplicate row
                        existing_job.last_updated_at = datetime.now(timezone.utc)
                    else:
                        # Persist new canonical job
                        new_job_db = JobDB(
                            dedup_hash=job.dedup_hash,
                            source=job.source.value,
                            external_id=job.external_id,
                            title=job.title,
                            company=job.company,
                            location=job.location,
                            city=job.city,
                            country=job.country,
                            is_remote=job.is_remote,
                            url=job.url,
                            salary_raw=job.salary_raw,
                            tags_json=json.dumps(job.tags),
                            description_snippet=job.description_snippet,
                            posted_at=job.posted_at,
                            ingested_at=job.ingested_at,
                        )
                        self.db.add(new_job_db)
                        report.items_persisted += 1

                self.db.commit()

            report.pages_processed = pages_count

            # Calculate Drift Metrics
            if report.items_fetched > 0:
                drift_score = (report.items_invalid / report.items_fetched) * 100.0
                report.drift_score_percent = round(drift_score, 2)
                if drift_score >= settings.DRIFT_WARNING_THRESHOLD_PERCENT:
                    report.schema_drift_detected = True
                    logger.warning(
                        f"[{run_id}] Schema Drift Warning! Failure rate: {report.drift_score_percent}% (Threshold: {settings.DRIFT_WARNING_THRESHOLD_PERCENT}%)"
                    )

            if report.items_invalid > 0 and report.items_valid > 0:
                report.status = IngestionRunStatus.PARTIAL
            elif report.items_fetched == 0:
                report.status = IngestionRunStatus.SUCCESS
            elif report.items_valid == 0:
                report.status = IngestionRunStatus.FAILED
            else:
                report.status = IngestionRunStatus.SUCCESS

        except CircuitBreakerOpenException as cbe:
            logger.error(f"[{run_id}] Run aborted: {str(cbe)}")
            report.status = IngestionRunStatus.CIRCUIT_BROKEN
            report.error_message = str(cbe)

        except Exception as exc:
            logger.exception(f"[{run_id}] Unhandled error during pipeline execution: {str(exc)}")
            report.status = IngestionRunStatus.FAILED
            report.error_message = str(exc)

        finally:
            end_time = datetime.now(timezone.utc)
            report.end_time = end_time
            report.duration_seconds = round((end_time - start_time).total_seconds(), 2)

            # Update DB Run Record
            db_run.status = report.status.value
            db_run.end_time = report.end_time
            db_run.duration_seconds = report.duration_seconds
            db_run.items_fetched = report.items_fetched
            db_run.items_valid = report.items_valid
            db_run.items_invalid = report.items_invalid
            db_run.items_duplicates = report.items_duplicates
            db_run.items_persisted = report.items_persisted
            db_run.pages_processed = report.pages_processed
            db_run.schema_drift_detected = report.schema_drift_detected
            db_run.drift_score_percent = report.drift_score_percent
            db_run.error_message = report.error_message

            self.db.commit()
            logger.info(
                f"[{run_id}] Run completed in {report.duration_seconds}s. Status: {report.status.value} (Fetched: {report.items_fetched}, Persisted: {report.items_persisted}, Dupes: {report.items_duplicates}, Invalid: {report.items_invalid})"
            )

        return report
