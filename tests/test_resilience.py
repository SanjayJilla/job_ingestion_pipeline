"""
Tests for resilience, circuit breaker state machine, schema drift detection, and Dead-Letter Queue.
"""
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from app.database import Base, DeadLetterDB, JobDB
from app.models.schema import IngestionRunStatus, JobSource
from app.pipeline.client import CircuitBreaker, CircuitBreakerOpenException
from app.pipeline.runner import PipelineRunner


@pytest.fixture
def in_memory_db():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(bind=engine)
    TestingSession = sessionmaker(bind=engine)
    session = TestingSession()
    yield session
    session.close()


def test_circuit_breaker_state_transitions():
    cb = CircuitBreaker(name="test_source", failure_threshold=3, reset_timeout_seconds=0.1)

    assert cb.state == "CLOSED"
    assert cb.can_execute() is True

    # 1st failure
    cb.record_failure()
    assert cb.state == "CLOSED"

    # 2nd failure
    cb.record_failure()
    assert cb.state == "CLOSED"

    # 3rd failure -> trips breaker
    cb.record_failure()
    assert cb.state == "OPEN"
    assert cb.can_execute() is False

    # Wait for cooldown
    import time
    time.sleep(0.15)

    # Transition to HALF_OPEN probe state
    assert cb.can_execute() is True
    assert cb.state == "HALF_OPEN"

    # Success closes the breaker
    cb.record_success()
    assert cb.state == "CLOSED"
    assert cb.failure_count == 0


@pytest.mark.asyncio
async def test_schema_drift_detection_and_dlq(in_memory_db):
    """
    Simulates a run with corrupted payloads to verify that:
    1. Valid items are stored.
    2. Corrupted items are routed to Dead-Letter Queue.
    3. Schema drift is flagged when failure rate >= threshold.
    """
    runner = PipelineRunner(in_memory_db)

    # Ingest sandbox data with injected drift (10 items total, ~3 corrupted)
    report = await runner.execute_run(
        source=JobSource.SANDBOX,
        max_pages=1,
        inject_sandbox_drift=True,
    )

    assert report.items_fetched == 10
    assert report.items_valid == 7
    assert report.items_invalid == 3
    assert report.schema_drift_detected is True
    assert report.drift_score_percent == 30.0
    assert report.status == IngestionRunStatus.PARTIAL

    # Verify DLQ entries
    dlq_items = in_memory_db.query(DeadLetterDB).all()
    assert len(dlq_items) == 3
    for dlq in dlq_items:
        assert "Schema validation error" in dlq.rejection_reason

    # Verify canonical jobs stored
    jobs = in_memory_db.query(JobDB).all()
    assert len(jobs) == 7


@pytest.mark.asyncio
async def test_idempotent_deduplication(in_memory_db):
    """
    Verify that executing repeated runs against the same source does not create duplicate rows.
    """
    runner = PipelineRunner(in_memory_db)

    # First run
    report1 = await runner.execute_run(source=JobSource.SANDBOX, max_pages=1, inject_sandbox_drift=False)
    assert report1.items_persisted == 10
    assert report1.items_duplicates == 0

    total_jobs_after_run1 = in_memory_db.query(JobDB).count()
    assert total_jobs_after_run1 == 10

    # Second run with identical data
    report2 = await runner.execute_run(source=JobSource.SANDBOX, max_pages=1, inject_sandbox_drift=False)
    assert report2.items_persisted == 0
    assert report2.items_duplicates == 10

    # DB total count must remain 10
    total_jobs_after_run2 = in_memory_db.query(JobDB).count()
    assert total_jobs_after_run2 == 10
