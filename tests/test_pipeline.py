"""
Tests for schema normalization, validation, and deduplication logic.
"""
import pytest
from app.models.schema import CanonicalJob, JobSource
from app.pipeline.normalizer import JobNormalizer


def test_canonical_job_dedup_hash_deterministic():
    """Verify that SHA-256 dedup hash is consistent and invariant to whitespace/casing."""
    hash1 = CanonicalJob.generate_dedup_hash(
        source="arbeitnow",
        company=" Acme Corp ",
        title="Senior Python Engineer",
        url="https://example.com/jobs/123?utm_source=feed",
    )
    hash2 = CanonicalJob.generate_dedup_hash(
        source="arbeitnow",
        company="acme corp",
        title="SENIOR PYTHON ENGINEER",
        url="https://example.com/jobs/123?utm_medium=email",
    )
    assert hash1 == hash2


def test_normalizer_arbeitnow_success():
    raw_payload = {
        "slug": "senior-backend-engineer-101",
        "title": " Senior Backend Engineer ",
        "company_name": "Stripe",
        "location": "Berlin, Germany",
        "remote": True,
        "url": "https://www.arbeitnow.com/jobs/senior-backend-engineer-101",
        "tags": ["python", "fastapi", "postgres"],
        "description": "<p>We are seeking a <strong>talented</strong> engineer.</p>",
        "created_at": 1713446400,
    }

    job, error = JobNormalizer.normalize_record(JobSource.ARBEITNOW, raw_payload)

    assert error is None
    assert job is not None
    assert job.title == "Senior Backend Engineer"
    assert job.company == "Stripe"
    assert job.is_remote is True
    assert "We are seeking a talented engineer." in job.description_snippet
    assert job.tags == ["python", "fastapi", "postgres"]


def test_normalizer_jobicy_success():
    raw_payload = {
        "id": 54321,
        "jobTitle": "Lead DevOps Architect",
        "companyName": "CloudScale Inc",
        "jobGeo": "India, Remote",
        "url": "https://jobicy.com/jobs/54321",
        "annualSalaryMin": "150000",
        "jobIndustry": "Cloud Computing, DevOps, SRE",
        "jobExcerpt": "Design multi-region Kubernetes clusters.",
        "pubDate": "2026-04-10T12:00:00Z",
    }

    job, error = JobNormalizer.normalize_record(JobSource.JOBICY_INDIA, raw_payload)

    assert error is None
    assert job is not None
    assert job.title == "Lead DevOps Architect"
    assert job.company == "CloudScale Inc"
    assert job.salary_raw == "150000"
    assert "Cloud Computing" in job.tags


def test_normalizer_india_jobs_success():
    raw_payload = {
        "id": 998877,
        "title": "Senior Backend Engineer (Python / Go)",
        "company_name": "Razorpay",
        "candidate_required_location": "India",
        "url": "https://remotive.com/remote-jobs/software-dev/senior-backend-engineer-998877",
        "salary": "₹28,00,000 - ₹42,00,000 LPA",
        "tags": ["python", "golang", "kafka"],
        "description": "<p>Build high-throughput payment pipelines scaling to millions of transactions.</p>",
        "publication_date": "2026-08-18T10:00:00Z",
    }

    job, error = JobNormalizer.normalize_record(JobSource.INDIA_JOBS, raw_payload)

    assert error is None
    assert job is not None
    assert job.title == "Senior Backend Engineer (Python / Go)"
    assert job.company == "Razorpay"
    assert job.city == "Bengaluru"
    assert job.country == "India"
    assert job.salary_raw == "₹28,00,000 - ₹42,00,000 LPA"
    assert "Build high-throughput payment pipelines" in job.description_snippet
    assert job.url == "https://remotive.com/remote-jobs/software-dev/senior-backend-engineer-998877"


def test_normalizer_rejects_missing_title():
    raw_payload = {
        "slug": "broken-job",
        "title": "",
        "company_name": "NoTitle Corp",
        "url": "https://example.com/job",
    }

    job, error = JobNormalizer.normalize_record(JobSource.ARBEITNOW, raw_payload)
    assert job is None
    assert "validation error" in error.lower()
