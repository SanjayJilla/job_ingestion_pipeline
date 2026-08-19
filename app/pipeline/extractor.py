"""
Source Extractors for low-risk, public job listing feeds (Arbeitnow, Jobicy, RemoteOK, and Sandbox).
"""
import abc
import logging
from typing import Any, AsyncGenerator, Dict, List, Optional
from app.models.schema import JobSource
from app.pipeline.client import ResilientHTTPClient

logger = logging.getLogger("ingestion.extractor")


class BaseJobExtractor(abc.ABC):
    """
    Abstract base extractor defining the ingestion contract.
    """
    def __init__(self, source: JobSource):
        self.source = source
        self.client = ResilientHTTPClient(source_name=source.value)

    @abc.abstractmethod
    async def extract_batches(self, max_pages: int = 2) -> AsyncGenerator[List[Dict[str, Any]], None]:
        """
        Yields raw unvalidated job listing batches page by page.
        """
        pass


class ArbeitnowExtractor(BaseJobExtractor):
    """
    Live HTTP Extractor for Arbeitnow Open API.
    Fetches real-time open developer and tech jobs with live apply links.
    """
    BASE_URL = "https://www.arbeitnow.com/api/job-board-api"

    def __init__(self):
        super().__init__(JobSource.ARBEITNOW)

    async def extract_batches(self, max_pages: int = 2) -> AsyncGenerator[List[Dict[str, Any]], None]:
        current_page = 1
        next_url: Optional[str] = self.BASE_URL

        while next_url and current_page <= max_pages:
            logger.info(f"[Arbeitnow] Fetching live HTTP jobs page {current_page} from {next_url}")
            response = await self.client.get_with_retry(next_url)
            data = response.json()
            items = data.get("data", [])
            if not items:
                logger.info(f"[Arbeitnow] Page {current_page} returned 0 items. Ending pagination.")
                break
            yield items
            next_url = data.get("links", {}).get("next")
            current_page += 1


class JobicyExtractor(BaseJobExtractor):
    """
    Live HTTP Extractor for Jobicy Open Remote Jobs API.
    Fetches live open positions with direct apply URLs and salary details.
    """
    BASE_URL = "https://jobicy.com/api/v2/remote-jobs"

    def __init__(self):
        super().__init__(JobSource.JOBICY_INDIA)

    async def extract_batches(self, max_pages: int = 1) -> AsyncGenerator[List[Dict[str, Any]], None]:
        logger.info(f"[Jobicy] Fetching live HTTP jobs from {self.BASE_URL}")
        response = await self.client.get_with_retry(self.BASE_URL, params={"count": 50})
        data = response.json()
        jobs = data.get("jobs", [])
        if jobs:
            yield jobs


class RemotiveExtractor(BaseJobExtractor):
    """
    Live HTTP Extractor for Remotive Public API.
    Fetches live active tech jobs across development, data, and devops with direct application links.
    """
    BASE_URL = "https://remotive.com/api/remote-jobs"

    def __init__(self):
        super().__init__(JobSource.INDIA_JOBS)

    async def extract_batches(self, max_pages: int = 1) -> AsyncGenerator[List[Dict[str, Any]], None]:
        logger.info(f"[Remotive] Fetching live HTTP jobs from {self.BASE_URL}")
        response = await self.client.get_with_retry(self.BASE_URL, params={"limit": 50})
        data = response.json()
        jobs = data.get("jobs", [])
        if jobs:
            yield jobs


class RemoteOKExtractor(BaseJobExtractor):
    """
    Live HTTP Extractor for RemoteOK Public API.
    Fetches live developer postings with direct apply links.
    """
    BASE_URL = "https://remoteok.com/api"

    def __init__(self):
        super().__init__(JobSource.REMOTEOK)

    async def extract_batches(self, max_pages: int = 1) -> AsyncGenerator[List[Dict[str, Any]], None]:
        logger.info(f"[RemoteOK] Fetching live HTTP jobs from {self.BASE_URL}")
        response = await self.client.get_with_retry(self.BASE_URL)
        data = response.json()
        listings = [item for item in data if isinstance(item, dict) and "position" in item]
        if listings:
            yield listings


class SandboxExtractor(BaseJobExtractor):
    """
    Controlled sandbox generator for deterministic integration testing and resilience demonstrations.
    """
    def __init__(self, inject_drift: bool = False, count: int = 10):
        super().__init__(JobSource.SANDBOX)
        self.inject_drift = inject_drift
        self.count = count

    async def extract_batches(self, max_pages: int = 1) -> AsyncGenerator[List[Dict[str, Any]], None]:
        from datetime import datetime, timezone
        simulated_records = []
        now_str = datetime.now(timezone.utc).isoformat()
        indian_cities = ["Bengaluru", "Hyderabad", "Pune", "Mumbai", "Delhi NCR", "Chennai"]

        for i in range(1, self.count + 1):
            city = indian_cities[i % len(indian_cities)]
            if self.inject_drift and (i % 3 == 0):
                # Malformed / drifted record
                simulated_records.append({
                    "drift_anomaly_field": f"corrupted_{i}",
                    "raw_text": "Missing canonical keys completely",
                })
            else:
                simulated_records.append({
                    "id": f"india_sandbox_{i}",
                    "title": f"Senior Staff Engineer #{i} (Distributed Systems)",
                    "company_name": f"Nexus Tech Labs India",
                    "location": f"{city}, India",
                    "city": city,
                    "country": "India",
                    "remote": i % 2 == 0,
                    "url": f"https://example-sandbox.in/jobs/{i}",
                    "salary": f"₹{24 + i},00,000 - ₹{36 + i},00,000 LPA",
                    "tags": ["python", "fastapi", "distributed-systems", "k8s", "aws"],
                    "description": f"<p>Exciting role #{i} designing high-scale backend services in {city}, India.</p>",
                    "created_at": now_str,
                })

        yield simulated_records


def get_extractor(source: JobSource, **kwargs) -> BaseJobExtractor:
    """Factory helper returning appropriate extractor instance."""
    if source == JobSource.INDIA_JOBS or source == JobSource.HASJOB:
        return RemotiveExtractor()
    elif source == JobSource.JOBICY_INDIA:
        return JobicyExtractor()
    elif source == JobSource.ARBEITNOW:
        return ArbeitnowExtractor()
    elif source == JobSource.REMOTEOK:
        return RemoteOKExtractor()
    elif source == JobSource.SANDBOX:
        return SandboxExtractor(**kwargs)
    raise ValueError(f"Unsupported job source: {source}")
