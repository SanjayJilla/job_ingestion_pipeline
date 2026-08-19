"""
Schema Normalization, Payload Sanitization, and Validation Engine.
"""
from datetime import datetime, timezone
import logging
import re
from typing import Any, Dict, List, Optional, Tuple
from dateutil import parser as date_parser
from pydantic import ValidationError
from app.models.schema import CanonicalJob, JobSource

logger = logging.getLogger("ingestion.normalizer")


class JobNormalizer:
    """
    Transforms heterogeneous, unvalidated raw payloads into validated CanonicalJob models.
    """

    @classmethod
    def normalize_record(cls, source: JobSource, raw: Dict[str, Any]) -> Tuple[Optional[CanonicalJob], Optional[str]]:
        """
        Attempts to normalize and validate a raw source item.
        Returns (CanonicalJob, None) on success or (None, error_reason) on failure.
        """
        try:
            standardized_dict = cls._map_to_standard_shape(source, raw)
            if not standardized_dict:
                return None, "Empty payload or incompatible structure"

            # Compute canonical dedup hash
            dedup_hash = CanonicalJob.generate_dedup_hash(
                source=source.value,
                company=standardized_dict.get("company", ""),
                title=standardized_dict.get("title", ""),
                url=standardized_dict.get("url", ""),
            )
            standardized_dict["dedup_hash"] = dedup_hash
            standardized_dict["source"] = source
            standardized_dict["raw_payload_sample"] = {k: v for k, v in list(raw.items())[:6]}

            job = CanonicalJob(**standardized_dict)
            return job, None

        except ValidationError as val_err:
            error_msgs = "; ".join([f"{e['loc']}: {e['msg']}" for e in val_err.errors()])
            return None, f"Schema validation error: {error_msgs}"
        except Exception as exc:
            return None, f"Unexpected normalization error: {str(exc)}"

    @classmethod
    def _map_to_standard_shape(cls, source: JobSource, raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if not isinstance(raw, dict) or not raw:
            return None

        if source in (JobSource.INDIA_JOBS, JobSource.HASJOB):
            # Remotive / Indian Tech API shape
            return {
                "external_id": str(raw.get("id") or ""),
                "title": raw.get("title"),
                "company": raw.get("company_name") or raw.get("company"),
                "location": raw.get("candidate_required_location") or raw.get("location") or "Bengaluru, India / Remote",
                "city": "Bengaluru" if "india" in str(raw.get("candidate_required_location", "")).lower() else "Remote",
                "country": "India",
                "is_remote": True,
                "url": raw.get("url") or f"https://remotive.com/job/{raw.get('id', '')}",
                "salary_raw": raw.get("salary"),
                "tags": raw.get("tags") if isinstance(raw.get("tags"), list) else [],
                "description_snippet": raw.get("description") or "",
                "posted_at": cls._parse_timestamp(raw.get("publication_date") or raw.get("pubDate") or raw.get("created_at")),
            }

        elif source == JobSource.JOBICY_INDIA:
            return {
                "external_id": str(raw.get("id") or ""),
                "title": raw.get("jobTitle"),
                "company": raw.get("companyName"),
                "location": raw.get("jobGeo") or "Remote (India Eligible)",
                "city": "Remote",
                "country": "India",
                "is_remote": True,
                "url": raw.get("url") or "",
                "salary_raw": str(raw.get("annualSalaryMin") or "") if raw.get("annualSalaryMin") else None,
                "tags": [t.strip() for t in raw.get("jobIndustry", "").split(",") if t.strip()] if isinstance(raw.get("jobIndustry"), str) else [],
                "description_snippet": raw.get("jobExcerpt") or raw.get("jobDescription") or "",
                "posted_at": cls._parse_timestamp(raw.get("pubDate")),
            }

        elif source == JobSource.ARBEITNOW:
            return {
                "external_id": str(raw.get("slug") or raw.get("id") or ""),
                "title": raw.get("title"),
                "company": raw.get("company_name"),
                "location": raw.get("location") or "Remote",
                "city": "Remote",
                "country": "Global",
                "is_remote": bool(raw.get("remote", True)),
                "url": raw.get("url") or f"https://www.arbeitnow.com/jobs/{raw.get('slug', '')}",
                "salary_raw": None,
                "tags": raw.get("tags") if isinstance(raw.get("tags"), list) else [],
                "description_snippet": raw.get("description") or "",
                "posted_at": cls._parse_timestamp(raw.get("created_at")),
            }

        elif source == JobSource.REMOTEOK:
            return {
                "external_id": str(raw.get("id") or ""),
                "title": raw.get("position"),
                "company": raw.get("company"),
                "location": raw.get("location") or "Remote",
                "city": "Remote",
                "country": "Global",
                "is_remote": True,
                "url": raw.get("url") or f"https://remoteok.com/l/{raw.get('id', '')}",
                "salary_raw": f"${raw.get('salary_min', '')} - ${raw.get('salary_max', '')}" if raw.get("salary_min") else None,
                "tags": raw.get("tags") if isinstance(raw.get("tags"), list) else [],
                "description_snippet": raw.get("description") or "",
                "posted_at": cls._parse_timestamp(raw.get("date")),
            }

        elif source == JobSource.SANDBOX:
            return {
                "external_id": str(raw.get("id") or ""),
                "title": raw.get("title"),
                "company": raw.get("company_name"),
                "location": raw.get("location") or "Bengaluru, India",
                "city": raw.get("city") or "Bengaluru",
                "country": raw.get("country") or "India",
                "is_remote": bool(raw.get("remote", False)),
                "url": raw.get("url") or "",
                "salary_raw": raw.get("salary"),
                "tags": raw.get("tags") if isinstance(raw.get("tags"), list) else [],
                "description_snippet": raw.get("description") or "",
                "posted_at": cls._parse_timestamp(raw.get("created_at")),
            }

        return None

    @staticmethod
    def _parse_timestamp(val: Any) -> Optional[datetime]:
        if not val:
            return None
        if isinstance(val, (int, float)):
            try:
                return datetime.fromtimestamp(val, tz=timezone.utc)
            except Exception:
                return None
        if isinstance(val, str):
            try:
                return date_parser.parse(val)
            except Exception:
                return None
        return None
