"""
Resilient Async HTTP Client with anti-fingerprint header entropy, exponential backoff,
jittered pacing, and circuit breaker protection.
"""
import asyncio
import logging
import random
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional
import httpx
from app.config import settings

logger = logging.getLogger("ingestion.client")

# Realistic browser User-Agent pool paired with consistent Client Hints
USER_AGENT_PROFILES = [
    {
        "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "sec-ch-ua": '"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "accept-language": "en-US,en;q=0.9",
        "accept": "application/json, text/plain, */*",
    },
    {
        "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
        "sec-ch-ua": '"Chromium";v="123", "Google Chrome";v="123", "Not-A.Brand";v="24"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"macOS"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "accept-language": "en-US,en;q=0.8",
        "accept": "application/json, text/plain, */*",
    },
    {
        "user-agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
        "sec-ch-ua": '"Chromium";v="122", "Google Chrome";v="122", "Not(A:Brand";v="24"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Linux"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "cross-site",
        "accept-language": "en-GB,en;q=0.9",
        "accept": "application/json, text/plain, */*",
    },
]


class CircuitBreakerOpenException(Exception):
    """Raised when request is blocked because circuit breaker is tripped."""
    pass


class CircuitBreaker:
    """
    Per-source Circuit Breaker pattern preventing continuous hammering of failing/blocking hosts.
    Transitions: CLOSED -> OPEN (on threshold consecutive failures) -> HALF_OPEN (after cooldown) -> CLOSED.
    """
    def __init__(self, name: str, failure_threshold: int = 3, reset_timeout_seconds: float = 60.0):
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout_seconds = reset_timeout_seconds
        self.failure_count = 0
        self.last_failure_time: Optional[float] = None
        self.state = "CLOSED"  # CLOSED, OPEN, HALF_OPEN

    def record_success(self):
        self.failure_count = 0
        self.state = "CLOSED"

    def record_failure(self):
        self.failure_count += 1
        self.last_failure_time = time.time()
        if self.failure_count >= self.failure_threshold:
            self.state = "OPEN"
            logger.error(f"[CircuitBreaker:{self.name}] Threshold exceeded ({self.failure_count}). State is now OPEN.")

    def can_execute(self) -> bool:
        if self.state == "CLOSED":
            return True
        if self.state == "OPEN":
            if self.last_failure_time and (time.time() - self.last_failure_time >= self.reset_timeout_seconds):
                self.state = "HALF_OPEN"
                logger.info(f"[CircuitBreaker:{self.name}] Cooldown elapsed. Transitioning to HALF_OPEN probe state.")
                return True
            return False
        if self.state == "HALF_OPEN":
            return True
        return False

    def get_status_dict(self) -> Dict[str, Any]:
        cooldown_rem = 0.0
        if self.state == "OPEN" and self.last_failure_time:
            cooldown_rem = max(0.0, self.reset_timeout_seconds - (time.time() - self.last_failure_time))
        return {
            "state": self.state,
            "failure_count": self.failure_count,
            "last_failure_time": datetime.fromtimestamp(self.last_failure_time, tz=timezone.utc).isoformat() if self.last_failure_time else None,
            "cooldown_remaining_seconds": round(cooldown_rem, 1),
        }


class ResilientHTTPClient:
    """
    High-resilience HTTP client configured with jitter, retries, backoff, and circuit breaker.
    """
    _circuit_breakers: Dict[str, CircuitBreaker] = {}

    def __init__(self, source_name: str):
        self.source_name = source_name
        if source_name not in self._circuit_breakers:
            self._circuit_breakers[source_name] = CircuitBreaker(
                name=source_name,
                failure_threshold=settings.CIRCUIT_BREAKER_FAIL_THRESHOLD,
                reset_timeout_seconds=settings.CIRCUIT_BREAKER_RESET_SECONDS,
            )
        self.breaker = self._circuit_breakers[source_name]

    @classmethod
    def get_all_breakers_status(cls) -> Dict[str, Any]:
        return {name: cb.get_status_dict() for name, cb in cls._circuit_breakers.items()}

    def _get_random_headers(self) -> Dict[str, str]:
        profile = random.choice(USER_AGENT_PROFILES)
        return {
            "User-Agent": profile["user-agent"],
            "sec-ch-ua": profile["sec-ch-ua"],
            "sec-ch-ua-mobile": profile["sec-ch-ua-mobile"],
            "sec-ch-ua-platform": profile["sec-ch-ua-platform"],
            "sec-fetch-dest": profile["sec-fetch-dest"],
            "sec-fetch-mode": profile["sec-fetch-mode"],
            "sec-fetch-site": profile["sec-fetch-site"],
            "Accept-Language": profile["accept-language"],
            "Accept": profile["accept"],
            "DNT": "1",
            "Connection": "keep-alive",
        }

    async def get_with_retry(
        self,
        url: str,
        params: Optional[Dict[str, Any]] = None,
        custom_headers: Optional[Dict[str, str]] = None,
        max_retries: int = settings.MAX_RETRIES_PER_REQUEST,
    ) -> httpx.Response:
        """
        Executes HTTP GET request with circuit breaker checks, randomized jitter,
        exponential backoff, and Retry-After header awareness.
        """
        if not self.breaker.can_execute():
            raise CircuitBreakerOpenException(
                f"Circuit breaker for '{self.source_name}' is OPEN. Cooldown in progress."
            )

        headers = self._get_random_headers()
        if custom_headers:
            headers.update(custom_headers)

        # Apply random inter-request jitter to emulate natural human cadence
        jitter = random.uniform(settings.INTER_REQUEST_JITTER_MIN, settings.INTER_REQUEST_JITTER_MAX)
        await asyncio.sleep(jitter)

        async with httpx.AsyncClient(
            headers=headers,
            timeout=settings.REQUEST_TIMEOUT_SECONDS,
            follow_redirects=True,
        ) as client:
            for attempt in range(1, max_retries + 1):
                try:
                    logger.debug(f"[{self.source_name}] GET {url} (Attempt {attempt}/{max_retries})")
                    response = await client.get(url, params=params)

                    # Handle Rate Limiting (429) or Server Errors (5xx)
                    if response.status_code == 429 or response.status_code >= 500:
                        retry_after = response.headers.get("Retry-After")
                        backoff = float(retry_after) if retry_after and retry_after.isdigit() else (settings.BASE_RETRY_DELAY_SECONDS * (2 ** (attempt - 1)) + random.uniform(0.1, 0.9))
                        logger.warning(
                            f"[{self.source_name}] Received HTTP {response.status_code}. Backing off for {backoff:.2f}s (Attempt {attempt})"
                        )
                        if attempt == max_retries:
                            self.breaker.record_failure()
                            response.raise_for_status()
                        await asyncio.sleep(backoff)
                        continue

                    # Success (2xx)
                    response.raise_for_status()
                    self.breaker.record_success()
                    return response

                except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                    logger.warning(f"[{self.source_name}] Request error on attempt {attempt}: {str(exc)}")
                    if attempt == max_retries:
                        self.breaker.record_failure()
                        raise
                    backoff = settings.BASE_RETRY_DELAY_SECONDS * (2 ** (attempt - 1)) + random.uniform(0.1, 0.5)
                    await asyncio.sleep(backoff)

        raise httpx.RequestError(f"Exhausted {max_retries} retries for {url}")
