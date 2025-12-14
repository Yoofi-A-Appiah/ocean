import asyncio
from dataclasses import dataclass
from typing import Any, Optional, Type

import httpx
from loguru import logger
from pydantic import BaseModel, Field

MAX_CONCURRENT_REQUESTS = 10
MINIMUM_LIMIT_REMAINING = 5


@dataclass
class RateLimitInfo:
    limit: int
    remaining: int
    seconds_until_reset: int

    @property
    def utilization_percentage(self) -> float:
        if self.limit <= 0:
            return 0.0
        used = self.limit - self.remaining
        return max(0.0, min(100.0, (used / self.limit) * 100.0))


class RateLimiterRequiredHeaders(BaseModel):
    x_ratelimit_limit: Optional[str] = Field(alias="x-ratelimit-limit", default=None)
    x_ratelimit_remaining: Optional[str] = Field(
        alias="x-ratelimit-remaining", default=None
    )
    x_ratelimit_reset: Optional[str] = Field(alias="x-ratelimit-reset", default=None)


class HarborRateLimiter:
    def __init__(
        self,
        max_concurrent: int = MAX_CONCURRENT_REQUESTS,
        minimum_limit_remaining: int = MINIMUM_LIMIT_REMAINING,
    ) -> None:
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._lock = asyncio.Lock()
        self.rate_limit_info: Optional[RateLimitInfo] = None
        self._minimum_limit_remaining = minimum_limit_remaining

    async def __aenter__(self) -> "HarborRateLimiter":
        await self._semaphore.acquire()
        async with self._lock:
            if self.rate_limit_info and (
                self.rate_limit_info.remaining <= self._minimum_limit_remaining
            ):
                sleep_seconds = self.rate_limit_info.seconds_until_reset
                if sleep_seconds > 0:
                    logger.warning(
                        f"Harbor rate limit approaching, pausing for {sleep_seconds:.2f}s "
                        f"({self.rate_limit_info.remaining}/{self.rate_limit_info.limit} remaining, "
                        f"{self.rate_limit_info.utilization_percentage:.1f}% used)"
                    )
                    await asyncio.sleep(sleep_seconds)
        return self

    async def __aexit__(
        self,
        _exc_type: Optional[Type[BaseException]],
        _exc_val: Optional[BaseException],
        _exc_tb: Optional[Any],
    ) -> None:
        self._semaphore.release()

    def _parse_rate_limit_headers(
        self, headers: RateLimiterRequiredHeaders
    ) -> Optional[RateLimitInfo]:
        if not (
            headers.x_ratelimit_limit
            and headers.x_ratelimit_remaining
            and headers.x_ratelimit_reset
        ):
            return None

        return RateLimitInfo(
            limit=int(headers.x_ratelimit_limit),
            remaining=int(headers.x_ratelimit_remaining),
            seconds_until_reset=int(headers.x_ratelimit_reset),
        )

    def update_rate_limits(
        self, headers: httpx.Headers, resource: str
    ) -> Optional[RateLimitInfo]:
        rate_limit_headers = RateLimiterRequiredHeaders(**headers)
        info = self._parse_rate_limit_headers(rate_limit_headers)
        if info:
            self.rate_limit_info = info
            logger.debug(
                f"Rate limit for {resource}: {info.remaining}/{info.limit} remaining "
                f"({info.utilization_percentage:.1f}% used, resets in {info.seconds_until_reset}s)"
            )
        return info
