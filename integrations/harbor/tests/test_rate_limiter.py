import asyncio
import pytest
import httpx
from rate_limiter import HarborRateLimiter, RateLimitInfo


class TestRateLimiter:
    @pytest.mark.asyncio
    async def test_semaphore_concurrency_control(self) -> None:
        limiter = HarborRateLimiter(max_concurrent=2)
        counter = 0
        max_concurrent = 0

        async def task() -> None:
            nonlocal counter, max_concurrent
            async with limiter:
                counter += 1
                max_concurrent = max(max_concurrent, counter)
                await asyncio.sleep(0.1)
                counter -= 1

        await asyncio.gather(*[task() for _ in range(5)])

        assert max_concurrent <= 2

    @pytest.mark.asyncio
    async def test_rate_limit_info_parsing(self) -> None:
        limiter = HarborRateLimiter()
        headers = httpx.Headers(
            {
                "x-ratelimit-limit": "100",
                "x-ratelimit-remaining": "50",
                "x-ratelimit-reset": "30",
            }
        )

        info = limiter.update_rate_limits(headers, "test_resource")

        assert info is not None
        assert info.limit == 100
        assert info.remaining == 50
        assert info.seconds_until_reset == 30
        assert info.utilization_percentage == 50.0

    @pytest.mark.asyncio
    async def test_proactive_sleep_on_low_remaining(self) -> None:
        limiter = HarborRateLimiter(minimum_limit_remaining=10)
        limiter.rate_limit_info = RateLimitInfo(
            limit=100, remaining=5, seconds_until_reset=0
        )

        import time

        start = time.time()

        async with limiter:
            pass

        elapsed = time.time() - start
        assert elapsed < 0.1
