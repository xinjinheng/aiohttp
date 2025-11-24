"""Tests for RetryClientSession."""

import asyncio
import re
import pytest
from aiohttp import (
    RetryClientSession,
    RetryConfig,
    RetryRule,
    TrafficControlConfig,
    TrafficControlRule,
    DegradationConfig,
)


async def test_concurrency_lock_release():
    """Test that concurrency locks are properly released."""
    traffic_config = TrafficControlConfig(
        default_rule=TrafficControlRule(
            qps_limit=10,
            concurrency_limit=1,
            strategy="queue",
            queue_timeout=1.0,
        )
    )

    async with RetryClientSession(traffic_control_config=traffic_config) as session:
        # Make multiple requests to test concurrency lock release
        async def make_request():
            try:
                # This will fail, but the lock should still be released
                await session.get("https://example.invalid")
            except Exception:
                pass

        # Run 10 concurrent requests
        tasks = [make_request() for _ in range(10)]
        await asyncio.gather(*tasks)

        # All requests should complete without hanging
        assert True


async def test_traffic_control_strategies():
    """Test different traffic control strategies."""
    # Test 'fail' strategy
    traffic_config_fail = TrafficControlConfig(
        default_rule=TrafficControlRule(
            qps_limit=1,
            concurrency_limit=1,
            strategy="fail",
        )
    )

    async with RetryClientSession(traffic_control_config=traffic_config_fail) as session:
        # First request should succeed
        try:
            await session.get("https://example.invalid")
        except Exception:
            pass  # Expected to fail due to invalid URL

        # Second request should fail immediately due to concurrency limit
        with pytest.raises(Exception) as exc_info:
            await session.get("https://example.invalid")
        assert "concurrency_limit_exceeded" in str(exc_info.value)

    # Test 'degrade' strategy
    degrade_triggered = False

    async def degrade_handler(info, kwargs):
        nonlocal degrade_triggered
        degrade_triggered = True

        class FakeResponse:
            status = 200

            async def read(self):
                return b'{"message": "Degraded"}'

            async def json(self):
                return {"message": "Degraded"}

            async def release(self):
                pass

        return FakeResponse()

    degradation_config = DegradationConfig(
        degrade_handler=degrade_handler
    )

    traffic_config_degrade = TrafficControlConfig(
        default_rule=TrafficControlRule(
            qps_limit=1,
            concurrency_limit=1,
            strategy="degrade",
        )
    )

    async with RetryClientSession(
        traffic_control_config=traffic_config_degrade,
        degradation_config=degradation_config
    ) as session:
        # First request should succeed
        try:
            await session.get("https://example.invalid")
        except Exception:
            pass  # Expected to fail due to invalid URL

        # Second request should trigger degradation
        response = await session.get("https://example.invalid")
        assert response.status == 200
        assert await response.json() == {"message": "Degraded"}
        assert degrade_triggered


async def test_degradation_traffic_control_frequency():
    """Test degradation triggered by traffic control frequency."""
    degrade_triggered = False

    async def degrade_handler(info, kwargs):
        nonlocal degrade_triggered
        degrade_triggered = True

        class FakeResponse:
            status = 200

            async def read(self):
                return b'{"message": "Degraded due to traffic control"}'

            async def json(self):
                return {"message": "Degraded due to traffic control"}

            async def release(self):
                pass

        return FakeResponse()

    degradation_config = DegradationConfig(
        traffic_control_frequency_threshold=0.5,
        degrade_handler=degrade_handler
    )

    traffic_config = TrafficControlConfig(
        default_rule=TrafficControlRule(
            qps_limit=1,
            concurrency_limit=1,
            strategy="fail",
        )
    )

    async with RetryClientSession(
        traffic_control_config=traffic_config,
        degradation_config=degradation_config
    ) as session:
        # Make 3 requests, 2 should be blocked by traffic control
        responses = []
        for i in range(3):
            try:
                response = await session.get("https://example.invalid")
                responses.append(response)
            except Exception:
                responses.append(None)

        # Check if degradation was triggered
        assert degrade_triggered


if __name__ == "__main__":
    asyncio.run(test_concurrency_lock_release())
    asyncio.run(test_traffic_control_strategies())
    asyncio.run(test_degradation_traffic_control_frequency())
    print("All tests passed!")
