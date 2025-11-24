"""Example demonstrating the use of RetryClientSession with retry, traffic control, and degradation."""

import asyncio
import re
from aiohttp import (
    RetryClientSession,
    RetryConfig,
    RetryRule,
    TrafficControlConfig,
    TrafficControlRule,
    DegradationConfig,
    ClientResponse,
    RequestInfo,
)


async def degrade_handler(info: RequestInfo, kwargs: dict) -> ClientResponse:
    """Example degradation handler that returns a fake response."""
    print(f"Degrading request to {info.url}")
    # In a real scenario, you would return a cached response or use a fallback service
    class FakeResponse:
        status = 200
        url = info.url

        async def read(self):
            return b'{"message": "Degraded response"}'

        async def json(self):
            return {"message": "Degraded response"}

        async def release(self):
            pass

    return FakeResponse()


async def main():
    # Configure retry rules
    retry_config = RetryConfig(
        default_rule=RetryRule(
            status_codes={500, 502, 503, 504, 429},
            method_allowlist={"GET", "HEAD", "OPTIONS"},
            max_retry_count=3,
            backoff_strategy="exponential",
            backoff_base=1.0,
            backoff_factor=2.0,
        ),
        domain_rules={
            "api.example.com": RetryRule(max_retry_count=5),
        },
        path_rules={
            re.compile(r"/api/v1/users/.*"): RetryRule(max_retry_count=2),
        },
        blacklist_domains={"api.badexample.com"},
    )

    # Configure traffic control rules
    traffic_config = TrafficControlConfig(
        default_rule=TrafficControlRule(
            qps_limit=10,
            concurrency_limit=5,
            strategy="queue",
            queue_timeout=5.0,
        ),
        domain_rules={
            "api.example.com": TrafficControlRule(qps_limit=20, concurrency_limit=10),
        },
        path_rules={
            re.compile(r"/api/v1/users/.*"): TrafficControlRule(qps_limit=15, concurrency_limit=8),
        },
        method_path_rules={
            ("GET", re.compile(r"/api/v1/heavy/.*")): TrafficControlRule(qps_limit=5, concurrency_limit=3),
        },
    )

    # Configure degradation
    degradation_config = DegradationConfig(
        consecutive_failures_threshold=3,
        degradation_duration=30.0,
        degrade_handler=degrade_handler,
    )

    # Create retry client session
    async with RetryClientSession(
        retry_config=retry_config,
        traffic_control_config=traffic_config,
        degradation_config=degradation_config,
        stats_callback=lambda stats: print(f"Stats updated: {stats}"),
    ) as session:
        # Example 1: Normal request that will be retried on 5xx
        try:
            response = await session.get("https://api.example.com/data")
            print(f"Response status: {response.status}")
            data = await response.json()
            print(f"Response data: {data}")
        except Exception as e:
            print(f"Request failed: {e}")

        # Example 2: Request that will be degraded after consecutive failures
        for i in range(5):
            try:
                response = await session.get("https://api.failingexample.com/data")
                print(f"Attempt {i+1} response status: {response.status}")
            except Exception as e:
                print(f"Attempt {i+1} failed: {e}")

        # Example 3: Request to a blacklisted domain (no retries)
        try:
            response = await session.get("https://api.badexample.com/data")
            print(f"Blacklisted domain response status: {response.status}")
        except Exception as e:
            print(f"Blacklisted domain request failed: {e}")


if __name__ == "__main__":
    asyncio.run(main())
