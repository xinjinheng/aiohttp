#!/usr/bin/env python3
"""Simple test to check module imports and basic functionality."""

import sys
import asyncio
from aiohttp import (
    RetryClientSession,
    RetryConfig,
    TrafficControlConfig,
    TrafficControlRule,
)

async def main():
    print("Testing module imports...")
    print(f"RetryClientSession: {RetryClientSession}")
    print(f"RetryConfig: {RetryConfig}")
    print(f"TrafficControlConfig: {TrafficControlConfig}")
    print(f"TrafficControlRule: {TrafficControlRule}")
    print("Imports successful!")
    
    # Test creating a session with retry and traffic control
    print("\nCreating session with retry and traffic control...")
    traffic_config = TrafficControlConfig(
        default_rule=TrafficControlRule(qps_limit=10, concurrency_limit=5)
    )
    
    async with RetryClientSession(
        retry_config=RetryConfig(),
        traffic_control_config=traffic_config
    ) as session:
        print("Session created successfully!")
        
        # Test basic request (will fail but show that the client is working)
        print("\nTesting basic request...")
        try:
            response = await session.get("https://example.invalid")
            print(f"Response status: {response.status}")
        except Exception as e:
            print(f"Request failed (expected): {type(e).__name__}: {e}")
    
    print("\nAll tests completed!")

if __name__ == "__main__":
    asyncio.run(main())