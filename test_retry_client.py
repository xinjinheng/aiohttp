import asyncio
import logging
from http import HTTPStatus
from typing import Optional

import aiohttp
from aiohttp import web
from aiohttp.web_app import Application
from aiohttp.web_routedef import RouteTableDef


logging.basicConfig(level=logging.INFO)
_LOGGER = logging.getLogger(__name__)


routes = RouteTableDef()


class TestServer:
    """Test server with stateful endpoints for retry testing."""

    def __init__(self):
        self.flaky_counter = 0
        self.protected_counter = 0
        self.always_fail_counter = 0

    @routes.get("/flaky")
    async def handle_flaky(self, request: web.Request) -> web.Response:
        """Endpoint that fails a few times before succeeding."""
        self.flaky_counter += 1
        _LOGGER.info(f"Flaky endpoint called, attempt: {self.flaky_counter}")

        # Fail the first 2 requests, succeed on the 3rd
        if self.flaky_counter <= 2:
            return web.Response(
                status=HTTPStatus.SERVICE_UNAVAILABLE,
                text=f"Service temporarily unavailable (attempt {self.flaky_counter})",
            )

        # Reset counter and return success
        self.flaky_counter = 0
        return web.json_response({
            "message": "Success after retries!",
            "data": "Important information retrieved"
        })

    @routes.get("/always-fail")
    async def handle_always_fail(self, request: web.Request) -> web.Response:
        """Endpoint that always returns an error."""
        self.always_fail_counter += 1
        _LOGGER.info(f"Always fail endpoint called, attempt: {self.always_fail_counter}")
        return web.Response(
            status=HTTPStatus.INTERNAL_SERVER_ERROR,
            text="Internal server error"
        )

    @routes.get("/status/{status}")
    async def handle_status(self, request: web.Request) -> web.Response:
        """Return the status code specified in the path."""
        status = int(request.match_info["status"])
        return web.Response(status=status, text=f"Status: {status}")


async def run_test_server() -> web.AppRunner:
    """Run a test server with various endpoints."""
    app = Application()
    app.add_routes(routes)
    app["test_server"] = TestServer()

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "localhost", 8080)
    await site.start()
    _LOGGER.info("Test server running on http://localhost:8080")
    return runner


async def test_flaky_endpoint():
    """Test retry client with a flaky endpoint that fails 2 times then succeeds."""
    _LOGGER.info("=== Testing flaky endpoint ===")

    # Create a retry client with 3 retries (total 4 attempts)
    async with aiohttp.RetryClient(max_retries=3) as session:
        try:
            async with session.get("http://localhost:8080/flaky") as resp:
                _LOGGER.info(f"Response status: {resp.status}")
                data = await resp.json()
                _LOGGER.info(f"Response data: {data}")
                assert resp.status == HTTPStatus.OK, f"Expected 200, got {resp.status}"
                assert data["message"] == "Success after retries!"
                _LOGGER.info("✓ Flaky endpoint test passed!")
        except Exception as e:
            _LOGGER.error(f"✗ Flaky endpoint test failed: {e}")
            raise


async def test_always_fail_endpoint():
    """Test retry client with an endpoint that always fails."""
    _LOGGER.info("\n=== Testing always fail endpoint ===")

    # Create a retry client with 2 retries (total 3 attempts)
    async with aiohttp.RetryClient(max_retries=2, initial_delay=0.1) as session:
        try:
            async with session.get("http://localhost:8080/always-fail") as resp:
                _LOGGER.info(f"Response status: {resp.status}")
                # We expect this to return 500 after all retries
                assert resp.status == HTTPStatus.INTERNAL_SERVER_ERROR, f"Expected 500, got {resp.status}"
                _LOGGER.info("✓ Always fail endpoint test passed!")
        except Exception as e:
            _LOGGER.error(f"✗ Always fail endpoint test failed: {e}")
            raise


async def test_custom_retry_statuses():
    """Test retry client with custom retry status codes."""
    _LOGGER.info("\n=== Testing custom retry statuses ===")

    # Create a retry client that only retries on 404 Not Found
    async with aiohttp.RetryClient(
        max_retries=2,
        retry_statuses={HTTPStatus.NOT_FOUND},
        initial_delay=0.1
    ) as session:
        try:
            async with session.get("http://localhost:8080/status/404") as resp:
                _LOGGER.info(f"Response status: {resp.status}")
                # We expect this to return 404 after all retries
                assert resp.status == HTTPStatus.NOT_FOUND, f"Expected 404, got {resp.status}"
                _LOGGER.info("✓ Custom retry statuses test passed!")
        except Exception as e:
            _LOGGER.error(f"✗ Custom retry statuses test failed: {e}")
            raise


async def test_no_retry_for_non_retry_status():
    """Test that retry client doesn't retry for non-retry status codes."""
    _LOGGER.info("\n=== Testing no retry for non-retry status ===")

    # Create a retry client that doesn't retry on 400 Bad Request
    async with aiohttp.RetryClient(
        max_retries=2,
        retry_statuses={HTTPStatus.INTERNAL_SERVER_ERROR},
        initial_delay=0.1
    ) as session:
        try:
            async with session.get("http://localhost:8080/status/400") as resp:
                _LOGGER.info(f"Response status: {resp.status}")
                # We expect this to return 400 immediately (no retries)
                assert resp.status == HTTPStatus.BAD_REQUEST, f"Expected 400, got {resp.status}"
                _LOGGER.info("✓ No retry for non-retry status test passed!")
        except Exception as e:
            _LOGGER.error(f"✗ No retry for non-retry status test failed: {e}")
            raise


async def test_post_request():
    """Test retry client with POST requests."""
    _LOGGER.info("\n=== Testing POST request with retry ===")

    # Create a retry client
    async with aiohttp.RetryClient(max_retries=2, initial_delay=0.1) as session:
        try:
            # Test with a JSON payload
            payload = {"key": "value"}
            async with session.post(
                "http://localhost:8080/status/503",
                json=payload
            ) as resp:
                _LOGGER.info(f"Response status: {resp.status}")
                # We expect this to return 503 after all retries
                assert resp.status == HTTPStatus.SERVICE_UNAVAILABLE, f"Expected 503, got {resp.status}"
                _LOGGER.info("✓ POST request test passed!")
        except Exception as e:
            _LOGGER.error(f"✗ POST request test failed: {e}")
            raise


async def main():
    """Run all tests."""
    runner = None
    try:
        # Start the test server
        runner = await run_test_server()

        # Run all tests
        await test_flaky_endpoint()
        await test_always_fail_endpoint()
        await test_custom_retry_statuses()
        await test_no_retry_for_non_retry_status()
        await test_post_request()

        _LOGGER.info("\n✅ All tests passed!")
    finally:
        # Clean up
        if runner:
            await runner.cleanup()
        _LOGGER.info("Test server stopped")


if __name__ == "__main__":
    asyncio.run(main())
