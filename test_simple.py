import asyncio
import logging
from http import HTTPStatus
import aiohttp
from aiohttp import web

# Configure logging
logging.basicConfig(level=logging.DEBUG)
_LOGGER = logging.getLogger(__name__)

# Simple test endpoint
async def handle_test(request):
    return web.json_response({"message": "Hello, world!"})

async def main():
    # Create a simple web server
    app = web.Application()
    app.add_routes([web.get('/test', handle_test)])
    
    # Run the server
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, 'localhost', 8081)
    await site.start()
    
    try:
        # Test RetryClient
        _LOGGER.info("Testing RetryClient...")
        async with aiohttp.RetryClient() as session:
            async with session.get('http://localhost:8081/test') as resp:
                _LOGGER.info(f"Response status: {resp.status}")
                data = await resp.json()
                _LOGGER.info(f"Response data: {data}")
                assert resp.status == HTTPStatus.OK
                assert data['message'] == 'Hello, world!'
        _LOGGER.info("Test passed!")
    finally:
        # Clean up
        await runner.cleanup()

if __name__ == "__main__":
    asyncio.run(main())
