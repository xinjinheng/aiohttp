import asyncio
import traceback
import aiohttp
from aiohttp import ClientTimeout
from aiohttp.web import AppRunner, TCPSite, web

async def test_health_check_stats():
    """Test health check statistics."""
    try:
        print("Running health check stats test...")
        # Create connector with health check interval
        conn = aiohttp.TCPConnector(health_check_interval=0.1, keepalive_timeout=0.1)
        print(f"Connector created: {conn}")
        
        # Create a mock response handler
        from unittest import mock
        from aiohttp.client_proto import ResponseHandler
        from aiohttp.client_reqrep import ConnectionKey
        from collections import deque
        
        proto = mock.create_autospec(ResponseHandler, spec_set=True, instance=True)
        proto.is_connected.return_value = True
        print(f"Mock proto created: {proto}")
        
        # Add connection to pool
        key = ConnectionKey("localhost", 80, False, True, None, None, None)
        conn._conns[key] = deque([(proto, 0.0)])
        print(f"Added connection to pool: key={key}, conn._conns={conn._conns}")
        
        # Wait for health check to run
        print("Waiting for health check to run...")
        await asyncio.sleep(0.2)
        
        # Verify connection was cleaned up
        print(f"After sleep, conn._conns={conn._conns}")
        print(f"Health check count: {conn._stats.health_check_count}")
        print(f"Stale connection count: {conn._stats.stale_connection_count}")
        
        assert key not in conn._conns
        assert conn._stats.stale_connection_count == 1
        assert conn._stats.health_check_count > 0
        
        await conn.close()
        print("Health check stats test passed!")
    except Exception as e:
        print(f"Health check stats test failed: {e}")
        traceback.print_exc()

async def test_timeout_stats():
    """Test timeout statistics."""
    try:
        print("\nRunning timeout stats test...")
        # Create a simple server that responds slowly
        async def handler(request):
            await asyncio.sleep(0.5)
            return web.Response(text="ok")
        
        app = web.Application()
        app.add_routes([web.get("/", handler)])
        print(f"Created app: {app}")
        
        runner = AppRunner(app)
        await runner.setup()
        print(f"Runner setup completed: {runner}")
        
        site = TCPSite(runner, "localhost", 8888)
        await site.start()
        print(f"Site started: {site}")
        
        # Create connector with short timeout
        conn = aiohttp.TCPConnector(health_check_interval=0)
        print(f"Connector created: {conn}")
        
        timeout = ClientTimeout(total=0.1)
        print(f"Timeout set: {timeout}")
        
        # Make a request that will timeout
        print("Making request...")
        try:
            async with aiohttp.ClientSession(connector=conn, timeout=timeout) as session:
                await session.get(f"http://localhost:8888")
        except aiohttp.ClientError:
            print("Request timed out as expected")
        
        # Verify timeout count was incremented
        print(f"Timeout count: {conn._stats.timeout_count}")
        assert conn._stats.timeout_count > 0
        
        await runner.cleanup()
        await conn.close()
        print("Timeout stats test passed!")
    except Exception as e:
        print(f"Timeout stats test failed: {e}")
        traceback.print_exc()

async def main():
    await test_health_check_stats()
    await test_timeout_stats()

if __name__ == "__main__":
    asyncio.run(main())