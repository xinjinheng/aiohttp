import asyncio
import pytest

# Run the connection pool health check test
asyncio.run(pytest.main(['tests/test_connector.py::test_connection_pool_health_check', '-xvs']))