import asyncio
import collections
import logging
from typing import Any, Dict, List, Optional, Set

from aiohttp.client_exceptions import ClientResponseError
from aiohttp.tracing import TraceConfig

logger = logging.getLogger(__name__)


class CircuitBreakerState:
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """Distributed tracing driven circuit breaker."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        success_threshold: int = 3,
        timeout: float = 60.0,
        error_rates: Dict[str, float] = None,
        response_time_threshold: float = None,
    ):
        self._name = name
        self._failure_threshold = failure_threshold
        self._success_threshold = success_threshold
        self._timeout = timeout
        self._error_rates = error_rates or {}
        self._response_time_threshold = response_time_threshold

        self._state = CircuitBreakerState.CLOSED
        self._failures = 0
        self._successes = 0
        self._last_failure_time = None
        self._tracked_requests = collections.deque(maxlen=100)
        self._dependencies: Set[str] = set()

    @property
    def name(self) -> str:
        return self._name

    @property
    def state(self) -> str:
        return self._state

    def add_dependency(self, dependency: str) -> None:
        """Add a dependency to this circuit breaker."""
        self._dependencies.add(dependency)

    def remove_dependency(self, dependency: str) -> None:
        """Remove a dependency from this circuit breaker."""
        self._dependencies.discard(dependency)

    def _update_state(self, success: bool) -> None:
        """Update the circuit breaker state based on request result."""
        if self._state == CircuitBreakerState.CLOSED:
            if not success:
                self._failures += 1
                if self._failures >= self._failure_threshold:
                    self._state = CircuitBreakerState.OPEN
                    self._last_failure_time = asyncio.get_event_loop().time()
                    logger.warning(f"Circuit breaker {self._name} opened")
            else:
                self._failures = 0

        elif self._state == CircuitBreakerState.OPEN:
            current_time = asyncio.get_event_loop().time()
            if current_time - self._last_failure_time >= self._timeout:
                self._state = CircuitBreakerState.HALF_OPEN
                self._successes = 0
                logger.info(f"Circuit breaker {self._name} half-opened")

        elif self._state == CircuitBreakerState.HALF_OPEN:
            if success:
                self._successes += 1
                if self._successes >= self._success_threshold:
                    self._state = CircuitBreakerState.CLOSED
                    self._failures = 0
                    logger.info(f"Circuit breaker {self._name} closed")
            else:
                self._state = CircuitBreakerState.OPEN
                self._last_failure_time = asyncio.get_event_loop().time()
                logger.warning(f"Circuit breaker {self._name} re-opened")

    async def can_execute(self) -> bool:
        """Check if a request can be executed."""
        if self._state == CircuitBreakerState.CLOSED:
            return True
        elif self._state == CircuitBreakerState.HALF_OPEN:
            return True
        elif self._state == CircuitBreakerState.OPEN:
            current_time = asyncio.get_event_loop().time()
            return current_time - self._last_failure_time >= self._timeout
        return False

    async def record_request(self, success: bool, response_time: float = 0.0) -> None:
        """Record the result of a request."""
        self._tracked_requests.append((success, response_time))
        self._update_state(success)


class RetryStrategy:
    """Adaptive retry strategy based on distributed tracing data."""

    def __init__(
        self,
        max_retries: int = 3,
        initial_delay: float = 0.1,
        max_delay: float = 1.0,
        backoff_factor: float = 2.0,
    ):
        self._max_retries = max_retries
        self._initial_delay = initial_delay
        self._max_delay = max_delay
        self._backoff_factor = backoff_factor

    async def get_delay(self, retry_count: int) -> float:
        """Get the delay for the next retry."""
        delay = self._initial_delay * (self._backoff_factor ** retry_count)
        return min(delay, self._max_delay)


class DistributedTracingCircuitBreaker:
    """Distributed tracing driven circuit breaker and retry system."""

    def __init__(self):
        self._circuit_breakers: Dict[str, CircuitBreaker] = {}
        self._retry_strategy = RetryStrategy()

    def get_circuit_breaker(self, name: str) -> CircuitBreaker:
        """Get or create a circuit breaker for the given name."""
        if name not in self._circuit_breakers:
            self._circuit_breakers[name] = CircuitBreaker(name)
        return self._circuit_breakers[name]

    def add_circuit_breaker(self, circuit_breaker: CircuitBreaker) -> None:
        """Add a pre-configured circuit breaker."""
        self._circuit_breakers[circuit_breaker.name] = circuit_breaker

    async def execute_with_fallback(
        self,
        name: str,
        func: collections.abc.Coroutine,
        fallback: collections.abc.Coroutine,
        *, retry: bool = True,
        retries: int = 0,
    ) -> Any:
        """Execute a function with circuit breaker and retry logic."""
        circuit_breaker = self.get_circuit_breaker(name)

        if not await circuit_breaker.can_execute():
            logger.info(f"Circuit breaker {name} is open, using fallback")
            return await fallback

        try:
            start_time = asyncio.get_event_loop().time()
            result = await func
            response_time = asyncio.get_event_loop().time() - start_time
            
            await circuit_breaker.record_request(True, response_time)
            return result
        except Exception as e:
            logger.exception(f"Request to {name} failed with exception: {e}")
            start_time = asyncio.get_event_loop().time()
            
            await circuit_breaker.record_request(False)

            if retry and retries < self._retry_strategy._max_retries:
                retries += 1
                delay = await self._retry_strategy.get_delay(retries)
                logger.info(f"Retrying request to {name} in {delay} seconds (attempt {retries})")
                await asyncio.sleep(delay)
                return await self.execute_with_fallback(
                    name, func, fallback, retry=retry, retries=retries
                )

            logger.info(f"Request to {name} failed after {retries + 1} attempts, using fallback")
            return await fallback


class CircuitBreakerTraceConfig(TraceConfig):
    """TraceConfig that integrates with circuit breaker."""

    def __init__(self, circuit_breaker_manager: DistributedTracingCircuitBreaker):
        super().__init__()
        self._circuit_breaker_manager = circuit_breaker_manager

        self.on_request_start.append(self._on_request_start)
        self.on_request_end.append(self._on_request_end)
        self.on_request_exception.append(self._on_request_exception)

    async def _on_request_start(self, session, trace_config_ctx, params):
        """Handle request start event."""
        # Extract service name from URL
        service_name = params.url.host or "unknown"
        circuit_breaker = self._circuit_breaker_manager.get_circuit_breaker(service_name)
        trace_config_ctx.circuit_breaker = circuit_breaker
        trace_config_ctx.start_time = asyncio.get_event_loop().time()

        # Check if we can execute the request
        if not await circuit_breaker.can_execute():
            # This will trigger an exception that will be handled by on_request_exception
            raise ClientResponseError(
                params.request_info,
                params.response,
                message=f"Circuit breaker {service_name} is open",
            )

    async def _on_request_end(self, session, trace_config_ctx, params):
        """Handle request end event."""
        if hasattr(trace_config_ctx, "circuit_breaker"):
            response_time = asyncio.get_event_loop().time() - trace_config_ctx.start_time
            await trace_config_ctx.circuit_breaker.record_request(True, response_time)

    async def _on_request_exception(self, session, trace_config_ctx, params):
        """Handle request exception event."""
        if hasattr(trace_config_ctx, "circuit_breaker"):
            await trace_config_ctx.circuit_breaker.record_request(False)