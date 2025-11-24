"""HTTP Client with retry and traffic control for asyncio."""

import asyncio
import time
import random
from collections.abc import Callable, Awaitable
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Pattern, Set, Tuple, Union
from yarl import URL

from .client import ClientSession, ClientTimeout, _RequestOptions
from .client_reqrep import ClientResponse, RequestInfo
from .typedefs import StrOrURL


# ============================== Retry Config ==============================

@dataclass
class RetryRule:
    """Retry rule configuration."""
    status_codes: Union[Set[int], str] = field(default_factory=lambda: {500, 502, 503, 504, 429})
    method_allowlist: Set[str] = field(default_factory=lambda: {"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"})
    method_denylist: Set[str] = field(default_factory=set)
    response_time_threshold: float = 0.0  # Seconds, 0 means no threshold
    max_retry_count: int = 3
    backoff_strategy: str = "exponential"  # "fixed", "exponential", "random"
    backoff_base: float = 1.0  # Base delay for exponential backoff
    backoff_factor: float = 2.0  # Factor for exponential backoff
    backoff_max: float = 10.0  # Max delay for exponential backoff
    backoff_jitter: float = 0.1  # Jitter for random backoff


@dataclass
class RetryConfig:
    """Retry configuration."""
    default_rule: RetryRule = field(default_factory=RetryRule)
    domain_rules: Dict[str, RetryRule] = field(default_factory=dict)
    path_rules: Dict[Pattern[str], RetryRule] = field(default_factory=dict)
    whitelist_domains: Set[str] = field(default_factory=set)
    blacklist_domains: Set[str] = field(default_factory=set)
    whitelist_paths: Set[Pattern[str]] = field(default_factory=set)
    blacklist_paths: Set[Pattern[str]] = field(default_factory=set)


# ============================== Traffic Control Config ==============================

@dataclass
class TrafficControlRule:
    """Traffic control rule configuration."""
    qps_limit: int = 100
    concurrency_limit: int = 10
    strategy: str = "queue"  # "queue", "fail", "degrade"
    queue_timeout: float = 5.0  # Seconds, for "queue" strategy


@dataclass
class TrafficControlConfig:
    """Traffic control configuration."""
    default_rule: TrafficControlRule = field(default_factory=TrafficControlRule)
    domain_rules: Dict[str, TrafficControlRule] = field(default_factory=dict)
    path_rules: Dict[Pattern[str], TrafficControlRule] = field(default_factory=dict)
    method_path_rules: Dict[Tuple[str, Pattern[str]], TrafficControlRule] = field(default_factory=dict)


# ============================== Degradation Config ==============================

@dataclass
class DegradationConfig:
    """Degradation configuration."""
    consecutive_failures_threshold: int = 5
    traffic_control_frequency_threshold: float = 0.5  # Ratio of traffic control triggered requests
    degradation_duration: float = 60.0  # Seconds
    degrade_handler: Optional[Callable[[RequestInfo, Dict[str, Any]], Awaitable[ClientResponse]]] = None


# ============================== Stats ==============================

@dataclass
class RetryStats:
    """Retry statistics."""
    total_requests: int = 0
    retried_requests: int = 0
    retry_counts: Dict[int, int] = field(default_factory=dict)  # retry count -> number of requests
    retry_reasons: Dict[str, int] = field(default_factory=dict)  # reason -> number of retries


@dataclass
class TrafficControlStats:
    """Traffic control statistics."""
    total_requests: int = 0
    controlled_requests: int = 0
    control_reasons: Dict[str, int] = field(default_factory=dict)  # reason -> number of controls


@dataclass
class DegradationStats:
    """Degradation statistics."""
    total_degradations: int = 0
    degraded_requests: int = 0


@dataclass
class ClientStats:
    """Client statistics."""
    retry: RetryStats = field(default_factory=RetryStats)
    traffic_control: TrafficControlStats = field(default_factory=TrafficControlStats)
    degradation: DegradationStats = field(default_factory=DegradationStats)
    updated_at: float = field(default_factory=time.time)


# ============================== Retry Client Session ==============================

class RetryClientSession:
    """Client session with retry and traffic control support."""

    def __init__(
        self,
        base_url: StrOrURL | None = None,
        *,
        connector: Any = None,
        cookies: Any = None,
        headers: Any = None,
        proxy: Any = None,
        proxy_auth: Any = None,
        skip_auto_headers: Any = None,
        auth: Any = None,
        json_serialize: Any = None,
        request_class: Any = None,
        response_class: Any = None,
        ws_response_class: Any = None,
        version: Any = None,
        cookie_jar: Any = None,
        connector_owner: bool = True,
        raise_for_status: Any = False,
        timeout: Any = None,
        auto_decompress: bool = True,
        trust_env: bool = False,
        requote_redirect_url: bool = True,
        trace_configs: Any = None,
        read_bufsize: int = 2**16,
        max_line_size: int = 8190,
        max_field_size: int = 8190,
        fallback_charset_resolver: Any = None,
        middlewares: Any = (),
        ssl_shutdown_timeout: Any = None,
        retry_config: RetryConfig = field(default_factory=RetryConfig),
        traffic_control_config: TrafficControlConfig = field(default_factory=TrafficControlConfig),
        degradation_config: DegradationConfig = field(default_factory=DegradationConfig),
        stats_callback: Optional[Callable[[ClientStats], Awaitable[None]]] = None,
    ):
        """Initialize RetryClientSession."""
        # Create underlying ClientSession
        self._session = ClientSession(
            base_url=base_url,
            connector=connector,
            cookies=cookies,
            headers=headers,
            proxy=proxy,
            proxy_auth=proxy_auth,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            json_serialize=json_serialize,
            request_class=request_class,
            response_class=response_class,
            ws_response_class=ws_response_class,
            version=version,
            cookie_jar=cookie_jar,
            connector_owner=connector_owner,
            raise_for_status=raise_for_status,
            timeout=timeout,
            auto_decompress=auto_decompress,
            trust_env=trust_env,
            requote_redirect_url=requote_redirect_url,
            trace_configs=trace_configs,
            read_bufsize=read_bufsize,
            max_line_size=max_line_size,
            max_field_size=max_field_size,
            fallback_charset_resolver=fallback_charset_resolver,
            middlewares=middlewares,
            ssl_shutdown_timeout=ssl_shutdown_timeout,
        )

        # Configurations
        self._retry_config = retry_config
        self._traffic_control_config = traffic_control_config
        self._degradation_config = degradation_config

        # Stats
        self._stats = ClientStats()
        self._stats_callback = stats_callback

        # Traffic control state
        self._rate_limiters: Dict[str, "RateLimiter"] = {}
        self._concurrency_locks: Dict[str, asyncio.Semaphore] = {}

        # Degradation state
        self._degraded_domains: Dict[str, float] = {}  # domain -> end time of degradation
        self._degraded_paths: Dict[Pattern[str], float] = {}  # path pattern -> end time of degradation
        self._consecutive_failures: Dict[str, int] = {}  # key -> consecutive failure count
        self._traffic_control_counts: Dict[str, Tuple[int, int]] = {}  # key -> (total_requests, control_requests)

    def _get_key(self, method: str, url: URL) -> str:
        """Get a unique key for rate limiting and concurrency control."""
        return f"{method}:{url.host}:{url.path}"

    def _get_retry_rule(self, method: str, url: URL) -> RetryRule:
        """Get the applicable retry rule for a request."""
        # Check blacklists first
        if url.host in self._retry_config.blacklist_domains:
            return RetryRule(max_retry_count=0)
        if any(pattern.match(url.path) for pattern in self._retry_config.blacklist_paths):
            return RetryRule(max_retry_count=0)

        # Check whitelists
        if url.host in self._retry_config.whitelist_domains:
            return self._retry_config.default_rule
        if any(pattern.match(url.path) for pattern in self._retry_config.whitelist_paths):
            return self._retry_config.default_rule

        # Check domain-specific rules
        if url.host in self._retry_config.domain_rules:
            return self._retry_config.domain_rules[url.host]

        # Check path-specific rules
        for pattern, rule in self._retry_config.path_rules.items():
            if pattern.match(url.path):
                return rule

        # Use default rule
        return self._retry_config.default_rule

    def _get_traffic_control_rule(self, method: str, url: URL) -> TrafficControlRule:
        """Get the applicable traffic control rule for a request."""
        # Check method + path rules first
        for (m, pattern), rule in self._traffic_control_config.method_path_rules.items():
            if m == method and pattern.match(url.path):
                return rule

        # Check path-specific rules
        for pattern, rule in self._traffic_control_config.path_rules.items():
            if pattern.match(url.path):
                return rule

        # Check domain-specific rules
        if url.host in self._traffic_control_config.domain_rules:
            return self._traffic_control_config.domain_rules[url.host]

        # Use default rule
        return self._traffic_control_config.default_rule

    def _should_retry(self, method: str, response: ClientResponse, response_time: float, retry_count: int) -> Tuple[bool, str]:
        """Determine if a request should be retried."""
        # Get applicable retry rule
        rule = self._get_retry_rule(method, response.url)

        # Check max retry count
        if retry_count >= rule.max_retry_count:
            return False, "max_retry_count"

        # Check method allowlist/denylist
        method = method.upper()
        if method in rule.method_denylist:
            return False, "method_denylist"
        if rule.method_allowlist and method not in rule.method_allowlist:
            return False, "method_not_in_allowlist"

        # Check status code
        if isinstance(rule.status_codes, str):
            if rule.status_codes == "5xx" and 500 <= response.status < 600:
                return True, "status_code_5xx"
            elif rule.status_codes == "4xx" and 400 <= response.status < 500:
                return True, "status_code_4xx"
        elif response.status in rule.status_codes:
            return True, f"status_code_{response.status}"

        # Check response time
        if rule.response_time_threshold > 0 and response_time > rule.response_time_threshold:
            return True, "response_time_exceeded"

        return False, "no_retry_condition"

    def _get_backoff_delay(self, rule: RetryRule, retry_count: int) -> float:
        """Get the backoff delay for a retry."""
        if rule.backoff_strategy == "fixed":
            return rule.backoff_base
        elif rule.backoff_strategy == "exponential":
            delay = rule.backoff_base * (rule.backoff_factor ** retry_count)
            return min(delay, rule.backoff_max)
        elif rule.backoff_strategy == "random":
            return random.uniform(rule.backoff_base * (1 - rule.backoff_jitter), rule.backoff_base * (1 + rule.backoff_jitter))
        else:
            return rule.backoff_base

    async def _apply_traffic_control(self, method: str, url: URL) -> Tuple[bool, str]:
        """Apply traffic control to a request."""
        # Get applicable traffic control rule
        rule = self._get_traffic_control_rule(method, url)

        # Check if in degradation
        key = self._get_key(method, url)
        if url.host in self._degraded_domains and time.time() < self._degraded_domains[url.host]:
            return False, "domain_degraded"
        for pattern, end_time in self._degraded_paths.items():
            if pattern.match(url.path) and time.time() < end_time:
                return False, "path_degraded"

        # Get or create rate limiter
        if key not in self._rate_limiters:
            self._rate_limiters[key] = RateLimiter(rule.qps_limit)
        rate_limiter = self._rate_limiters[key]

        # Check rate limit
        if not await rate_limiter.acquire():
            return False, "qps_limit_exceeded"

        # Get or create concurrency lock
        if key not in self._concurrency_locks:
            self._concurrency_locks[key] = asyncio.Semaphore(rule.concurrency_limit)
        concurrency_lock = self._concurrency_locks[key]

        # Apply concurrency control based on strategy
        if rule.strategy == "fail":
            # Try to acquire immediately, fail if not available
            try:
                await asyncio.wait_for(concurrency_lock.acquire(), timeout=0.01)
            except asyncio.TimeoutError:
                return False, "concurrency_limit_exceeded"
        elif rule.strategy == "degrade":
            # Try to acquire, trigger degradation if not available
            try:
                await asyncio.wait_for(concurrency_lock.acquire(), timeout=0.1)
            except asyncio.TimeoutError:
                return False, "concurrency_degrade"
        else:  # "queue" strategy
            # Queue the request with timeout
            try:
                await asyncio.wait_for(concurrency_lock.acquire(), timeout=rule.queue_timeout)
            except asyncio.TimeoutError:
                return False, "concurrency_queue_timeout"

        return True, "allowed"

    async def _update_stats(self):
        """Update stats and call callback if provided."""
        self._stats.updated_at = time.time()
        if self._stats_callback:
            await self._stats_callback(self._stats)

    async def _handle_degradation(self, method: str, url: URL, reason: str):
        """Handle degradation logic."""
        key = self._get_key(method, url)

        # Update traffic control frequency stats
        if key not in self._traffic_control_counts:
            self._traffic_control_counts[key] = (0, 0)
        total_requests, control_requests = self._traffic_control_counts[key]
        total_requests += 1
        if reason in ["qps_limit_exceeded", "concurrency_limit_exceeded", "concurrency_queue_timeout", "concurrency_degrade"]:
            control_requests += 1
        self._traffic_control_counts[key] = (total_requests, control_requests)

        # Check traffic control frequency threshold
        if total_requests > 0:
            control_frequency = control_requests / total_requests
            if control_frequency >= self._degradation_config.traffic_control_frequency_threshold:
                # Trigger degradation
                end_time = time.time() + self._degradation_config.degradation_duration
                if url.host not in self._degraded_domains or end_time > self._degraded_domains[url.host]:
                    self._degraded_domains[url.host] = end_time
                    self._stats.degradation.total_degradations += 1
                return

        # Update consecutive failures
        if reason in ["request_failed"]:
            self._consecutive_failures[key] = self._consecutive_failures.get(key, 0) + 1
            if self._consecutive_failures[key] >= self._degradation_config.consecutive_failures_threshold:
                # Trigger degradation
                end_time = time.time() + self._degradation_config.degradation_duration
                if url.host not in self._degraded_domains or end_time > self._degraded_domains[url.host]:
                    self._degraded_domains[url.host] = end_time
                    self._stats.degradation.total_degradations += 1
        else:
            # Reset consecutive failures
            if key in self._consecutive_failures:
                del self._consecutive_failures[key]

    async def request(
        self,
        method: str,
        url: StrOrURL,
        **kwargs: Any,
    ) -> ClientResponse:
        """Perform HTTP request with retry and traffic control."""
        # Update stats
        self._stats.retry.total_requests += 1
        self._stats.traffic_control.total_requests += 1

        # Build URL
        built_url = self._session._build_url(url)

        # Apply traffic control
        allowed, reason = await self._apply_traffic_control(method, built_url)
        if not allowed:
            self._stats.traffic_control.controlled_requests += 1
            self._stats.traffic_control.control_reasons[reason] = self._stats.traffic_control.control_reasons.get(reason, 0) + 1
            await self._update_stats()
            await self._handle_degradation(method, built_url, reason)

            # Handle degradation
            if reason in ["domain_degraded", "path_degraded"] and self._degradation_config.degrade_handler:
                self._stats.degradation.degraded_requests += 1
                return await self._degradation_config.degrade_handler(RequestInfo(method, built_url, "", None), kwargs)
            raise Exception(f"Traffic control triggered: {reason}")

        # Execute request with retry
        retry_count = 0
        try:
            while True:
                try:
                    start_time = time.time()
                    response = await self._session.request(method, built_url, **kwargs)
                response_time = time.time() - start_time

                # Check if retry is needed
                should_retry, retry_reason = self._should_retry(method, response, response_time, retry_count)
                if should_retry:
                    self._stats.retry.retried_requests += 1
                    self._stats.retry.retry_counts[retry_count] = self._stats.retry.retry_counts.get(retry_count, 0) + 1
                    self._stats.retry.retry_reasons[retry_reason] = self._stats.retry.retry_reasons.get(retry_reason, 0) + 1
                    await self._update_stats()

                    # Get backoff delay
                    rule = self._get_retry_rule(method, built_url)
                    delay = self._get_backoff_delay(rule, retry_count)
                    await asyncio.sleep(delay)

                    retry_count += 1
                    continue
                else:
                    # Reset consecutive failures
                    key = self._get_key(method, built_url)
                    if key in self._consecutive_failures:
                        del self._consecutive_failures[key]
                    return response
            except Exception as e:
                # Handle exceptions
                self._stats.retry.retried_requests += 1
                self._stats.retry.retry_counts[retry_count] = self._stats.retry.retry_counts.get(retry_count, 0) + 1
                self._stats.retry.retry_reasons["request_failed"] = self._stats.retry.retry_reasons.get("request_failed", 0) + 1
                await self._update_stats()

                # Check if retry is needed for exceptions
                rule = self._get_retry_rule(method, built_url)
                if retry_count < rule.max_retry_count and method.upper() in rule.method_allowlist:
                    # Get backoff delay
                    delay = self._get_backoff_delay(rule, retry_count)
                    await asyncio.sleep(delay)

                    retry_count += 1
                    continue
                else:
                    await self._handle_degradation(method, built_url, "request_failed")
                    raise
        finally:
            # Release concurrency lock
            key = self._get_key(method, built_url)
            if key in self._concurrency_locks:
                self._concurrency_locks[key].release()

    # Forward all other methods to the underlying ClientSession
    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)


# ============================== Rate Limiter ==============================

class RateLimiter:
    """Simple rate limiter using token bucket algorithm."""

    def __init__(self, qps: int):
        self._qps = qps
        self._tokens = qps
        self._last_refill_time = time.time()

    async def acquire(self) -> bool:
        """Acquire a token, returns True if successful, False otherwise."""
        # Refill tokens
        now = time.time()
        time_since_last_refill = now - self._last_refill_time
        new_tokens = time_since_last_refill * self._qps
        if new_tokens > 0:
            self._tokens = min(self._tokens + new_tokens, self._qps)
            self._last_refill_time = now

        # Check if token is available
        if self._tokens >= 1:
            self._tokens -= 1
            return True
        return False


# Export public API
__all__ = (
    "RetryClientSession",
    "RetryConfig",
    "RetryRule",
    "TrafficControlConfig",
    "TrafficControlRule",
    "DegradationConfig",
    "ClientStats",
    "RetryStats",
    "TrafficControlStats",
    "DegradationStats",
    "RateLimiter",
)
