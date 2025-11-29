"""Connection pool statistics collection and monitoring."""

import asyncio
from typing import Callable, Dict, List, Optional, Set, Tuple


class Stats:
    """Connection pool statistics collector."""

    def __init__(self):
        self._active_connections = 0
        self._wait_queue_length = 0
        self._timeout_count = 0
        self._retry_count = 0
        self._health_check_count = 0
        self._stale_connection_count = 0
        self._on_health_check: List[Callable[[Dict[str, int]], None]] = []
        self._on_retry: List[Callable[[Dict[str, int]], None]] = []
        self._on_timeout: List[Callable[[Dict[str, int]], None]] = []

    def add_active_connection(self) -> None:
        """Increment active connections count."""
        self._active_connections += 1

    def remove_active_connection(self) -> None:
        """Decrement active connections count."""
        if self._active_connections > 0:
            self._active_connections -= 1

    def update_wait_queue_length(self, length: int) -> None:
        """Update wait queue length."""
        self._wait_queue_length = length

    def increment_timeout_count(self) -> None:
        """Increment timeout count."""
        self._timeout_count += 1
        self._notify_on_timeout()

    def increment_retry_count(self) -> None:
        """Increment retry count."""
        self._retry_count += 1
        self._notify_on_retry()

    def increment_health_check_count(self) -> None:
        """Increment health check count."""
        self._health_check_count += 1

    def increment_stale_connection_count(self, count: int) -> None:
        """Increment stale connection count."""
        self._stale_connection_count += count
        self._notify_on_health_check()

    def on_health_check(self, callback: Callable[[Dict[str, int]], None]) -> None:
        """Register callback for health check events."""
        self._on_health_check.append(callback)

    def on_retry(self, callback: Callable[[Dict[str, int]], None]) -> None:
        """Register callback for retry events."""
        self._on_retry.append(callback)

    def on_timeout(self, callback: Callable[[Dict[str, int]], None]) -> None:
        """Register callback for timeout events."""
        self._on_timeout.append(callback)

    def get_stats(self) -> Dict[str, int]:
        """Get all connection pool statistics."""
        return {
            "active_connections": self._active_connections,
            "wait_queue_length": self._wait_queue_length,
            "timeout_count": self._timeout_count,
            "retry_count": self._retry_count,
            "health_check_count": self._health_check_count,
            "stale_connection_count": self._stale_connection_count,
        }

    def _notify_on_health_check(self) -> None:
        """Notify health check callbacks."""
        stats = self.get_stats()
        for callback in self._on_health_check:
            callback(stats)

    def _notify_on_retry(self) -> None:
        """Notify retry callbacks."""
        stats = self.get_stats()
        for callback in self._on_retry:
            callback(stats)

    def _notify_on_timeout(self) -> None:
        """Notify timeout callbacks."""
        stats = self.get_stats()
        for callback in self._on_timeout:
            callback(stats)


# Global stats instance
_global_stats = Stats()


def get_global_stats() -> Stats:
    """Get the global stats instance."""
    return _global_stats