import asyncio
import collections
import hashlib
import json
import logging
from typing import Any, Dict, List, Optional, Set, Tuple

logger = logging.getLogger(__name__)


class VectorClock:
    """Vector clock for managing distributed session versions."""

    def __init__(self):
        self._clocks: Dict[str, int] = collections.defaultdict(int)

    def increment(self, node: str) -> None:
        """Increment the clock for the given node."""
        self._clocks[node] += 1

    def merge(self, other: "VectorClock") -> None:
        """Merge this vector clock with another."""
        for node, clock in other._clocks.items():
            if clock > self._clocks[node]:
                self._clocks[node] = clock

    def compare(self, other: "VectorClock") -> int:
        """Compare two vector clocks.

        Returns: -1 if self < other, 1 if self > other, 0 if concurrent
        """
        self_greater = False
        other_greater = False

        all_nodes = set(self._clocks.keys()) | set(other._clocks.keys())

        for node in all_nodes:
            self_val = self._clocks.get(node, 0)
            other_val = other._clocks.get(node, 0)

            if self_val > other_val:
                if other_greater:
                    return 0  # Concurrent
                self_greater = True
            elif other_val > self_val:
                if self_greater:
                    return 0  # Concurrent
                other_greater = True

        if self_greater:
            return 1
        elif other_greater:
            return -1
        else:
            return 0  # Equal

    def to_dict(self) -> Dict[str, int]:
        """Convert to dictionary."""
        return dict(self._clocks)

    @classmethod
    def from_dict(cls, data: Dict[str, int]) -> "VectorClock":
        """Create from dictionary."""
        vc = cls()
        vc._clocks.update(data)
        return vc


class SessionData:
    """Session data with version vector."""

    def __init__(self, user_id: str, data: Dict[str, Any], vector_clock: Optional[VectorClock] = None):
        self._user_id = user_id
        self._data = data
        self._vector_clock = vector_clock or VectorClock()

    @property
    def user_id(self) -> str:
        return self._user_id

    @property
    def data(self) -> Dict[str, Any]:
        return self._data

    @property
    def vector_clock(self) -> VectorClock:
        return self._vector_clock

    def update(self, new_data: Dict[str, Any], node: str) -> None:
        """Update session data."""
        self._data.update(new_data)
        self._vector_clock.increment(node)

    def merge(self, other: "SessionData") -> None:
        """Merge with another session data."""
        # Merge data
        merged_data = self._merge_data(self._data, other._data)
        self._data = merged_data

        # Merge vector clocks
        self._vector_clock.merge(other._vector_clock)

    def _merge_data(self, data1: Dict[str, Any], data2: Dict[str, Any]) -> Dict[str, Any]:
        """Merge two data dictionaries."""
        merged = {}  # type: Dict[str, Any]

        for key in set(data1.keys()) | set(data2.keys()):
            val1 = data1.get(key)
            val2 = data2.get(key)

            if val1 == val2:
                merged[key] = val1
            elif isinstance(val1, dict) and isinstance(val2, dict):
                merged[key] = self._merge_data(val1, val2)
            elif isinstance(val1, list) and isinstance(val2, list):
                # Merge lists by combining unique elements
                merged[key] = list(set(val1 + val2))
            else:
                # For conflicting scalar values, keep the one with higher version
                # Note: This is a simplification. In real-world use cases, you might want more sophisticated logic.
                merged[key] = val2  # Keep the other value as default

        return merged

    def to_json(self) -> str:
        """Convert to JSON."""
        return json.dumps({
            "user_id": self._user_id,
            "data": self._data,
            "vector_clock": self._vector_clock.to_dict(),
        })

    @classmethod
    def from_json(cls, json_str: str) -> "SessionData":
        """Create from JSON."""
        data = json.loads(json_str)
        return cls(
            data["user_id"],
            data["data"],
            VectorClock.from_dict(data["vector_clock"]),
        )


class SessionShard:
    """Session data shard."""

    def __init__(self, shard_id: int, nodes: List[str]):
        self._shard_id = shard_id
        self._nodes = nodes
        self._primary_node = nodes[0]  # Primary node is first in list
        self._session_data: Dict[str, SessionData] = {}
        self._sync_queue = asyncio.Queue()

    @property
    def shard_id(self) -> int:
        return self._shard_id

    @property
    def primary_node(self) -> str:
        return self._primary_node

    def get_session(self, user_id: str) -> Optional[SessionData]:
        """Get session data for a user."""
        return self._session_data.get(user_id)

    def update_session(self, user_id: str, new_data: Dict[str, Any], node: str) -> SessionData:
        """Update session data."""
        if user_id not in self._session_data:
            session_data = SessionData(user_id, new_data)
        else:
            session_data = self._session_data[user_id]
            session_data.update(new_data, node)

        self._session_data[user_id] = session_data
        
        # Add to sync queue for replication
        self._sync_queue.put_nowait((user_id, session_data))

        return session_data

    async def sync_sessions(self, target_node: str) -> None:
        """Sync sessions with another node."""
        # This is a simplified implementation
        # In real-world use cases, you'd use a more efficient sync mechanism
        while True:
            try:
                user_id, session_data = await self._sync_queue.get()
                # Simulate network delay
                await asyncio.sleep(0.1)
                logger.info(f"Synced session {user_id} from shard {self._shard_id} to node {target_node}")
                self._sync_queue.task_done()
            except asyncio.CancelledError:
                break


class DistributedSessionManager:
    """Distributed session manager with sharding and consistency."""

    def __init__(self, num_shards: int, nodes: List[str]):
        self._num_shards = num_shards
        self._nodes = nodes
        self._shards: Dict[int, SessionShard] = {}
        self._sync_tasks: List[asyncio.Task] = []

        # Create shards
        for shard_id in range(num_shards):
            # Assign nodes to shard (simple round-robin)
            shard_nodes = [nodes[i % len(nodes)] for i in range(shard_id, shard_id + 3)]
            self._shards[shard_id] = SessionShard(shard_id, shard_nodes)

        # Start sync tasks
        for shard in self._shards.values():
            for node in shard._nodes[1:]:  # Sync with all non-primary nodes
                task = asyncio.create_task(shard.sync_sessions(node))
                self._sync_tasks.append(task)

    def _get_shard_id(self, user_id: str) -> int:
        """Get shard ID for a user."""
        hash_val = hashlib.sha256(user_id.encode()).hexdigest()
        return int(hash_val, 16) % self._num_shards

    def get_session(self, user_id: str, node: str) -> Optional[SessionData]:
        """Get session data for a user."""
        shard_id = self._get_shard_id(user_id)
        shard = self._shards[shard_id]
        return shard.get_session(user_id)

    def update_session(self, user_id: str, new_data: Dict[str, Any], node: str) -> SessionData:
        """Update session data."""
        shard_id = self._get_shard_id(user_id)
        shard = self._shards[shard_id]

        # Check if we're on the primary node
        if node != shard.primary_node:
            logger.warning(f"Updating session on non-primary node {node}, redirecting to {shard.primary_node}")
            # In real-world use cases, you'd redirect to the primary node
            # For simplicity, we'll just update it here

        return shard.update_session(user_id, new_data, node)

    def merge_session(self, user_id: str, session_data: SessionData) -> None:
        """Merge session data from another node."""
        shard_id = self._get_shard_id(user_id)
        shard = self._shards[shard_id]

        existing_session = shard.get_session(user_id)
        if existing_session:
            existing_session.merge(session_data)
        else:
            shard._session_data[user_id] = session_data

    def change_primary_node(self, shard_id: int, new_primary: str) -> None:
        """Change the primary node for a shard."""
        if shard_id in self._shards:
            shard = self._shards[shard_id]
            if new_primary in shard._nodes:
                shard._primary_node = new_primary
                logger.info(f"Changed primary node for shard {shard_id} to {new_primary}")

    async def close(self) -> None:
        """Close the session manager."""
        for task in self._sync_tasks:
            task.cancel()
        await asyncio.gather(*self._sync_tasks, return_exceptions=True)


class DistributedSessionMiddleware:
    """Middleware that implements distributed session management."""

    def __init__(self, session_manager: DistributedSessionManager):
        self._session_manager = session_manager

    async def __call__(self, request, handler):
        """Handle a request and manage distributed sessions."""
        # Extract user ID from request (simplified)
        user_id = request.cookies.get("user_id", "anonymous")
        node_id = request.app.get("node_id", "node1")  # Node ID should be configured per instance

        # Get session data
        session_data = self._session_manager.get_session(user_id, node_id)
        request["session"] = session_data.data if session_data else {}

        # Proceed with request handling
        response = await handler(request)

        # Update session data if modified
        if hasattr(request, "session") and request["session"] != (session_data.data if session_data else {}):
            self._session_manager.update_session(user_id, request["session"], node_id)

        return response