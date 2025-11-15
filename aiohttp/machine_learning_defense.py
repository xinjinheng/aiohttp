import asyncio
import collections
import logging
import math
import re
import time

from aiohttp import ClientRequest, ClientResponse, RequestInfo
from typing import Any, Dict, List, Optional, Set, Tuple

import numpy as np
from sklearn.ensemble import IsolationForest

logger = logging.getLogger(__name__)


class RequestFeatures:
    """Extract features from HTTP requests for anomaly detection."""

    def __init__(self):
        self._ip_pattern = re.compile(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}")

    def extract_features(self, request: "ClientRequest") -> Dict[str, Any]:
        """Extract features from a client request."""
        features = {}

        # Basic request features
        features["method"] = request.method
        features["url_path_length"] = len(request.url.raw_path)
        features["url_query_length"] = len(request.url.query_string)

        # Header features
        headers = request.headers
        features["num_headers"] = len(headers)
        features["user_agent_length"] = len(headers.get("User-Agent", ""))
        features["content_length"] = int(headers.get("Content-Length", "0"))
        features["has_accept_header"] = int("Accept" in headers)
        features["has_authorization_header"] = int("Authorization" in headers)
        features["has_referer_header"] = int("Referer" in headers)
        features["has_cookie_header"] = int("Cookie" in headers)

        # Payload features
        payload = b""
        if request.body_exists and hasattr(request, "_body"):
            if isinstance(request._body, bytes):
                payload = request._body
            elif hasattr(request._body, "as_bytes"):
                payload = await request._body.as_bytes()
            elif hasattr(request._body, "read"):
                payload = request._body.read()
        features["payload_length"] = len(payload)
        features["payload_entropy"] = self._calculate_entropy(payload) if len(payload) > 0 else 0.0
        features["payload_has_null_bytes"] = int(b"\x00" in payload)
        features["payload_line_count"] = payload.count(b"\n") if len(payload) > 0 else 0

        # URL features
        url_path = request.url.raw_path
        features["url_entropy"] = self._calculate_entropy(url_path.encode())
        features["url_has_special_chars"] = int("<" in url_path or ">" in url_path or "'" in url_path or '"' in url_path)
        features["url_num_slashes"] = url_path.count("/")
        features["url_num_dots"] = url_path.count(".")
        features["url_num_query_params"] = len(request.url.query)

        # IP features
        client_ip = self._extract_client_ip(request)
        features["client_ip_entropy"] = self._calculate_entropy(client_ip.encode()) if client_ip else 0.0

        return features

    def _calculate_entropy(self, data: bytes) -> float:
        """Calculate the entropy of a byte string."""
        if not data:
            return 0.0

        # Calculate frequency of each byte
        freq = collections.Counter(data)
        total = len(data)

        # Calculate entropy
        entropy = 0.0
        for count in freq.values():
            p = count / total
            entropy -= p * math.log2(p)
        return entropy

    def _extract_client_ip(self, request: "ClientRequest") -> Optional[str]:
        """Extract client IP from request."""
        # Try to get IP from X-Forwarded-For header first
        if "X-Forwarded-For" in request.headers:
            return request.headers["X-Forwarded-For"].split(",")[0].strip()
        # Try to get IP from Remote-Addr header
        if "Remote-Addr" in request.headers:
            return request.headers["Remote-Addr"].split(":")[0].strip()
        # ClientRequest doesn't have a remote attribute, so we can't get IP from there
        return None


class AnomalyDetectionModel:
    """Machine learning model for HTTP anomaly detection."""

    def __init__(self):
        self._model = IsolationForest(n_estimators=100, contamination=0.05, random_state=42)
        self._is_trained = False
        self._scaler = StandardScaler()
        self._method_encoder = LabelEncoder()
        self._feature_names = None

    def fit(self, training_data: List[Dict[str, Any]]):
        """Train the anomaly detection model."""
        if not training_data:
            return
        
        # Convert training data to numerical features
        X = self._preprocess_data(training_data, fit=True)
        self._model.fit(X)
        self._is_trained = True

    def predict(self, features: Dict[str, Any]) -> Tuple[bool, float]:
        """Predict if a request is anomalous and return the anomaly score."""
        if not self._is_trained:
            # If model is not trained, return False (no anomaly)
            return False, 0.0

        # Preprocess the features
        X = self._preprocess_data([features], fit=False)

        # Predict anomaly
        anomaly_score = -self._model.decision_function(X)[0]
        is_anomalous = self._model.predict(X)[0] == -1

        return is_anomalous, anomaly_score

    def _preprocess_data(self, data: List[Dict[str, Any]], fit: bool) -> np.ndarray:
        """Preprocess data into numerical format."""
        # Convert categorical features to numerical
        methods = [d["method"] for d in data]
        if fit:
            method_encoded = self._method_encoder.fit_transform(methods).reshape(-1, 1)
        else:
            # Handle unseen methods by encoding as -1
            try:
                method_encoded = self._method_encoder.transform(methods).reshape(-1, 1)
            except ValueError:
                # Replace unseen methods with -1 encoding
                method_encoded = np.full((len(methods), 1), -1, dtype=int)

        # Extract numerical features
        numerical_features_list = []
        for d in data:
            # Handle missing features with default values
            num_feat = [
                d.get("url_path_length", 0),
                d.get("url_query_length", 0),
                d.get("num_headers", 0),
                d.get("user_agent_length", 0),
                d.get("content_length", 0),
                d.get("payload_length", 0),
                d.get("payload_entropy", 0.0),
                d.get("url_entropy", 0.0),
                d.get("url_has_special_chars", 0),
                d.get("url_num_slashes", 0),
                d.get("url_num_dots", 0),
                d.get("url_num_query_params", 0),
                d.get("client_ip_entropy", 0.0),
                d.get("has_accept_header", 0),
                d.get("has_authorization_header", 0),
                d.get("has_referer_header", 0),
                d.get("has_cookie_header", 0),
                d.get("payload_has_null_bytes", 0),
                d.get("payload_line_count", 0)
            ]
            numerical_features_list.append(num_feat)

        numerical_features = np.array(numerical_features_list)

        # Combine all features
        X = np.hstack([method_encoded, numerical_features])

        # Scale features
        if fit:
            X = self._scaler.fit_transform(X)
        else:
            X = self._scaler.transform(X)

        return X

    def train(self, features_list: List[Dict[str, Any]]) -> None:
        """Backward compatibility for train method."""
        self.fit(features_list)


class AdaptiveProtection:
    """Adaptive protection mechanisms based on anomaly detection results."""

    def __init__(self):
        self._request_features = RequestFeatures()
        self._model = AnomalyDetectionModel()
        self._ip_tracker: Dict[str, Dict[str, Any]] = {}  # IP -> {"anomalies": 0, "last_anomaly": None, "status": "allowed", "last_activity": None}
        self._ip_ban_list: Dict[str, float] = {}  # IP -> ban_end_time
        self._ban_threshold = 5  # Number of anomalies before ban
        self._ban_duration = 3600  # Ban duration in seconds (1 hour)
        self._request_window: Dict[str, List[float]] = {}  # IP -> list of request timestamps in sliding window
        self._request_threshold = 100  # Max requests per sliding window
        self._sliding_window_seconds = 60  # Sliding window duration in seconds

    async def train_model(self, normal_requests: List["ClientRequest"]) -> None:
        """Train the anomaly detection model with normal requests."""
        features_list = [await self._request_features.extract_features(req) for req in normal_requests]
        self._model.train(features_list)

    def _update_request_window(self, client_ip: str, request_time: float):
        """Update sliding window request counter."""
        if client_ip not in self._request_window:
            self._request_window[client_ip] = []

        # Add current request time to the window
        self._request_window[client_ip].append(request_time)

        # Remove old requests outside the sliding window
        cutoff_time = request_time - self._sliding_window_seconds
        while self._request_window[client_ip] and self._request_window[client_ip][0] < cutoff_time:
            self._request_window[client_ip].pop(0)

    async def detect_and_protect(
        self, request: "ClientRequest", client_ip: str
    ) -> Tuple[bool, str, float]:
        """Detect anomalies and apply protection measures."""
        import time
        current_time = time.time()

        # Check if IP should be blocked
        if self._should_block(client_ip):
            return True, "ban", 1.0

        # Extract features from request
        features = await self._request_features.extract_features(request)

        # Predict anomaly
        is_anomalous, score = self._model.predict(features)

        # Update protection status
        self._update_protection(client_ip, is_anomalous, score)

        # Check again if blocked after update
        if self._should_block(client_ip):
            return True, "ban", score

        if is_anomalous:
            return True, "verify", score
        else:
            return False, "allow", score

    def _should_block(self, client_ip: str) -> bool:
        """Check if a client should be blocked."""
        import time
        current_time = time.time()

        # Check if IP is in ban list and ban is still active
        if client_ip in self._ip_ban_list:
            if self._ip_ban_list[client_ip] > current_time:
                return True
            else:
                # Ban expired, remove from list
                del self._ip_ban_list[client_ip]
                if client_ip in self._ip_tracker:
                    self._ip_tracker[client_ip]["status"] = "allowed"

        # Check rate limiting
        if client_ip in self._request_window:
            request_count = len(self._request_window[client_ip])
            if request_count > self._request_threshold:
                # Auto-ban for excessive requests
                import time
                current_time = time.time()
                self._ip_ban_list[client_ip] = current_time + self._ban_duration
                if client_ip in self._ip_tracker:
                    self._ip_tracker[client_ip]["status"] = "banned"
                return True

        return False

    def _update_protection(self, client_ip: str, is_anomalous: bool, anomaly_score: float):
        """Update protection status based on anomaly detection result."""
        import time
        current_time = time.time()

        # Initialize IP tracking if not exists
        if client_ip not in self._ip_tracker:
            self._ip_tracker[client_ip] = {
                "anomalies": 0,
                "last_anomaly": None,
                "status": "allowed",
                "last_activity": current_time
            }

        # Update last activity time
        self._ip_tracker[client_ip]["last_activity"] = current_time

        # Update request counter for rate limiting
        self._update_request_window(client_ip, current_time)

        # Handle anomaly result
        if is_anomalous:
            # Increment anomaly count
            self._ip_tracker[client_ip]["anomalies"] += 1
            self._ip_tracker[client_ip]["last_anomaly"] = current_time

            # Check if should ban IP
            if self._ip_tracker[client_ip]["anomalies"] >= self._ban_threshold:
                self._ip_ban_list[client_ip] = current_time + self._ban_duration
                self._ip_tracker[client_ip]["status"] = "banned"
        else:
            # Reset anomaly count slowly if request is normal
            self._ip_tracker[client_ip]["anomalies"] = max(0, self._ip_tracker[client_ip]["anomalies"] - 0.5)

    def get_protection_status(self, client_ip: str) -> Dict[str, Any]:
        """Get protection status for a client."""
        import time
        current_time = time.time()
        is_banned = client_ip in self._ip_ban_list and self._ip_ban_list[client_ip] > current_time
        ban_remaining = self._ip_ban_list[client_ip] - current_time if is_banned else 0
        request_count = len(self._request_window.get(client_ip, []))

        return {
            "status": "banned" if is_banned else self._ip_tracker.get(client_ip, {}).get("status", "allowed"),
            "anomalies": self._ip_tracker.get(client_ip, {}).get("anomalies", 0),
            "is_banned": is_banned,
            "ban_remaining_seconds": int(ban_remaining),
            "requests_in_window": request_count,
            "request_threshold": self._request_threshold
        }


class MLDefenseMiddleware:
    """Middleware that implements machine learning based defense."""

    def __init__(self, protection: AdaptiveProtection):
        self._protection = protection

    async def __call__(self, request, handler):
        """Handle a request and apply protection."""
        # Extract client IP
        client_ip = request.remote or "unknown"

        try:
            is_anomalous, action, score = await self._protection.detect_and_protect(request, client_ip)

            if action == "ban":
                from aiohttp.web_exceptions import HTTPForbidden
                return HTTPForbidden(text="IP banned due to suspicious activity")
            elif action == "throttle":
                # Throttling is handled in detect_and_protect
                pass
            elif action == "verify":
                # Additional verification could be implemented here
                pass

            # Proceed with normal request handling
            response = await handler(request)
            return response
        except Exception as e:
            logger.exception(f"ML defense middleware error: {e}")
            # Fall back to normal handling if there's an error
            response = await handler(request)
            return response