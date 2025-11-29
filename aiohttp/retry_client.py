import asyncio
import logging
from http import HTTPStatus
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Dict,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
)

# Import SSL modules with fallback for systems without SSL support
try:
    import ssl
    from ssl import SSLContext
except ImportError:  # pragma: no cover
    ssl = None  # type: ignore[assignment]
    SSLContext = object  # type: ignore[misc,assignment]

from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from .abc import AbstractCookieJar
from .client import (
    ClientRequest,
    ClientResponse,
    ClientSession,
    ClientTimeout,
    Fingerprint,
    RequestInfo,
    _RequestContext,
)
from .client_exceptions import ClientError
from .client_proto import ResponseHandler
from .connector import BaseConnector
from .hdrs import METH_GET, METH_HEAD, METH_POST, LOCATION, AUTHORIZATION
from .typedefs import StrOrURL, Headers, Query, TimeoutParam, Proxy, Auth
from .helpers import reify


if TYPE_CHECKING:
    from .tracing import Trace


__all__ = ('RetryClient',)


_LOGGER = logging.getLogger(__name__)


DEFAULT_RETRY_STATUSES: Set[HTTPStatus] = {
    HTTPStatus.TOO_MANY_REQUESTS,
    HTTPStatus.INTERNAL_SERVER_ERROR,
    HTTPStatus.BAD_GATEWAY,
    HTTPStatus.SERVICE_UNAVAILABLE,
    HTTPStatus.GATEWAY_TIMEOUT,
}


DEFAULT_RETRY_METHODS: Set[str] = {METH_GET, METH_HEAD, METH_POST}


class RetryClient(ClientSession):
    """A client session with retry support.
    
    This class extends ClientSession to add retry functionality for failed requests.
    It supports exponential backoff and can be configured to retry on specific
    status codes and methods.
    """

    def __init__(
        self,
        *, max_retries: int = 3,
        retry_statuses: Set[HTTPStatus] | None = None,
        retry_methods: Set[str] | None = None,
        initial_delay: float = 1.0,
        backoff_factor: float = 2.0,
        connector: BaseConnector | None = None,
        loop: asyncio.AbstractEventLoop | None = None,
        cookie_jar: AbstractCookieJar | None = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        json_serialize: Callable[[Any], str] | None = None,
        version: Tuple[int, int] | None = None,
        cookie_unsafe: bool = False,
        requote_redirect_url: bool = True,
        raise_for_status: bool = False,
        connector_owner: bool = True,
        auto_decompress: bool = True,
        trust_env: bool = True,
        read_bufsize: int | None = None,
        trace_config: list["Trace"] | None = None,
    ) -> None:
        """Initialize a RetryClient with retry configuration.
        
        :param max_retries: Maximum number of retries per request.
        :param retry_statuses: Set of HTTP status codes that trigger retries.
        :param retry_methods: Set of HTTP methods that can be retried.
        :param initial_delay: Initial delay between retries in seconds.
        :param backoff_factor: Multiplier for exponential backoff.
        :param connector: Connector to use for requests.
        :param loop: Event loop to use for processing requests.
        :param cookie_jar: Cookie jar to use for storing cookies.
        :param headers: Default headers to send with every request.
        :param skip_auto_headers: Headers to skip auto-adding to requests.
        :param auth: Default auth to use for requests.
        :param json_serialize: Function to use for serializing JSON.
        :param version: HTTP version to use.
        :param cookie_unsafe: Allow unsafe cookies.
        :param requote_redirect_url: Requote URLs on redirect.
        :param raise_for_status: Raise exceptions for HTTP errors.
        :param connector_owner: Whether the client owns the connector.
        :param auto_decompress: Automatically decompress responses.
        :param trust_env: Trust environment variables.
        :param read_bufsize: Size of the read buffer.
        :param trace_config: Trace configuration for requests.
        """
        super().__init__(
            connector=connector,
            loop=loop,
            cookie_jar=cookie_jar,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            json_serialize=json_serialize,
            version=version,
            cookie_unsafe=cookie_unsafe,
            requote_redirect_url=requote_redirect_url,
            raise_for_status=raise_for_status,
            connector_owner=connector_owner,
            auto_decompress=auto_decompress,
            trust_env=trust_env,
            read_bufsize=read_bufsize,
            trace_config=trace_config,
        )
        self.max_retries = max_retries
        self.retry_statuses = retry_statuses or DEFAULT_RETRY_STATUSES
        self.retry_methods = retry_methods or DEFAULT_RETRY_METHODS
        self.initial_delay = initial_delay
        self.backoff_factor = backoff_factor

    async def _request(
        self,
        method: str,
        str_or_url: StrOrURL,
        *, params: Query = None,
        data: Any = None,
        json: Any = None,
        cookies: Dict[str, str] | None = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        compress: str | bool = False,
        chunked: bool | None = None,
        expect100: bool = False,
        raise_for_status: bool | None = None,
        read_until_eof: bool = True,
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        timeout: TimeoutParam = ClientTimeout(total=60),
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
        proxy_headers: Headers | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
    ) -> ClientResponse:
        """Override the _request method to add retry logic."""
        last_response: ClientResponse | None = None
        delay = self.initial_delay
        last_exception: Exception | None = None

        for attempt in range(self.max_retries + 1):
            if attempt > 0:
                _LOGGER.info(
                    "Retrying request (attempt %d/%d)",
                    attempt + 1,
                    self.max_retries + 1,
                )

            try:
                # Execute the request
                response = await super()._request(
                    method,
                    str_or_url,
                    params=params,
                    data=data,
                    json=json,
                    cookies=cookies,
                    headers=headers,
                    skip_auto_headers=skip_auto_headers,
                    auth=auth,
                    allow_redirects=allow_redirects,
                    max_redirects=max_redirects,
                    compress=compress,
                    chunked=chunked,
                    expect100=expect100,
                    raise_for_status=raise_for_status,
                    read_until_eof=read_until_eof,
                    proxy=proxy,
                    proxy_auth=proxy_auth,
                    timeout=timeout,
                    ssl=ssl,
                    proxy_headers=proxy_headers,
                    trace_request_ctx=trace_request_ctx,
                )
                last_response = response

                # Check if we should retry
                if response.status not in self.retry_statuses or method not in self.retry_methods:
                    return response

                # Don't retry if we've exhausted attempts
                if attempt >= self.max_retries:
                    _LOGGER.warning("Max retries exceeded for request")
                    return response

                # Wait before retrying
                _LOGGER.debug("Waiting %.2fs before retry...", delay)
                await asyncio.sleep(delay)
                delay *= self.backoff_factor

            except (ClientError, asyncio.TimeoutError) as exc:
                last_exception = exc

                # Don't retry if we've exhausted attempts
                if attempt >= self.max_retries:
                    _LOGGER.warning(
                        "Max retries exceeded for request, raising exception: %s",
                        exc,
                    )
                    raise exc

                # Wait before retrying
                _LOGGER.debug(
                    "Request failed with %s, waiting %.2fs before retry...",
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)
                delay *= self.backoff_factor

        # This should never be reached since we loop at least once
        if last_exception is not None:
            raise last_exception
        if last_response is not None:
            return last_response

        raise RuntimeError("No response or exception from request")

    def get(
        self,
        url: StrOrURL,
        *, params: Query = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a GET request with retry support."""
        return self._request(
            METH_GET,
            url,
            params=params,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    def post(
        self,
        url: StrOrURL,
        *, data: Any = None,
        params: Query = None,
        json: Any = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a POST request with retry support."""
        return self._request(
            METH_POST,
            url,
            data=data,
            params=params,
            json=json,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    # Add other HTTP method methods similar to get and post

    def head(
        self,
        url: StrOrURL,
        *, params: Query = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a HEAD request with retry support."""
        return self._request(
            METH_HEAD,
            url,
            params=params,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    # You can add other HTTP methods (PUT, DELETE, etc.) similarly

    def put(
        self,
        url: StrOrURL,
        *, data: Any = None,
        params: Query = None,
        json: Any = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a PUT request with retry support."""
        return self._request(
            "PUT",
            url,
            data=data,
            params=params,
            json=json,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    def delete(
        self,
        url: StrOrURL,
        *, params: Query = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a DELETE request with retry support."""
        return self._request(
            "DELETE",
            url,
            params=params,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    def patch(
        self,
        url: StrOrURL,
        *, data: Any = None,
        params: Query = None,
        json: Any = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a PATCH request with retry support."""
        return self._request(
            "PATCH",
            url,
            data=data,
            params=params,
            json=json,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    def options(
        self,
        url: StrOrURL,
        *, params: Query = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform an OPTIONS request with retry support."""
        return self._request(
            "OPTIONS",
            url,
            params=params,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )

    def trace(
        self,
        url: StrOrURL,
        *, params: Query = None,
        headers: Headers | None = None,
        skip_auto_headers: Iterable[str] | None = None,
        auth: Auth | None = None,
        allow_redirects: bool = True,
        max_redirects: int = 10,
        timeout: TimeoutParam = ClientTimeout(total=60),
        proxy: Proxy = None,
        proxy_auth: Auth | None = None,
        raise_for_status: bool | None = None,
        trace_request_ctx: Dict[str, Any] | None = None,
        ssl: Union[bool, ssl.SSLContext, Fingerprint] = True,
    ) -> Awaitable[ClientResponse]:
        """Perform a TRACE request with retry support."""
        return self._request(
            "TRACE",
            url,
            params=params,
            headers=headers,
            skip_auto_headers=skip_auto_headers,
            auth=auth,
            allow_redirects=allow_redirects,
            max_redirects=max_redirects,
            timeout=timeout,
            proxy=proxy,
            proxy_auth=proxy_auth,
            raise_for_status=raise_for_status,
            trace_request_ctx=trace_request_ctx,
            ssl=ssl,
        )
