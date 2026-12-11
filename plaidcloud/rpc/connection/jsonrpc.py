import contextlib
import contextvars
import copy
import functools
import os
import socket
import ssl
import tempfile
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urljoin

import orjson as json
import requests
import urllib3
import urllib3.exceptions
from requests.adapters import HTTPAdapter
from toolz.dicttoolz import assoc
from urllib3 import PoolManager
from urllib3.connection import HTTPConnection, HTTPSConnection
from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool
from urllib3.util.retry import Retry

from plaidcloud.rpc.connection.rest_routes import (
    REST_ROUTES,
    Request,
    RouteMissing,
    error_body,
    rest_error,
    rest_request,
    route_missing,
)
from plaidcloud.rpc.file_helpers import private_download_folder
from plaidcloud.rpc.orjson import unsupported_object_json_encoder
from plaidcloud.rpc.remote.rpc_common import WARNING_CODE, RPCError, next_call_id
from plaidcloud.rpc.remote.rpc_tools import PlainRPCCommon
from plaidcloud.rpc.telemetry import inject_trace_context

__author__ = 'Paul Morel'
__credits__ = ['Paul Morel', 'Adams Tower']
__maintainer__ = 'Adams Tower <adams.tower@tartansolutions.com>'
__copyright__ = '© Copyright 2019-2023, Tartan Solutions, Inc'
__license__ = 'Apache 2.0'

STREAM_ENDPOINTS = {
    'analyze/query/download_csv',
    'analyze/query/download_dataframe',
    'document/view/download_stream',
}

REST_ROOT = '/rest/v1/'
REST_DOWNLOAD_CHUNK_BYTES = 1024 * 1024
# A streamed REST download answered 429 before its body starts is retried after Retry-After, at most this many
# times and for this long in all, since the rate limit is per client IP and often clears within seconds.
REST_DOWNLOAD_MAX_429_RETRIES = 3
REST_DOWNLOAD_MAX_429_WAIT = 120
# Any other REST call is sent again after a 429's Retry-After at most this many times, each wait at most plaid's rate
# limiter's 60 s window (see `_waited_out_rate_limit`).
REST_MAX_RATE_LIMIT_RETRIES = 3
REST_MAX_RATE_LIMIT_WAIT = 60
# plaid's rate limiter sends this on the 429 it answers before any handler runs, so a write it refused can be sent again
RATE_LIMITED_HEADER = 'X-PlaidCloud-Rate-Limited'
# Bounds each of a streamed download's TCP connect attempts (one per address the host resolves to) and its TLS
# handshake. Its reads stay unbounded: download_csv sends its response headers only once its query has run.
DOWNLOAD_CONNECT_TIMEOUT = 30
# Bounds a fire-and-forget send's connect attempts and each wait for its answer to arrive, so a call whose answer never
# comes is given up rather than left holding the calls queued behind it, and the process's exit.
FIRE_AND_FORGET_TIMEOUT = (DOWNLOAD_CONNECT_TIMEOUT, 60)

_rpc_context = threading.local()
_shared_session = None
_shared_rest_session = None
_shared_context_sessions = {}
_shared_context_lock = threading.Lock()
_fire_and_forget_sender: ThreadPoolExecutor | None = None
_fire_and_forget_lock = threading.Lock()

# urllib3 keeps a fixed-size connection pool per host; once it's full, extra
# concurrent requests open a connection that urllib3 then *discards* on return
# (logging "Connection pool is full"), forcing a fresh TCP+TLS handshake — the
# exact cost the shared session exists to avoid. SimpleRPC is called from worker
# pools that routinely exceed 10 in-flight requests, so the default needs to be
# high enough to cover them. Override via PLAIDCLOUD_RPC_POOL_MAXSIZE.
DEFAULT_POOL_MAXSIZE = 32


# REST reports a failure as a 5xx where json-rpc answered 200 with an error, so retrying a 5xx would run a
# write that failed deterministically again and again. Only GET is retried on a status, and never a 500, which is
# the server's own failure, and the last 5xx is returned (to become an RPCError) rather than raised as a
# RetryError. Connection failures retry for all. `_RestRetry` leaves a 429 to http_rest, which waits it out within
# its own bound (`_waited_out_rate_limit`).
REST_RETRY = {'allowed_methods': ['GET'], 'status_forcelist': [502, 503, 504], 'raise_on_status': False}


def _pool_maxsize():
    try:
        return max(1, int(os.environ.get('PLAIDCLOUD_RPC_POOL_MAXSIZE', DEFAULT_POOL_MAXSIZE)))
    except (TypeError, ValueError):
        return DEFAULT_POOL_MAXSIZE


def _get_shared_session(rest=False, ssl_context=None):
    """Lazily build a module-level requests.Session for standard (non-streaming, non-fire-and-forget)
    RPC and REST calls. Reusing one session amortises TCP+TLS handshakes across calls.

    The mounted adapter holds a single RPCRetry that reads check_allow_transmit from the
    thread-local _rpc_context, so per-call cancellation still works on the shared session.

    Pool size is controlled by PLAIDCLOUD_RPC_POOL_MAXSIZE (default 32). If concurrent
    in-flight RPCs exceed pool_maxsize, urllib3 logs "Connection pool is full" and
    discards the surplus connection on return, which defeats the shared-session win.
    """
    global _shared_session, _shared_rest_session
    if ssl_context is not None:
        key = (rest, id(ssl_context))
        with _shared_context_lock:
            if key not in _shared_context_sessions:
                _shared_context_sessions[key] = _build_shared_session(rest, ssl_context)
            return _shared_context_sessions[key]
    if (_shared_rest_session if rest else _shared_session) is None:
        session = _build_shared_session(rest)
        if rest:
            _shared_rest_session = session
        else:
            _shared_session = session
    return _shared_rest_session if rest else _shared_session


def _build_shared_session(rest, ssl_context=None):
    pool_size = _pool_maxsize()
    session = requests.Session()
    adapter = _ContextAdapter(
        ssl_context,
        max_retries=_shared_retry(rest),
        pool_connections=pool_size,
        pool_maxsize=pool_size,
    )
    session.mount('http://', adapter)
    session.mount('https://', adapter)
    return session


def _shared_retry(rest: bool) -> Retry:
    """The shared session's retry: RPCRetry for an RPC call, REST_RETRY for a REST one."""
    return _RestRetry(**REST_RETRY) if rest else RPCRetry()


class DownloadCancel:
    """Ends a streamed download from another thread: `cancel()` shuts the download's socket down, which
    unblocks the thread even while it waits for the server's response headers, and the blocked call raises a
    requests exception. Use it with `cancellable_downloads`. A socket is known only once it has connected, so a
    cancel made while it is still connecting takes effect then, or when the connect times out
    (DOWNLOAD_CONNECT_TIMEOUT)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sockets: list[socket.socket] = []
        self.cancelled = False
        self.stopped = threading.Event()  # set by cancel(), to end a wait between attempts

    def _add(self, sock: socket.socket) -> None:
        with self._lock:
            self._sockets = [s for s in self._sockets if s.fileno() != -1]
            self._sockets.append(sock)
            cancelled = self.cancelled
        if cancelled:
            self._shutdown(sock)

    @staticmethod
    def _shutdown(sock: socket.socket) -> None:
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)

    def cancel(self) -> None:
        with self._lock:
            self.cancelled = True
            sockets = list(self._sockets)
        self.stopped.set()
        for sock in sockets:
            self._shutdown(sock)


@contextlib.contextmanager
def cancellable_downloads(cancel: DownloadCancel) -> Iterator[None]:
    """Streamed downloads (download_csv and its siblings) made on this thread inside the block can be
    ended with `cancel.cancel()`. Once the block ends, the cancel in force before it is in force again."""
    enclosing = getattr(_rpc_context, 'download_cancel', None)
    _rpc_context.download_cancel = cancel
    try:
        yield
    finally:
        _rpc_context.download_cancel = enclosing


_os_trust_context = None


def os_trust_context() -> ssl.SSLContext:
    """A TLS context that verifies against the OS trust store (corporate proxy CAs included).

    Handed to individual sessions, never injected process-wide: injecting would replace ssl.SSLContext for every
    later connection and defeat verify=False elsewhere in the process.
    """
    global _os_trust_context
    if _os_trust_context is None:
        import truststore
        _os_trust_context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    return _os_trust_context


class _ContextAdapter(HTTPAdapter):
    """An HTTPAdapter whose connections use `ssl_context`, when given."""

    def __init__(self, ssl_context: ssl.SSLContext | None = None, **kwargs: Any) -> None:
        self._ssl_context = ssl_context  # before super().__init__, which builds the pool manager
        super().__init__(**kwargs)

    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
        if self._ssl_context is not None:
            kwargs['ssl_context'] = self._ssl_context
        super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, *args: Any, **kwargs: Any) -> PoolManager:
        if self._ssl_context is not None:
            kwargs['ssl_context'] = self._ssl_context
        return super().proxy_manager_for(*args, **kwargs)


class _FireAndForgetAdapter(_ContextAdapter):
    """The adapter of a fire-and-forget send's session of its own. A request waits FIRE_AND_FORGET_TIMEOUT at most,
    unless it brings a timeout of its own, and one whose answer times out or is cut off is not sent again, as plaid may
    have run it."""

    def __init__(self, ssl_context: ssl.SSLContext | None = None, max_retries: Retry | int = 0) -> None:
        super().__init__(ssl_context, max_retries=Retry.from_int(max_retries).new(read=False))

    def send(self, request: requests.PreparedRequest, stream: bool = False, timeout: Any = None,
             **kwargs: Any) -> requests.Response:
        return super().send(request, stream=stream, timeout=FIRE_AND_FORGET_TIMEOUT if timeout is None else timeout,
                            **kwargs)


class _CancellableAdapter(_ContextAdapter):
    """Records each connection's socket with a DownloadCancel as it connects."""

    def __init__(self, cancel: DownloadCancel, **kwargs: Any) -> None:
        self._download_cancel = cancel
        super().__init__(**kwargs)

    def _record_sockets(self, manager: PoolManager) -> PoolManager:
        cancel = self._download_cancel

        def recording(connection_cls: type[HTTPConnection]) -> type[HTTPConnection]:
            class Recording(connection_cls):
                def connect(self) -> None:
                    super().connect()
                    cancel._add(self.sock)
            return Recording

        class Pool(HTTPConnectionPool):
            ConnectionCls = recording(HTTPConnection)

        class SecurePool(HTTPSConnectionPool):
            ConnectionCls = recording(HTTPSConnection)

        manager.pool_classes_by_scheme = {'http': Pool, 'https': SecurePool}
        return manager

    def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
        super().init_poolmanager(*args, **kwargs)
        self._record_sockets(self.poolmanager)

    def proxy_manager_for(self, *args: Any, **kwargs: Any) -> PoolManager:
        return self._record_sockets(super().proxy_manager_for(*args, **kwargs))


@contextlib.contextmanager
def _get_session(*, shared: bool = False, retry_obj: Retry | int = 0,
                 cancel: DownloadCancel | None = None, rest: bool = False,
                 ssl_context: ssl.SSLContext | None = None) -> Iterator[requests.Session]:
    """Yield a requests Session configured for an RPC call.

    - shared=True: yield the lazily-built module-level Session. `retry_obj` is ignored;
      the shared session has its own RPCRetry that honours per-call
      cancellation via the thread-local. NOT closed on exit — it is reused across calls.
      A fire-and-forget send gets a fresh Session with the shared session's retry instead, so it goes on a
      connection of its own.
    - a fresh Session for a fire-and-forget send waits FIRE_AND_FORGET_TIMEOUT at most and never retries a read
      (`_FireAndForgetAdapter`).
    - default: yield a fresh requests.Session with `retry_obj` on its adapter.
    - cancel: a DownloadCancel whose cancel() shuts down this session's connections.
    - ssl_context: the TLS context for this session's connections, instead of the default.
    - rest=True (with shared): the shared session for REST calls, which retries a 5xx only for a GET.

    Fresh sessions are closed on context exit.
    """
    if shared and not _sending_fire_and_forget():
        yield _get_shared_session(rest=rest, ssl_context=ssl_context)
        return
    if shared:
        retry_obj = _shared_retry(rest)
    session = requests.Session()
    try:
        adapter = _fresh_adapter(retry_obj, cancel, ssl_context)
        session.mount('http://', adapter)
        session.mount('https://', adapter)
        yield session
    finally:
        session.close()


def _fresh_adapter(retry_obj: Retry | int, cancel: DownloadCancel | None,
                   ssl_context: ssl.SSLContext | None) -> HTTPAdapter:
    """A fresh session's adapter: one `cancel` can end, one bounded for a fire-and-forget send, or a plain one.

    Only a streamed download brings a `cancel`, and one is sent at once rather than queued, so no fire-and-forget send
    has one."""
    if cancel:
        return _CancellableAdapter(cancel, ssl_context=ssl_context, max_retries=retry_obj)
    if _sending_fire_and_forget():
        return _FireAndForgetAdapter(ssl_context, max_retries=retry_obj)
    return _ContextAdapter(ssl_context, max_retries=retry_obj)


def http_json_rpc(token: str | None = None, uri: str | None = None, verify_ssl: bool | None = None,
                  json_data: dict | None = None, proxies: dict | None = None, fire_and_forget: bool = False,
                  check_allow_transmit: Callable[[], bool] | None = None, retry: bool = True,
                  headers: dict | None = None, ssl_context: ssl.SSLContext | None = None) -> dict | str | None:
    """
    Sends a json_rpc request over http.

    Returns:
        dict: The decoded response from the server. For a method in STREAM_ENDPOINTS, the path of a file in
            `download_folder` holding the streamed body instead, unless the server answered with a JSON-RPC
            envelope. None for fire_and_forget.
    Args:
        token (str): oauth2 token
        uri (str): the server uri to connect to
        verify_ssl (bool): passed to requests. flag to check the server's certs, or not.
        json_data (json-encodable object): the payload to send
        proxies (dict): Dictionary mapping protocol or protocol and hostname to the URL of the proxy.
        fire_and_forget (bool,optional): return None at once and send the request on the fire-and-forget thread
            (`_send_without_waiting`). A method in STREAM_ENDPOINTS is sent at once all the same, as its result
            is the file it writes.
        check_allow_transmit (callable, optional): For use in retry, callable method to see if retries are still valid to send
        retry (bool, optional): Whether or not to use retry at all, default True
        headers (dict, optional): Custom headers to send with the RPC
    """
    def auth_header() -> str:
        return f"Bearer {token}"

    def streamable() -> bool:
        return bool(json_data) and json_data.get('method') in STREAM_ENDPOINTS

    headers = dict(headers or {})
    headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = auth_header()

    # Inject W3C trace context so the RPC server can stitch this hop into the caller's
    # trace. Runs in the calling coroutine before a fire_and_forget call is handed to its
    # thread, so it covers both paths. No-op when no tracer provider/active span.
    inject_trace_context(headers)

    # An id is always sent, even fire-and-forget: the server treats a missing id as a
    # notification and answers nothing.
    if json_data.get('id') is None:
        json_data = assoc(json_data, 'id', next_call_id())

    payload = json.dumps(json_data, default=unsupported_object_json_encoder, option=json.OPT_NAIVE_UTC | json.OPT_NON_STR_KEYS)
    tls = {} if ssl_context is None else {'ssl_context': ssl_context}

    if streamable():
        with (
            _get_session(retry_obj=0, cancel=getattr(_rpc_context, 'download_cancel', None),
                         **tls) as session,
            session.post(uri, headers=headers, data=payload, verify=verify_ssl, proxies=proxies, allow_redirects=False,
                         stream=True, timeout=(DOWNLOAD_CONNECT_TIMEOUT, None)) as response,
        ):
            response.raise_for_status()
            if response.headers.get('Content-Type', '').partition(';')[0].strip().lower() == 'application/json':
                return response.json()
            return _download_to_a_temp_file(response)

    def post() -> dict:
        if not retry:
            # Caller wants no retries. Fresh session keeps the shared session's retry config from leaking in.
            with _get_session(retry_obj=0, **tls) as session:
                try:
                    response = session.post(uri, headers=headers, data=payload, verify=verify_ssl,
                                            proxies=proxies, allow_redirects=False)
                    response.raise_for_status()
                    return response.json()
                except Exception:
                    _print_failure(json_data.get('method'))
                    raise
        with _get_session(shared=True, **tls) as session:
            _rpc_context.check_allow_transmit = check_allow_transmit
            try:
                response = session.post(uri, headers=headers, data=payload, verify=verify_ssl,
                                        proxies=proxies, allow_redirects=False)
                response.raise_for_status()
                return response.json()
            except Exception:
                _print_failure(json_data.get('method'))
                raise
            finally:
                _rpc_context.check_allow_transmit = None

    if fire_and_forget:
        _send_without_waiting(json_data.get('method'), post, check_allow_transmit)
        return None
    return post()


def _send_without_waiting(method: str | None, send: Callable[[], Any],
                          check_allow_transmit: Callable[[], bool] | None) -> None:
    """Queues `send` for the fire-and-forget thread and returns at once: what a fire_and_forget call does.

    One long-lived thread sends every fire-and-forget call the process makes, in the order they were made, so an
    earlier state write for a step never lands after a later one. A slow call, such as one waiting out a 429, delays
    the calls queued behind it but never the caller. `send` runs in a copy of the caller's contextvars (its
    OpenTelemetry trace among them) and under the caller's `cancellable_downloads` cancel, if any. A call whose
    `check_allow_transmit` says no by the time its turn comes is dropped unsent, and a failure is printed and
    swallowed. Each call goes on a connection of its own, opened for it and closed once it is answered
    (`_get_session`), never on the shared session the process's other calls use.

    The thread is joined at interpreter exit, as concurrent.futures does, so a short-lived process still sends what
    it queued. A call made once the interpreter is shutting down is sent on the caller's thread instead, once the
    calls queued before it have been sent (`_wait_for_the_calls_queued_before_shutdown`).
    A send gives up on an answer that hasn't come within FIRE_AND_FORGET_TIMEOUT, and is printed as failed, so a call
    whose answer never comes holds the calls queued behind it, and the process's exit, only that long. It is not sent
    again, as plaid may have run it.
    """
    queued = functools.partial(_send_unless_stopped, method, send, check_allow_transmit,
                               getattr(_rpc_context, 'download_cancel', None))
    sender = _fire_and_forget_executor()
    try:
        sender.submit(contextvars.copy_context().run, queued)
    except RuntimeError:
        _wait_for_the_calls_queued_before_shutdown(sender)
        queued()


def _wait_for_the_calls_queued_before_shutdown(sender: ThreadPoolExecutor) -> None:
    """Waits until `sender` has sent every call queued before its shutdown, so a call made since never overtakes them.

    The interpreter's exit shuts the sender down and then waits for it while other threads still run, so a call one of
    them makes in that time would otherwise reach plaid before the calls still queued. A call the sender thread makes
    while it sends one, such as from a token callable, is sent at once, as the thread cannot wait for itself."""
    if not _sending_fire_and_forget():
        sender.shutdown(wait=True)


def _send_unless_stopped(method: str | None, send: Callable[[], Any], check_allow_transmit: Callable[[], bool] | None,
                         cancel: DownloadCancel | None) -> None:
    """Runs `send` unless `check_allow_transmit` says no, printing its failure, or the check's, once and swallowing it."""
    sending = _sending_fire_and_forget()
    _rpc_context.sending_fire_and_forget = True
    try:
        if check_allow_transmit and not check_allow_transmit():
            return
        with cancellable_downloads(cancel) if cancel else contextlib.nullcontext():
            send()
    except Exception:  # noqa: BLE001
        print(f'Exception for method {method}')
    finally:
        _rpc_context.sending_fire_and_forget = sending


def _print_failure(method: str | None) -> None:
    """Prints that a call to `method` failed, unless the fire-and-forget sender is sending it, as the sender prints
    each failure itself."""
    if not _sending_fire_and_forget():
        print(f'Exception for method {method}')


def _sending_fire_and_forget() -> bool:
    """Whether this thread is sending a fire-and-forget call (`_send_unless_stopped`)."""
    return getattr(_rpc_context, 'sending_fire_and_forget', False)


def _snapshot(*values: Any) -> tuple:
    """`values` deep-copied, so what a fire-and-forget call sends stays as it was when the call was made, whatever its
    caller changes afterwards. As given when they cannot be copied: the JSON encoder takes nothing deepcopy refuses,
    so their send fails and is printed."""
    try:
        return copy.deepcopy(values)
    except (TypeError, copy.Error):
        return values


def _fire_and_forget_executor() -> ThreadPoolExecutor:
    """The executor whose single thread sends fire-and-forget calls, built on first use."""
    global _fire_and_forget_sender
    with _fire_and_forget_lock:
        if _fire_and_forget_sender is None:
            _fire_and_forget_sender = ThreadPoolExecutor(max_workers=1, thread_name_prefix='plaidcloud-rpc-fire-and-forget')
        return _fire_and_forget_sender


def _forget_the_parents_executor() -> None:
    """A forked child has none of its parent's threads, so it builds a fire-and-forget executor of its own."""
    global _fire_and_forget_sender, _fire_and_forget_lock
    _fire_and_forget_sender = None
    _fire_and_forget_lock = threading.Lock()


if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_forget_the_parents_executor)


def _download_to_a_temp_file(response: requests.Response) -> str:
    """Writes a streamed download's body to a new file in the private download folder a chunk at a time, returning its path.

    A failure part way, a DownloadCancel's or a body cut off short of its Content-Length included, removes the file.
    """
    handle, file_name = tempfile.mkstemp(dir=private_download_folder(), prefix='download_', suffix='.tmp')
    try:
        with os.fdopen(handle, 'wb') as file:
            file.writelines(response.iter_content(chunk_size=REST_DOWNLOAD_CHUNK_BYTES))
        _raise_for_a_cut_off_body(response)
    except BaseException:
        with contextlib.suppress(OSError):
            os.remove(file_name)
        raise
    return file_name


def http_rest(token: str | Callable[[], str] | None, uri: str, http_method: str, path: str, verify_ssl: bool | None = None,
              params: dict | None = None, body: Any = None, proxies: dict | None = None,
              check_allow_transmit: Callable[[], bool] | None = None, retry: bool = True, headers: dict | None = None,
              to_file: str | os.PathLike[str] | None = None, stream_download: bool = False,
              ssl_context: ssl.SSLContext | None = None) -> Any:
    """
    Sends a request to the PlaidCloud REST API on the host that serves `uri`.

    Returns:
        The decoded JSON response, or None when the response has no body. With `to_file`, that path, now
        holding the response's body.
    Args:
        token (str or callable): oauth2 token, or a callable giving one, called for each attempt
        uri (str): the server's JSON-RPC uri. Only its host is used — the REST API is found at
            /rest/v1 on that host, so a path prefix on `uri` is not preserved
        http_method (str): GET, POST, PUT or DELETE
        path (str): the endpoint path under /rest/v1, e.g. 'analyze/dimension/dimensions'
        verify_ssl (bool): passed to requests. flag to check the server's certs, or not.
        params (dict, optional): query string parameters; a list value repeats its key
        body (json-encodable object, optional): the JSON request body
        proxies (dict): Dictionary mapping protocol or protocol and hostname to the URL of the proxy.
        check_allow_transmit (callable, optional): For use in retry, callable method to see if retries are still valid to send
        retry (bool, optional): Whether or not to use retry at all, default True. A GET is retried on 502, 503
            and 504; a write is retried only when it could not connect. The last 5xx is raised as an RPCError. A
            429 with a Retry-After is waited out and sent again, a write only when plaid's rate limiter refused
            it (`_waited_out_rate_limit`)
        headers (dict, optional): Custom headers to send with the request
        to_file (str or path-like, optional): a path to write the response's body to as it arrives, rather
            than decode it, for a download too large to hold in memory. The body replaces whatever is at
            the path only once all of it has arrived, so a download that fails leaves that as it was.
        stream_download (bool, optional): write the body to a new file in the private download folder and return its
            path, as /json-rpc did for a streamed download (`to_file` is not used):
            a DownloadCancel from `cancellable_downloads` ends it, its connect is bounded by
            DOWNLOAD_CONNECT_TIMEOUT and its reads are not, and nothing is retried once the body starts. A 429
            answered before the body is retried after its Retry-After, at most REST_DOWNLOAD_MAX_429_RETRIES
            times and REST_DOWNLOAD_MAX_429_WAIT seconds in all.
    Raises:
        RPCError: for anything but a 2xx, with the status as `code`, so a caller already handling RPC
            failures handles these the same way. Redirects are not followed, so a 3xx raises rather
            than reading as an empty response.
        requests.exceptions.ChunkedEncodingError: with `to_file`, for a body cut off before its
            Content-Length, whichever urllib3 is installed.
    """
    headers = dict(headers or {})
    data = None
    if body is not None:
        headers['Content-Type'] = 'application/json'
        data = json.dumps(body, default=unsupported_object_json_encoder, option=json.OPT_NAIVE_UTC | json.OPT_NON_STR_KEYS)
    inject_trace_context(headers)

    cancel = getattr(_rpc_context, 'download_cancel', None)
    sessions = {'cancel': cancel, 'shared': False} if stream_download else {'shared': retry}
    if ssl_context is not None:
        sessions['ssl_context'] = ssl_context
    with _get_session(rest=True, **sessions) as session:
        def send() -> requests.Response:
            bearer = token() if callable(token) else token
            return session.request(
                http_method, urljoin(uri, REST_ROOT + path.lstrip('/')), params=params, data=data,
                headers={**headers, 'Authorization': f'Bearer {bearer}'} if bearer else headers,
                verify=verify_ssl, proxies=proxies, allow_redirects=False,
                stream=to_file is not None or stream_download,
                timeout=(DOWNLOAD_CONNECT_TIMEOUT, None) if stream_download else None,
            )

        _rpc_context.check_allow_transmit = check_allow_transmit
        waited = 0
        stopped = cancel.stopped if cancel else threading.Event()
        try:
            for attempt in range(REST_DOWNLOAD_MAX_429_RETRIES + 1):
                response = send()
                if not (stream_download and response.status_code == 429):
                    break
                wait = _retry_after(response)
                if attempt == REST_DOWNLOAD_MAX_429_RETRIES or waited + wait > REST_DOWNLOAD_MAX_429_WAIT:
                    break
                response.close()
                waited += wait
                if stopped.wait(wait) or (check_allow_transmit and not check_allow_transmit()):
                    raise RPCCancelledError('No more retries, RPC method has been cancelled')
            if retry and not stream_download:
                response = _waited_out_rate_limit(response, send, http_method, check_allow_transmit, stopped)
        finally:
            _rpc_context.check_allow_transmit = None
        if stream_download:
            with response:
                _raise_for_rest_error(response)
                return _download_to_a_temp_file(response)
        if to_file is not None:
            return _rest_body_to_file(response, to_file)
    _raise_for_rest_error(response)
    return json.loads(response.content) if response.content else None


def _retry_after(response: requests.Response) -> float:
    """The seconds a 429's Retry-After asks for; 1 when it gives none, or a date."""
    try:
        return max(0.0, float(response.headers.get('Retry-After')))
    except (TypeError, ValueError):
        return 1.0


def _waited_out_rate_limit(response: requests.Response, send: Callable[[], requests.Response], http_method: str,
                           check_allow_transmit: Callable[[], bool] | None, stopped: threading.Event
                           ) -> requests.Response:
    """`response`, or the answer to its request sent again once a 429's Retry-After has passed.

    A 429 is sent again at most REST_MAX_RATE_LIMIT_RETRIES times, after a Retry-After of at most
    REST_MAX_RATE_LIMIT_WAIT seconds. plaid's rate limiter counts /rest/ calls per client address in a fixed 60 s
    window and answers with Retry-After: 60, so one wait lands in a fresh window. Three let runners sharing one
    address through a busy minute, and a longer stall comes back as the 429 it is.

    A GET is sent again on any such 429, as reading again is safe. A write is sent again only when plaid's rate
    limiter refused it, which it does before any handler runs, so the write cannot run twice; the limiter marks its
    429 with RATE_LIMITED_HEADER. A REST handler can answer 429 after doing work, such as an Anaplan read into a
    table that Anaplan throttled, so a write's 429 without the header fails at once, as does every write's 429 from
    a plaid that does not send it yet.

    A wait ends in RPCCancelledError once `check_allow_transmit`, asked every second, says no, or as soon as
    `stopped` is set: a `cancellable_downloads` cancel, for a call made inside one.
    """
    for _ in range(REST_MAX_RATE_LIMIT_RETRIES):
        wait = _rate_limit_wait(response, http_method)
        if wait is None:
            break
        response.close()
        _wait_unless_cancelled(wait, check_allow_transmit, stopped)
        response = send()
    return response


def _rate_limit_wait(response: requests.Response, http_method: str) -> float | None:
    """The seconds to wait before sending `response`'s request again, or None when it is not to be sent again."""
    if response.status_code != 429:
        return None
    try:
        wait = float(response.headers['Retry-After'])
    except (KeyError, ValueError):
        return None
    if not 0 <= wait <= REST_MAX_RATE_LIMIT_WAIT:
        return None
    if http_method.upper() != 'GET' and RATE_LIMITED_HEADER not in response.headers:
        return None
    return wait


def _wait_unless_cancelled(seconds: float, check_allow_transmit: Callable[[], bool] | None,
                           stopped: threading.Event) -> None:
    """Waits `seconds` a second at a time on `stopped`, raising RPCCancelledError once it is set or
    `check_allow_transmit` says no."""
    while True:
        if stopped.is_set() or (check_allow_transmit and not check_allow_transmit()):
            raise RPCCancelledError('No more retries, RPC method has been cancelled')
        if seconds <= 0:
            return
        step = min(1.0, seconds)
        stopped.wait(step)
        seconds -= step


def _rest_body_to_file(response: requests.Response, to_file: str | os.PathLike[str]) -> str | os.PathLike[str]:
    """Writes a streamed REST response's body to `to_file` a chunk at a time, returning the path.

    The body goes to `<to_file>.part`, which replaces `to_file` only once all
    of it has arrived. A download that fails, even in a process killed part
    way, never leaves a truncated body at `to_file` nor loses a file already
    there. A failure the process sees removes the part file too. It runs while
    the session that streams the body is still open, and closes the response.
    """
    with response:
        _raise_for_rest_error(response)
        partial = f'{os.fspath(to_file)}.part'
        try:
            with open(partial, 'wb') as file:
                file.writelines(response.iter_content(chunk_size=REST_DOWNLOAD_CHUNK_BYTES))
            _raise_for_a_cut_off_body(response)
            os.replace(partial, to_file)
        except BaseException:
            with contextlib.suppress(OSError):
                os.remove(partial)
            raise
    return to_file


def _raise_for_a_cut_off_body(response: requests.Response) -> None:
    """Raises ChunkedEncodingError, as urllib3 2 does by itself, for a streamed body that ended short of its
    Content-Length. urllib3 1.26 ends such a stream quietly, as though the body were whole."""
    missing = response.raw.length_remaining
    if missing:
        raise requests.exceptions.ChunkedEncodingError(
            f'Connection broken: the body ended {missing} bytes short of its Content-Length')


def _raise_for_rest_error(response: requests.Response) -> None:
    """Raises RPCError for anything but a 2xx, with the status as `code` and the error's detail as its message."""
    if response.status_code >= 300:
        raise RPCError(f'{response.status_code}: {_rest_error_detail(response)}', data=response.text,
                       code=response.status_code)


def _rest_error_detail(response):
    """The `detail` a PlaidCloud REST error carries, or the raw body when it has none."""
    try:
        return json.loads(response.content)['detail']
    except (ValueError, TypeError, KeyError):
        return response.text


class RPCCancelledError(Exception):
    """Raised in place of an RPC's retry once its `check_allow_transmit` says the RPC has been cancelled."""


class RPCRetry(Retry):
    def __init__(self, *args: Any, check_allow_transmit: Callable[[], bool] | None = None, **kwargs: Any) -> None:
        """
        Args:
            check_allow_transmit (callable, optional): Method to call to check if retries are still to be made
                This can be used to prevent retry of RPC methods once a workflow has been cancelled and the RPC fails
        """
        kwargs.setdefault('allowed_methods', ['GET', 'POST', 'PUT', 'DELETE'])
        kwargs.setdefault('status_forcelist', [500, 502, 504])
        kwargs.update(backoff_factor=0.1)
        if 'connect' not in kwargs:
            kwargs['connect'] = 5
        super().__init__(*args, **kwargs)
        self.__check_allow_transmit = check_allow_transmit

    def new(self, **kw: Any) -> Retry:
        kw.update(check_allow_transmit=self.__check_allow_transmit)
        return super().new(**kw)

    @property
    def allow_transmit(self):
        # Instance-level callback (passed at construction) takes precedence; otherwise fall
        # through to the per-call callback set on the thread-local by http_json_rpc, so a
        # shared RPCRetry on the module-level session can still honour cancellation.
        if self.__check_allow_transmit:
            return self.__check_allow_transmit()
        check = getattr(_rpc_context, 'check_allow_transmit', None)
        if check:
            return check()
        return True

    def increment(self, *args: Any, **kwargs: Any) -> Retry:
        error = kwargs.get('error')
        if isinstance(error, urllib3.exceptions.SSLError) and isinstance(
                error.__cause__ or (error.args[0] if error.args else None), ssl.SSLCertVerificationError):
            # A certificate that failed verification will fail the same way again: report it now.
            raise error
        if self.history:
            print(f'Hit Retry, Request History Looks Like: {self.history}')
        if not self.allow_transmit:
            raise RPCCancelledError('No more retries, RPC method has been cancelled')
        return super().increment(*args, **kwargs)


class _RestRetry(RPCRetry):
    """The REST session's retry, which leaves every 429 to http_rest's `_waited_out_rate_limit`. urllib3 would
    otherwise wait out a GET's 429 up to ten times, and never a write's."""

    def is_retry(self, method: str, status_code: int, has_retry_after: bool = False) -> bool:
        return status_code != 429 and super().is_retry(method, status_code, has_retry_after)


class SimpleRPC(PlainRPCCommon):
    """Call remote rpc methods with a dot based interface, almost as if they
    were simply functions in modules.

    Example:
    rpc = SimpleRPC(token, uri=uri, verify_ssl=verify_ssl, workspace=workspace)
    scopes = rpc.identity.me.scopes()

    `call_rest` reaches the same host's REST API with the same token, TLS, retry and cancellation:
    dimensions = rpc.call_rest('GET', 'analyze/dimension/dimensions', params={'project_id': project_id})

    With `to_file`, it writes the response's body to that path as it arrives instead of decoding it:
    rpc.call_rest('GET', 'document/view/download-file', params={'account_id': account_id, 'path': path},
                  to_file=local_path)

    With `rest_only`, nothing is sent to /json-rpc: a method with no REST route, or that the tenant has no route
    for, raises RPCError with code -32601, and one whose arguments REST cannot take, -32602.

    A call with `fire_and_forget=True` returns None at once: a copy of its arguments is sent on the fire-and-forget
    thread (`_send_without_waiting`), over REST or /json-rpc as it would be sent otherwise, and its failure is
    printed rather than raised. A send whose answer hasn't come within FIRE_AND_FORGET_TIMEOUT fails without being sent
    again, so plaid may or may not have run it. A rest_only call that cannot go over REST still raises, as nothing
    needs sending to know it. A download is sent at once all the same, as its result is the file it writes.
    """
    call_rest = None

    def __init__(self, token: str | Callable[[], str], uri: str | None = None, verify_ssl: bool | None = None,
                 workspace: str | None = None, proxies: dict | None = None,
                 check_allow_transmit: Callable[[], bool] | None = None, retry: bool = True,
                 headers: dict | None = None, rest_only: bool = False, os_trust_store: bool = False) -> None:
        verify_ssl = True if verify_ssl is None else bool(verify_ssl)
        self.__rpc_uri = uri
        self.__verify_ssl = verify_ssl
        # Verify against the OS trust store on this connection's sessions only; moot when not verifying.
        self.__os_trust_store = os_trust_store and verify_ssl
        self.__auth_token = token

        def call_rpc(method_path: str, params: dict, fire_and_forget: bool = False) -> Any:
            request = rest_request(method_path, params)
            if request is None and rest_only:
                if method_path in REST_ROUTES:
                    raise RPCError(f'{method_path} cannot be sent these arguments over REST', code=-32602)
                raise RPCError(f'{method_path} is not available on this server', code=-32601)
            if not fire_and_forget or method_path in STREAM_ENDPOINTS or (request is not None and request.stream):
                return send(method_path, params, request)
            _send_without_waiting(method_path, functools.partial(send, method_path, *_snapshot(params, request)),
                                  check_allow_transmit)
            return None

        def send(method_path: str, params: dict, request: Request | None) -> Any:
            if request is not None:
                try:
                    return call_routed(request)
                except RouteMissing:
                    if rest_only:
                        raise RPCError(f'{method_path} is not available on this server', code=-32601) from None
                    # a tenant on an older tag has no such route; its /json-rpc still has the method
            if callable(token):
                http_token = token()
            else:
                http_token = token
            try:
                response = http_json_rpc(
                    http_token, urljoin(uri, method_path), verify_ssl,
                    {
                        'jsonrpc': '2.0',
                        'method': method_path,
                        'params': params,
                    },
                    proxies=proxies,
                    check_allow_transmit=check_allow_transmit,
                    retry=retry,
                    headers=headers,
                    **({'ssl_context': os_trust_context()} if self.__os_trust_store else {}),
                )
            except requests.HTTPError as error:
                if error.response is not None and error.response.status_code in (404, 405):
                    raise RPCError(f'{method_path} is not available on this server', code=-32601) from error
                raise
            if response:
                if isinstance(response, str):
                    return response
                if response.get('ok'):
                    return response['result']
                else:
                    error = response['error']
                    if error.get('code') == WARNING_CODE:
                        raise Warning(error.get('message'))
                    else:
                        raise RPCError(
                            error['message'],
                            data=error.get('data'),
                            code=error.get('code'),
                        )

        def call_routed(request):
            if request.verb is None:
                return request.finish(None)
            try:
                result = call_rest(request.verb, request.path, params=request.query, body=request.body,
                                   stream_download=request.stream)
            except RPCError as error:
                status, body = error.code, error_body(error)
                if route_missing(status, body):
                    raise RouteMissing from error
                if (result := request.recover(status, body)) is None:
                    raise rest_error(status, body, error) from error
            return request.finish(result) if request.finish else result

        def call_rest(http_method: str, path: str, params: dict | None = None, body: Any = None,
                      to_file: str | os.PathLike[str] | None = None, stream_download: bool = False) -> Any:
            if not self.allow_transmit:
                return None
            return http_rest(
                token, uri, http_method, path, verify_ssl,
                params=params, body=body, proxies=proxies, check_allow_transmit=check_allow_transmit,
                retry=retry, headers=headers, to_file=to_file, stream_download=stream_download,
                **({'ssl_context': os_trust_context()} if self.__os_trust_store else {}),
            )

        self.call_rest = call_rest
        super().__init__(call_rpc, check_allow_transmit)

    @property
    def verify_ssl(self):
        return self.__verify_ssl

    @property
    def rpc_uri(self):
        return self.__rpc_uri

    @rpc_uri.setter
    def rpc_uri(self, uri: str):
        self.__rpc_uri = uri

    @property
    def auth_token(self):
        if callable(self.__auth_token):
            return self.__auth_token()
        return self.__auth_token

    @auth_token.setter
    def auth_token(self, token: str):
        self.__auth_token = token
