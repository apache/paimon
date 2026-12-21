# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import logging
import random
import threading
import time
import urllib.parse
from abc import ABC, abstractmethod
from concurrent.futures import Future, TimeoutError as FutureTimeout
from typing import Callable, Dict, Optional, Type, TypeVar

import requests
from requests.adapters import HTTPAdapter
from urllib3 import Retry
from urllib3.exceptions import InvalidHeader, ProtocolError, ReadTimeoutError
from urllib3.util import Timeout

from pypaimon.api.api_response import ErrorResponse
from pypaimon.api.rest_exception import (AlreadyExistsException,
                                         BadRequestException,
                                         ForbiddenException,
                                         NoSuchResourceException,
                                         NotAuthorizedException,
                                         NotImplementedException,
                                         RESTException,
                                         ServiceFailureException,
                                         ServiceUnavailableException)
from pypaimon.api.typedef import RESTAuthParameter
from pypaimon.common import user_agent
from pypaimon.common.json_util import JSON

T = TypeVar('T', bound='RESTResponse')


class RESTRequest(ABC):
    """RESTRequest"""


class ErrorHandler(ABC):

    @abstractmethod
    def accept(self, error: ErrorResponse, request_id: str) -> None:
        """accept"""


# DefaultErrorHandler implementation
class DefaultErrorHandler(ErrorHandler):
    """
    Default error handler that converts error responses to appropriate exceptions.

    This class implements the singleton pattern and handles various HTTP error codes
    by throwing corresponding exception types.
    """

    _instance: Optional['DefaultErrorHandler'] = None

    def __new__(cls) -> 'DefaultErrorHandler':
        """Implement singleton pattern"""
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    @classmethod
    def get_instance(cls) -> 'DefaultErrorHandler':
        """Get the singleton instance of DefaultErrorHandler"""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def accept(self, error: ErrorResponse, request_id: str) -> None:
        """
        Handle an error response by throwing appropriate exception.

        Args:
            error: The error response to handle
            request_id: The request ID associated with the error

        Raises:
            Appropriate exception based on error code
        """
        code = error.code

        # Format message with request ID if not default
        if HttpClient.DEFAULT_REQUEST_ID == request_id:
            message = error.message
        else:
            # If we have a requestId, append it to the message
            message = "{} requestId:{}".format(error.message, request_id)

        # Handle different error codes
        if code == 400:
            raise BadRequestException("%s", message)

        elif code == 401:
            raise NotAuthorizedException("Not authorized: %s", message)

        elif code == 403:
            raise ForbiddenException("Forbidden: %s", message)

        elif code == 404:
            raise NoSuchResourceException(
                error.resource_type,
                error.resource_name,
                "%s",
                message
            )

        elif code in [405, 406]:
            # These codes are handled but don't throw exceptions
            pass

        elif code == 409:
            raise AlreadyExistsException(
                error.resource_type,
                error.resource_name,
                "%s",
                message
            )

        elif code == 500:
            raise ServiceFailureException("Server error: %s", message)

        elif code == 501:
            raise NotImplementedException(message)

        elif code == 503:
            raise ServiceUnavailableException("Service unavailable: %s", message)

        else:
            # Default case for unhandled codes
            pass

        # If no specific exception was thrown, throw generic RESTException
        raise RESTException("Unable to process: %s", message)


def _copy_request_state(value):
    """Snapshot transport state without invoking pickle hooks or constructors."""
    result = object.__new__(type(value))
    result.__dict__.update(value.__dict__)
    for cls in type(value).__mro__:
        slots = cls.__dict__.get('__slots__', ())
        if isinstance(slots, str):
            slots = (slots,)
        for name in slots:
            if name in ('__dict__', '__weakref__'):
                continue
            if name.startswith('__') and not name.endswith('__'):
                name = '_' + cls.__name__.lstrip('_') + name
            if hasattr(value, name):
                setattr(result, name, getattr(value, name))
    return result


class ExponentialRetry:

    adapter: HTTPAdapter

    def __init__(self, max_retries: int = 5):
        retry = self.__create_retry_strategy(max_retries)
        self.adapter = HTTPAdapter(max_retries=retry)

    @staticmethod
    def __create_retry_strategy(max_retries: int) -> Retry:
        # Keep native retries limited to the existing 429 / 503 status policy.
        # GET retries run in HttpClient to regenerate signatures. Transport
        # retries stay disabled here to avoid reusing headers or stacking budgets.
        retry_kwargs = {
            'total': max_retries,
            'read': 0,
            'connect': 0,
            # allowed_methods does not guard TLS and other transport errors.
            'other': 0,
            'status': max_retries,
            'backoff_factor': 1,
            'status_forcelist': [429, 503],
            'raise_on_status': False,
            'raise_on_redirect': False,
            'allowed_methods': ["HEAD", "PUT", "DELETE", "TRACE", "OPTIONS"],
        }
        return Retry(**retry_kwargs)


class RESTClient(ABC):

    @abstractmethod
    def get(self, path: str, response_type: Type[T],
            rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        pass

    @abstractmethod
    def get_with_params(self, path: str, query_params: Dict[str, str],
                        response_type: Type[T],
                        rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
                        *, preserve_encoded_dots: bool = False) -> T:
        pass

    @abstractmethod
    def post(self, path: str, body: RESTRequest,
             rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        pass

    @abstractmethod
    def post_with_response_type(self, path: str, body: RESTRequest, response_type: Optional[Type[T]],
                                rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
                                *, preserve_encoded_dots: bool = False,
                                expected_status: Optional[int] = None,
                                deadline: Optional[float] = None) -> T:
        pass

    @abstractmethod
    def delete(self, path: str,
               rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
               *, preserve_encoded_dots: bool = False,
               expected_status: Optional[int] = None) -> T:
        pass

    @abstractmethod
    def delete_with_body(self, path: str, body: RESTRequest,
                         rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        pass


def _normalize_uri(uri: str) -> str:
    if not uri or uri.strip() == "":
        raise ValueError("uri is empty which must be defined.")

    server_uri = uri.strip()

    if server_uri.endswith("/"):
        server_uri = server_uri[:-1]

    if not server_uri.startswith("http://") and not server_uri.startswith("https://"):
        server_uri = "http://{}".format(server_uri)

    return server_uri


def _parse_error_response(response_body: Optional[str], status_code: int) -> ErrorResponse:
    error = None
    if response_body:
        try:
            error = JSON.from_json(response_body, ErrorResponse)
        except json.JSONDecodeError:
            # ignore exception
            pass

    if error is None or not error.message:
        return ErrorResponse(
            resource_type=error.resource_type if error and error.resource_type else "",
            resource_name=error.resource_name if error and error.resource_name else "",
            message=response_body if response_body else "response body is null",
            code=error.code if error and error.code is not None else status_code
        )

    if error.code is None:
        error.code = status_code

    return error


def _get_headers_with_params(path: str, query_params: Dict[str, str],
                             method: str, data: str,
                             header_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> Dict[str, str]:
    rest_auth_parameter = RESTAuthParameter(
        path=path,
        parameters=query_params,
        method=method,
        data=data
    )
    return header_function(rest_auth_parameter)


def _get_headers(path: str, method: str, query_params: Dict[str, str], data: str,
                 header_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> Dict[str, str]:
    return _get_headers_with_params(path, query_params, method, data, header_function)


class HttpClient(RESTClient):

    REQUEST_ID_KEY = "x-request-id"
    DEFAULT_REQUEST_ID = "unknown"

    # 3-minute connect / read timeouts and a retry budget of 5 are
    # conservative defaults that work well across the cluster shapes
    # we see in practice. Not exposed as ``CatalogOptions``: callers
    # who need to tune them can subclass or override the class-level
    # constants.
    _CONNECT_TIMEOUT_SECONDS = 180
    _READ_TIMEOUT_SECONDS = 180
    _MAX_RETRIES = 5
    _RETRYABLE_GET_STATUSES = (429, 502, 503, 504)
    # Total backoff wait, including jitter; excludes time spent in requests.
    _MAX_RETRY_WAIT_SECONDS = 64

    def __init__(self, uri: str, user_agent_value: Optional[str] = None):
        self.logger = logging.getLogger(self.__class__.__name__)
        self.uri = _normalize_uri(uri)
        self.error_handler = DefaultErrorHandler.get_instance()
        self.session = requests.Session()

        retry_interceptor = ExponentialRetry(max_retries=self._MAX_RETRIES)
        self.session.mount("http://", retry_interceptor.adapter)
        self.session.mount("https://", retry_interceptor.adapter)

        # ``Session.timeout`` is not consulted by the requests library;
        # only ``Session.request(timeout=...)`` is. Keep the value here
        # and pass it explicitly on every call (see ``_execute_request``).
        self._timeout = (self._CONNECT_TIMEOUT_SECONDS, self._READ_TIMEOUT_SECONDS)

        # A per-request User-Agent, e.g. from ``header.User-Agent``, still takes precedence.
        self.session.headers.update({
            'Accept': 'application/json',
            'User-Agent': user_agent_value or user_agent.rest_user_agent(),
        })

    def set_user_agent(self, value: str) -> None:
        self.session.headers['User-Agent'] = value

    def set_error_handler(self, error_handler: ErrorHandler) -> None:
        self.error_handler = error_handler

    def get(self, path: str, response_type: Type[T],
            rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        url = self._get_request_url(path, None)

        return self._execute_request(
            "GET", url, response_type=response_type,
            headers_factory=lambda: _get_headers(path, "GET", {}, "", rest_auth_function))

    def get_with_params(self, path: str, query_params: Dict[str, str],
                        response_type: Type[T],
                        rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
                        *, preserve_encoded_dots: bool = False) -> T:
        url = self._get_request_url(path, query_params)
        return self._execute_request(
            "GET", url, response_type=response_type,
            encoded_dot_path=path if preserve_encoded_dots else None,
            headers_factory=lambda: _get_headers(path, "GET", query_params, None, rest_auth_function))

    def post(self, path: str, body: RESTRequest,
             rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        return self.post_with_response_type(path, body, None, rest_auth_function)

    def post_with_response_type(self, path: str, body: RESTRequest, response_type: Optional[Type[T]],
                                rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
                                *, allow_replay: bool = True,
                                preserve_encoded_dots: bool = False,
                                expected_status: Optional[int] = None,
                                deadline: Optional[float] = None) -> T:
        def send():
            # Signing may refresh credentials over the network. Include it in
            # the caller's wait budget and recheck the deadline before I/O.
            body_str = JSON.to_json(body)
            auth_headers = _get_headers(path, "POST", None, body_str, rest_auth_function)
            if not any(key.lower() == "content-type" for key in auth_headers):
                auth_headers["Content-Type"] = "application/json"
            url = self._get_request_url(path, None)
            return self._execute_request("POST", url, data=body_str, headers=auth_headers,
                                         response_type=response_type, allow_replay=allow_replay,
                                         encoded_dot_path=path if preserve_encoded_dots else None,
                                         expected_status=expected_status, deadline=deadline)

        try:
            if deadline is None or deadline - time.monotonic() > threading.TIMEOUT_MAX:
                return send()
            return self._send_before_deadline(send, deadline)
        except (RESTException, TimeoutError):
            raise
        except Exception as e:
            raise RESTException("build request failed.", cause=e)

    def post_without_retry(self, path: str, body: RESTRequest,
                           rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
                           response_type: Optional[Type[T]] = None) -> T:
        return self.post_with_response_type(path, body, response_type, rest_auth_function,
                                            allow_replay=False)

    @staticmethod
    def _send_before_deadline(send, deadline):
        # Socket read timeouts apply to each read. A server can keep a request
        # alive by trickling bytes. Limit the caller's wait independently and
        # never use a late response to grant a lease.
        result = Future()

        def run():
            try:
                result.set_result(send())
            except BaseException as exc:
                result.set_exception(exc)

        threading.Thread(target=run, name="paimon-rest-deadline", daemon=True).start()
        try:
            return result.result(timeout=max(0, deadline - time.monotonic()))
        except FutureTimeout as exc:
            raise TimeoutError("REST request deadline exceeded") from exc

    def delete(self, path: str,
               rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]],
               *, preserve_encoded_dots: bool = False,
               expected_status: Optional[int] = None) -> T:
        auth_headers = _get_headers(path, "DELETE", None, "", rest_auth_function)
        url = self._get_request_url(path, None)

        return self._execute_request("DELETE", url, headers=auth_headers,
                                     encoded_dot_path=path if preserve_encoded_dots else None,
                                     expected_status=expected_status)

    def delete_without_retry(self, path: str,
                             rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        auth_headers = _get_headers(path, "DELETE", None, "", rest_auth_function)
        url = self._get_request_url(path, None)
        return self._execute_request("DELETE", url, headers=auth_headers, allow_replay=False)

    def delete_with_body(self, path: str, body: RESTRequest,
                         rest_auth_function: Callable[[RESTAuthParameter], Dict[str, str]]) -> T:
        try:
            body_str = JSON.to_json(body)
            auth_headers = _get_headers(path, "DELETE", body_str, rest_auth_function)
            url = self._get_request_url(path, None)

            return self._execute_request("DELETE", url, data=body_str, headers=auth_headers,
                                         response_type=None)
        except json.JSONEncodeError as e:
            raise RESTException("build request failed.", e)

    def _get_request_url(self, path: str, query_params: Optional[Dict[str, str]]) -> str:
        if not path or path.strip() == "":
            full_path = self.uri
        else:
            full_path = self.uri + path

        if query_params:
            query_string = urllib.parse.urlencode(query_params)
            full_path = "{}?{}".format(full_path, query_string)

        return full_path

    def get_uri(self) -> str:
        return self.uri

    @staticmethod
    def _retry_delay(attempt: int, retry_after: Optional[str], remaining_wait: float) -> Optional[float]:
        delay = min(2 ** attempt, 64)
        if retry_after:
            try:
                # Zero or expired Retry-After still uses backoff to avoid busy retries.
                delay = Retry().parse_retry_after(retry_after) or delay
            except (InvalidHeader, ValueError, OverflowError):
                pass
        if delay > remaining_wait:
            return None
        return delay + random.uniform(0, min(delay * 0.1, remaining_wait - delay))

    def _execute_request(self, method: str, url: str,
                         data: Optional[str] = None,
                         headers: Optional[Dict[str, str]] = None,
                         response_type: Optional[Type[T]] = None,
                         encoded_dot_path: Optional[str] = None,
                         expected_status: Optional[int] = None,
                         headers_factory: Optional[Callable[[], Dict[str, str]]] = None,
                         *, allow_replay: bool = True, deadline: Optional[float] = None) -> T:
        try:
            start_time = int(time.time() * 1_000_000_000)
            session = self.session
            if not allow_replay:
                # Keep the mounted transports and pools; only this request disables retries.
                session = _copy_request_state(self.session)

                def get_adapter(url):
                    adapter = _copy_request_state(self.session.get_adapter(url))
                    adapter.max_retries = Retry(total=0)
                    return adapter

                # Session.send supplies the prepared URL; unrelated mounts are never copied.
                session.get_adapter = get_adapter
            payload = data.encode('utf-8') if data else None
            # Check the original response when the operation requires a specific status.
            allow_redirects = allow_replay and expected_status is None and deadline is None
            stream = method == "GET" or deadline is not None
            encoded_dot_segments = None
            if encoded_dot_path is not None:
                encoded_dot_segments = {
                    offset: segment
                    for offset, segment in enumerate(reversed(encoded_dot_path.split('/')), start=1)
                    if segment in ('%2E', '%2E%2E')
                }
            retries = self._MAX_RETRIES if method == "GET" and headers_factory is not None else 0
            connect_retries = 0
            remaining_wait = self._MAX_RETRY_WAIT_SECONDS
            for attempt in range(retries + 1):
                if headers_factory is not None:
                    headers = headers_factory()
                response = None
                response_body_str = None
                response_body_complete = False
                last_error = None
                retry_count, retry_limit = attempt + 1, retries
                try:
                    timeout = self._timeout
                    if deadline is not None:
                        # Count signing and connection time against this request's
                        # monotonic budget without changing the shared session.
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("REST request deadline exceeded")
                        timeout = Timeout(total=remaining, connect=self._timeout[0], read=self._timeout[1])
                    if encoded_dot_segments:
                        prepared = session.prepare_request(
                            requests.Request(method, url, headers=headers, data=payload))
                        prepared_url = urllib.parse.urlsplit(prepared.url)
                        segments = prepared_url.path.split('/')
                        # Requests unescapes encoded dots. Restore only the signed resource segments,
                        # counting from the end so normalization of the base URI remains intact.
                        for offset, segment in encoded_dot_segments.items():
                            segments[-offset] = segment
                        prepared.url = prepared_url._replace(path='/'.join(segments)).geturl()
                        settings = session.merge_environment_settings(
                            prepared.url, {}, stream, None, None)
                        response = session.send(prepared, timeout=timeout,
                                                allow_redirects=allow_redirects, **settings)
                    else:
                        response = session.request(method=method, url=url, data=payload, headers=headers,
                                                   timeout=timeout, allow_redirects=allow_redirects,
                                                   stream=stream)
                    if stream and response.raw is not None:
                        # urllib3 1.x otherwise accepts a truncated Content-Length body.
                        response.raw.enforce_content_length = True
                    if deadline is not None:
                        # Stop draining a trickling lease response even after
                        # the caller has stopped waiting for this worker.
                        with response:
                            body = bytearray()
                            # With no practical commit limit, read large grants in blocks.
                            chunk_size = 8192 if remaining > threading.TIMEOUT_MAX else 1
                            for chunk in response.iter_content(chunk_size=chunk_size):
                                if time.monotonic() >= deadline:
                                    raise TimeoutError("REST response deadline exceeded")
                                body.extend(chunk)
                            response_body_str = body.decode("utf-8") if body else None
                    elif method == "GET":
                        _ = response.content
                    response_body_complete = True
                except (requests.ConnectionError, requests.Timeout,
                        requests.exceptions.ChunkedEncodingError) as error:
                    last_error = error
                    if response is not None:
                        response.close()
                        if not response.ok and response.status_code not in self._RETRYABLE_GET_STATUSES:
                            break
                    if attempt == retries or isinstance(error, (requests.ConnectTimeout, requests.exceptions.SSLError,
                                                                requests.exceptions.ProxyError)):
                        if response is not None and not response.ok:
                            break
                        raise
                    connect_error = response is None and isinstance(error, requests.ConnectionError) and not (
                        error.args and isinstance(error.args[0], (ProtocolError, ReadTimeoutError)))
                    if connect_error:
                        if connect_retries == 2:
                            raise
                        delay = random.uniform(0.1, 0.2) * (2 ** connect_retries)
                        connect_retries += 1
                        retry_count, retry_limit = connect_retries, 2
                    else:
                        retry_after = response.headers.get('Retry-After') if response is not None else None
                        delay = self._retry_delay(attempt, retry_after, remaining_wait)
                else:
                    if attempt == retries or response.status_code not in self._RETRYABLE_GET_STATUSES:
                        break
                    retry_after = response.headers.get('Retry-After')
                    response.close()
                    delay = self._retry_delay(attempt, retry_after, remaining_wait)
                if delay is None or delay > remaining_wait:
                    # Keep the received HTTP error's type, body and request ID.
                    if response is not None and not response.ok:
                        break
                    raise RESTException("REST GET retry wait budget exceeded", cause=last_error)
                remaining_wait -= delay
                reason = type(last_error).__name__ if last_error is not None else 'HTTP {}'.format(response.status_code)
                self.logger.warning("Retrying REST GET %s (%d/%d): %s; waiting %.3fs",
                                    urllib.parse.urlsplit(url).path, retry_count, retry_limit, reason, delay)
                time.sleep(delay)
            duration_ms = (int(time.time() * 1_000_000_000) - start_time) // 1_000_000
            response_request_id = response.headers.get(self.REQUEST_ID_KEY, self.DEFAULT_REQUEST_ID)

            self.logger.info(
                "[rest] requestId:%s method:%s url:%s status:%d duration:%dms",
                response_request_id,
                response.request.method,
                response.url,
                response.status_code,
                duration_ms
            )
            if deadline is None:
                response_body_str = response.text if response_body_complete and response.text else None

            if not response.ok or (not allow_replay and 300 <= response.status_code < 400):
                error = _parse_error_response(response_body_str, response.status_code)
                request_id = response.headers.get(self.REQUEST_ID_KEY, self.DEFAULT_REQUEST_ID)
                self.error_handler.accept(error, request_id)

            # Deadline-bound requests do not follow redirects. Requests treats
            # 3xx as OK, but a redirect cannot confirm a lease operation.
            if deadline is not None and not 200 <= response.status_code < 300:
                raise RESTException("Unexpected HTTP %s for %s, requestId:%s",
                                    response.status_code, method, response_request_id)

            if expected_status is not None and response.status_code != expected_status:
                raise RESTException("Expected HTTP %s for %s, got HTTP %s",
                                    expected_status, method, response.status_code)

            if response_type is not None and response_body_str is not None:
                return JSON.from_json(response_body_str, response_type)
            elif response_type is None:
                return None
            else:
                raise RESTException("response body is null.")

        except (RESTException, TimeoutError):
            raise
        except Exception as e:
            raise RESTException("rest exception", cause=e)
