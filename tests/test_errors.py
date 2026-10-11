"""Safe exception context and backwards-compatible catch behavior."""

import pytest

from calder_markets import (
    CalderClientError, CalderAuthenticationError, CalderPermissionError,
    CalderRateLimitError, CalderStatusError, CalderResponseError,
    CalderTransportError, CalderTimeoutError, CalderStreamError, CalderPollingTimeout,
)
from calder_markets.errors import status_error


@pytest.mark.parametrize("kind", [
    CalderClientError, CalderAuthenticationError, CalderPermissionError,
    CalderRateLimitError, CalderStatusError, CalderResponseError,
    CalderTransportError, CalderTimeoutError, CalderStreamError, CalderPollingTimeout,
])
def test_compatible_error_has_only_safe_context(kind):
    error = kind(503)
    assert isinstance(error, CalderClientError)
    assert error.status == 503
    assert str(error) == "Calder request failed (503)"
    assert not any(hasattr(error, field) for field in ("request", "response", "body", "headers", "url"))
    assert "rejected" not in str(error).lower()
    assert "cancelled" not in str(error).lower()


@pytest.mark.parametrize("status,kind", [
    (401, CalderAuthenticationError), (403, CalderPermissionError),
    (429, CalderRateLimitError), (500, CalderStatusError), (307, CalderStatusError),
])
def test_numeric_status_classification(status, kind):
    error = status_error(status)
    assert type(error) is kind
    assert error.status == status


def test_stream_failures_remain_connection_errors():
    assert isinstance(CalderStreamError(), ConnectionError)
    assert isinstance(CalderStreamError(), CalderClientError)


def test_observation_deadline_remains_timeout_error():
    assert isinstance(CalderPollingTimeout(), TimeoutError)
    assert str(CalderPollingTimeout()) == "Calder request failed"


def test_timeout_is_transport_failure_not_status_failure():
    error = CalderTimeoutError()
    assert isinstance(error, CalderTransportError)
    assert not isinstance(error, CalderStatusError)
    assert error.status is None
