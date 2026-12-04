"""Safe client failures: status is useful context; remote bodies are not."""

from typing import Literal, TypeAlias

ErrorCode: TypeAlias = Literal["invalid_request", "unauthorized", "not_found", "source_unavailable", "projection_unavailable", "outcome_unknown", "stop_outcome_unknown", "request_conflict", "risk_rejected"]
NextAction: TypeAlias = Literal["read_same_original", "reconcile", "contact_operator", "correct_request"]

class CalderClientError(Exception):
    """Compatible failure base. A failed write can have an unknown outcome."""

    def __init__(self, status: int | None = None):
        self.status = status
        self.elapsed_seconds: float | None = None
        self.code: ErrorCode | None = None
        self.next_action: NextAction | None = None
        super().__init__("Calder request failed" + (f" ({status})" if status else ""))


class CalderStatusError(CalderClientError):
    """An HTTP response did not carry a successful status."""

    category = "status"


class CalderAuthenticationError(CalderStatusError):
    """The scoped bearer was not accepted by the selected origin."""

    category = "authentication"


class CalderPermissionError(CalderStatusError):
    """The service declined the scope of this operation."""

    category = "permission"


class CalderRateLimitError(CalderStatusError):
    """A rate-limit response surfaced without sleeping or replaying."""

    category = "rate_limit"


class CalderTransportError(CalderClientError):
    """No usable HTTP result; this does not establish a write's outcome."""

    category = "transport"


class CalderTimeoutError(CalderTransportError):
    """The one attempted request exceeded its timeout."""

    category = "timeout"


class CalderResponseError(CalderClientError):
    """A successful response could not be decoded or validated as a public receipt."""

    category = "response"


class CalderStreamError(CalderClientError, ConnectionError):
    """Stream terminated; compatible with the original ConnectionError catch."""

    category = "stream"


class CalderPollingTimeout(CalderClientError, TimeoutError):
    """An explicitly requested read observation exhausted its deadline."""

    category = "observation_deadline"


def status_error(status: int) -> CalderStatusError:
    """Classify a response using only its numeric status."""
    if status == 401:
        return CalderAuthenticationError(status)
    if status == 403:
        return CalderPermissionError(status)
    if status == 429:
        return CalderRateLimitError(status)
    return CalderStatusError(status)


class CalderParseError(CalderResponseError):
    """A named structural profile failed; no input values are retained."""

    def __init__(self, location: str, category: str):
        super().__init__()
        self.location = location
        self.category = category
        self.args = ("Calder response shape: " + category + " at " + location,)


class CalderTraversalError(CalderClientError):
    """A retained page does not bind or advance as requested."""

    category = "traversal"


class CalderTraversalLimit(CalderTraversalError):
    """Another page exists beyond the caller's explicit page budget."""

    category = "traversal_limit"
