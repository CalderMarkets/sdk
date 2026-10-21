"""Bounded single-send reads over an explicit finite prepared input list."""
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from ._cohort import _Cohort, _finite
from .diagnostics import ExecutionResult
from .errors import CalderClientError, CalderPollingTimeout
from .options import RequestOptions
from .polling import _Deadline
from .preparation import PreparedOperation, _execution_parts
from .traversal import _positive_count

if TYPE_CHECKING:
    from .client import CalderClient

_READS = frozenset((
    "read_v1_accounts__account_id__requests__request_key__get",
    "read_timed_v1_accounts__account_id__timed_execution__request_key__get",
))
_CONNECTION = "agent_connection_check_v1_accounts__account_id__connection_check_get"


@dataclass(frozen=True, slots=True)
class ReadOutcome:
    index: int
    value: ExecutionResult | CalderClientError = field(repr=False)
    attempted: bool


def _read_inputs(operations: Sequence[PreparedOperation], options: RequestOptions | None,
                 *, connection: bool) -> tuple[tuple[PreparedOperation, ...], RequestOptions]:
    selected = _finite(operations)
    for operation in selected:
        parts = _execution_parts(operation)
        if parts["method"] != "GET" or parts["operation_id"] not in (
            _READS | {_CONNECTION} if connection else _READS
        ):
            raise ValueError("Explicit recognized original read required")
    if options is not None and type(options) is not RequestOptions:
        raise TypeError("RequestOptions required")
    settings = RequestOptions() if options is None else RequestOptions(
        timeout=options.timeout, max_response_bytes=options.max_response_bytes,
    )
    return selected, settings


async def _read_one(client: "CalderClient", operation: PreparedOperation, index: int,
                    options: RequestOptions, deadline: _Deadline) -> ReadOutcome:
    try:
        scoped = RequestOptions(timeout=min(options.timeout, deadline.remaining()),
                                max_response_bytes=options.max_response_bytes)
        value: ExecutionResult | CalderClientError = await client.execute_with_info(operation, options=scoped)
    except CalderClientError as error:
        value = error
    return ReadOutcome(index, value, True)


async def collect_reads(client: "CalderClient", operations: Sequence[PreparedOperation], *,
                        concurrency: int, timeout: float,
                        options: RequestOptions | None = None) -> tuple[ReadOutcome, ...]:
    """Read each admitted input once; retain ordered partial facts on deadline.

    The client is borrowed. No implicit retry, write, discovery or status
    reduction occurs. A duplicate input remains a separate explicit read.
    """
    selected, settings = _read_inputs(operations, options, connection=True)
    _positive_count(concurrency)
    deadline = _Deadline(timeout)
    outcomes: list[ReadOutcome | None] = [None] * len(selected)
    async def work(index: int) -> ReadOutcome:
        return await _read_one(client, selected[index], index, settings, deadline)
    owner = _Cohort(len(selected), concurrency, deadline, work)
    primary: BaseException | None = None
    try:
        while not owner.exhausted:
            try:
                index, result = await owner.next()
            except CalderPollingTimeout:
                break
            outcomes[index] = result
    except BaseException as error:
        primary = error
        raise
    finally:
        await owner.close(primary)
    return tuple(result if result is not None else ReadOutcome(
        index, CalderPollingTimeout(), index in owner.attempted,
    ) for index, result in enumerate(outcomes))
