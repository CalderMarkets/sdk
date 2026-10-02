"""Detached response data and local timing, never authenticated HTTP objects."""
from dataclasses import dataclass, field

from .serialization import to_wire
from .types.common import JSONValue


@dataclass(frozen=True)
class ExecutionResult:
    data: JSONValue = field(repr=False)
    status_code: int
    elapsed_seconds: float

    def __post_init__(self) -> None:
        object.__setattr__(self, "data", to_wire(self.data))
