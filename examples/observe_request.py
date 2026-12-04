"""Retained GET followed by explicitly bounded, read-only stream observation."""
import argparse
import asyncio
import math
import sys
from collections.abc import Sequence
from typing import Any

from calder_markets import CalderClient, CalderClientError, wait_for_request
from examples.read_request import ReadSettings, read_retained, render_result


async def observe_frames(
    client: CalderClient, settings: ReadSettings, *, count: int, receive_timeout: float,
) -> list[Any]:
    if type(count) is not int or not 1 <= count <= 100:
        raise ValueError("Choose between 1 and 100 frames")
    if not 0 < receive_timeout <= 150:
        raise ValueError("Choose a receive timeout up to 150 seconds")
    if settings.task not in ("ordinary_order", "market_making"):
        raise ValueError("Explicit supported stream task required")
    values = [await read_retained(client, settings)]
    async with await client.stream(settings.account_id, settings.task, settings.request_key) as stream:
        for _ in range(count):
            values.append(await asyncio.wait_for(stream.receive(), receive_timeout))
    return values


async def observe_until(
    client: CalderClient, settings: ReadSettings, *, field_name: str,
    final_labels: Sequence[str], timeout: float,
) -> Any:
    """Use a field and terminal labels supplied by your serving application."""
    if not field_name or not final_labels or any(not label for label in final_labels):
        raise ValueError("Select a nonempty field and final labels")
    def status(value: Any) -> str | None:
        if not isinstance(value, dict):
            return None
        selected = value.get("worker", {}).get(field_name)
        return selected if isinstance(selected, str) else None
    return await wait_for_request(
        client, settings.account_id, settings.task, settings.request_key,
        terminal_states=final_labels, status=status, timeout=timeout,
    )


async def run(settings: ReadSettings, count: int, receive_timeout: float) -> list[Any]:
    async with settings.client() as client:
        return await observe_frames(client, settings, count=count, receive_timeout=receive_timeout)


async def run_until(
    settings: ReadSettings, field: str, labels: list[str], timeout: float,
) -> Any:
    async with settings.client() as client:
        return await observe_until(client, settings, field_name=field,
                                   final_labels=labels, timeout=timeout)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frames", type=int)
    parser.add_argument("--receive-timeout", type=float)
    parser.add_argument("--until-field")
    parser.add_argument("--final-label", action="append", default=[])
    parser.add_argument("--timeout", type=float)
    args = parser.parse_args()
    until = args.until_field is not None
    if until:
        if (not args.until_field or not args.final_label or any(not x for x in args.final_label)
                or args.timeout is None or not math.isfinite(args.timeout) or args.timeout <= 0
                or args.frames is not None or args.receive_timeout is not None):
            parser.error("Until mode requires field, final labels and finite positive timeout only")
    else:
        if args.final_label or args.timeout is not None:
            parser.error("Final labels and timeout require --until-field")
        args.frames = 1 if args.frames is None else args.frames
        args.receive_timeout = 30 if args.receive_timeout is None else args.receive_timeout
        if not 1 <= args.frames <= 100 or not 0 < args.receive_timeout <= 150:
            parser.error("Choose 1–100 frames and a finite positive receive timeout up to 150")
    try:
        settings = ReadSettings.from_environment()
        if until:
            assert args.timeout is not None  # Validated above for until mode.
            result = asyncio.run(run_until(settings, args.until_field, args.final_label, args.timeout))
            print(render_result(result))
        else:
            assert args.frames is not None and args.receive_timeout is not None
            for result in asyncio.run(run(settings, args.frames, args.receive_timeout)):
                print(render_result(result))
    except CalderClientError as error:
        print(f"Calder {getattr(error, 'category', 'client')} status={error.status}", file=sys.stderr)
        raise SystemExit(1) from None
    except TimeoutError:
        print("Calder receive_deadline", file=sys.stderr)
        raise SystemExit(1) from None
    except ValueError:
        parser.error("Invalid read configuration")


if __name__ == "__main__":
    main()
