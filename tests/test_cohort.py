"""Private ownership cleanup precedence and bounded unconsumed readiness."""
import asyncio
import subprocess
import sys
from pathlib import Path

import pytest

from calder_markets._cohort import _Cohort, _cleanup
from calder_markets.polling import _Deadline


@pytest.mark.asyncio
async def test_task_pressure_one_ready_per_slot_and_repeat_rotation():
    starts = [asyncio.Event() for _ in range(3)]
    releases = [asyncio.Event() for _ in range(3)]
    async def work(index):
        starts[index].set()
        await releases[index].wait()
        return index
    owner = _Cohort(3, 2, _Deadline(2), work)
    try:
        task = asyncio.create_task(owner.next())
        await asyncio.wait_for(starts[0].wait(), 1)
        await asyncio.wait_for(starts[1].wait(), 1)
        assert not starts[2].is_set()
        releases[1].set()
        assert await task == (1, 1)
        owner.repeat(1)
        task = asyncio.create_task(owner.next())
        await asyncio.wait_for(starts[2].wait(), 1)
        releases[2].set()
        assert await task == (2, 2)
        assert owner.attempted == {0, 1, 2}
    finally:
        await owner.close()
    assert owner._tasks == {} and owner._ready == owner._ready.__class__()


@pytest.mark.asyncio
async def test_cleanup_all_actions_attempted_and_primary_wins_ordinary_close():
    closed = []
    async def fail():
        closed.append("failed")
        raise RuntimeError("close")
    async def finish():
        closed.append("finished")
    primary = ValueError("primary")
    await _cleanup((fail, finish), primary)
    assert closed == ["failed", "finished"]
    with pytest.raises(RuntimeError, match="close"):
        await _cleanup((fail, finish), None)
    assert closed == ["failed", "finished", "failed", "finished"]


@pytest.mark.asyncio
async def test_fresh_caller_cancellation_during_cleanup_wins_ordinary_primary():
    entered, release, completed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    async def close():
        entered.set()
        await release.wait()
        completed.set()
    async def failure_path():
        try:
            raise ValueError("ordinary primary")
        except BaseException as primary:
            await _cleanup((close,), primary)
            raise
    task = asyncio.create_task(failure_path())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel("fresh caller cancellation")
    release.set()
    with pytest.raises(asyncio.CancelledError) as caught:
        await task
    assert caught.value.args == ("fresh caller cancellation",) and completed.is_set()


@pytest.mark.asyncio
async def test_programmer_work_failure_is_not_an_item_error_and_sibling_is_drained():
    started, finished, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    primary = ValueError("programmer")
    async def work(index):
        if index == 0:
            await started.wait()
            raise primary
        started.set()
        try:
            await release.wait()
        finally:
            finished.set()
    owner = _Cohort(2, 2, _Deadline(2), work)
    with pytest.raises(ValueError) as caught:
        try:
            await owner.next()
        except BaseException as error:
            await owner.close(error)
            raise
    assert caught.value is primary and finished.is_set()


@pytest.mark.parametrize("primary_kind", ["none", "ordinary", "cancel"])
@pytest.mark.parametrize("cancel_at,close_failure", [
    ("before_start", False), ("before_start", True), ("during_first", False),
])
def test_owned_cleanup_cancellation_is_bounded(primary_kind, cancel_at, close_failure):
    # An event-loop timeout cannot interrupt the old shield/catch busy-spin.
    # Run the exact cleanup in a child with an independent wall-clock bound.
    script = r"""
import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import patch

import calder_markets._cohort as cohort


async def main():
    primary_kind, cancel_at = sys.argv[1:3]
    close_failure = sys.argv[3] == "True"
    cancel_message = "owned cleanup cancelled " + cancel_at
    primary = {"none": None, "ordinary": ValueError("body"),
               "cancel": asyncio.CancelledError("original caller")}[primary_kind]
    seen, progress, owned = [], [], []
    loop = asyncio.get_running_loop()
    original_create_task = asyncio.create_task
    close_error = RuntimeError("first close")

    async def first():
        seen.append("first")
        loop.call_soon(progress.append, "tick")
        if cancel_at == "during_first":
            asyncio.current_task().cancel(cancel_message)
        await asyncio.sleep(0)
        if close_failure:
            raise close_error

    async def second():
        seen.append("second")
        await asyncio.sleep(0)

    def cancel_cleanup(coro):
        assert coro.cr_code.co_qualname == "_cleanup.<locals>.finish"
        task = original_create_task(coro)
        owned.append(task)
        if cancel_at == "before_start":
            task.cancel(cancel_message)
        return task

    # Local module binding only: do not replace asyncio.create_task globally.
    facade = SimpleNamespace(create_task=cancel_cleanup, shield=asyncio.shield,
                             CancelledError=asyncio.CancelledError)
    caught = None
    with patch.object(cohort, "asyncio", facade):
        try:
            if primary is None:
                await cohort._cleanup((first, second), None)
            else:
                try:
                    raise primary
                except BaseException as error:
                    await cohort._cleanup((first, second), error)
                    raise
        except BaseException as error:
            caught = error
    assert cohort.asyncio is asyncio
    assert seen == ["first", "second"], seen
    assert progress == ["tick"], progress
    assert len(owned) == 1 and owned[0].done(), owned
    assert owned[0].cancelled() == (cancel_at == "before_start"), owned
    assert isinstance(caught, asyncio.CancelledError), repr(caught)
    if primary_kind == "cancel":
        assert caught is primary
    else:
        assert caught is not primary and caught is not close_error
        if cancel_at == "during_first":
            assert caught.args == (cancel_message,)
    print("Owned cleanup completed", primary_kind, cancel_at, close_failure, flush=True)


asyncio.run(main())
"""
    result = subprocess.run(
        [sys.executable, "-c", script, primary_kind, cancel_at, str(close_failure)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert result.stdout.strip() == f"Owned cleanup completed {primary_kind} {cancel_at} {close_failure}"


@pytest.mark.parametrize("primary_kind", ["none", "ordinary", "cancel", "keyboard", "system"])
@pytest.mark.parametrize("cleanup_kind", ["ordinary", "cancel", "keyboard", "system"])
def test_cleanup_controls_drain_all_owners_before_selection(primary_kind, cleanup_kind):
    # Real process-control exceptions stay inside a separately bounded process.
    script = r'''
import asyncio
import sys

from calder_markets._cohort import _cleanup


async def main():
    primary_kind, cleanup_kind = sys.argv[1:]
    primary = {"none": None, "ordinary": ValueError("body"),
               "cancel": asyncio.CancelledError("body"),
               "keyboard": KeyboardInterrupt("body"), "system": SystemExit(17)}[primary_kind]
    cleanup = {"ordinary": RuntimeError("second close"),
               "cancel": asyncio.CancelledError("close"),
               "keyboard": KeyboardInterrupt("close"), "system": SystemExit(23)}[cleanup_kind]
    first_error = RuntimeError("first close")
    seen, progress = [], []
    loop = asyncio.get_running_loop()

    async def first():
        seen.append("first")
        raise first_error

    async def second():
        seen.append("second")
        raise cleanup

    async def last():
        seen.append("last")
        loop.call_soon(progress.append, "tick")
        await asyncio.sleep(0)
        seen.append("drained")

    caught = None
    try:
        if primary is None:
            await _cleanup((first, second, last), None)
        else:
            try:
                raise primary
            except BaseException as error:
                await _cleanup((first, second, last), error)
                raise
    except BaseException as error:
        caught = error
    controls = (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
    expected = (primary if isinstance(primary, controls) else
                cleanup if isinstance(cleanup, controls) else
                primary if primary is not None else first_error)
    assert caught is expected, (caught, expected)
    assert seen == ["first", "second", "last", "drained"], seen
    assert progress == ["tick"], progress
    assert not [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]


asyncio.run(main())
print("Native cleanup checks completed", *sys.argv[1:], flush=True)
'''
    result = subprocess.run(
        [sys.executable, "-c", script, primary_kind, cleanup_kind],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert result.stdout.strip() == f"Native cleanup checks completed {primary_kind} {cleanup_kind}"
