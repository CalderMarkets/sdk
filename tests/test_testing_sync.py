"""Synchronous application behavior and internal lifecycle checks."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
import asyncio
import inspect
import threading
from unittest.mock import patch
import pytest

from calder_markets import (CalderSyncClient, CalderClientError, CalderTimeoutError,
                            RequestOptions)
from calder_markets.testing import (BodyChunk, RawBody, HttpConversation, HttpStep,
                                    CommonStreamScript, StreamFrame, ScriptMismatch,
                                    scripted_sync_client, scripted_client)
from examples.collect_originals import original_reads
from examples.group_common_streams import frame
from examples.sync_offline_application import demonstrate


def test_real_public_type_and_connected_application():
    a, b, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a, observations={"cycle_number": 1})), HttpStep(b, receipt_for(b, observations={"cycle_number": 2}))))
    assert not owner.closed and owner.calls == ()
    with owner as client:
        assert type(client) is CalderSyncClient
        assert client.execute(a) == receipt_for(a, observations={"cycle_number": 1})
        assert client.execute_with_info(b).data == receipt_for(b, observations={"cycle_number": 2})
        owner.assert_complete()
        assert not owner.closed
    owner.assert_complete()
    assert owner.closed and len(owner.calls) == 2
    result = demonstrate()
    assert result['closed'] and result['collection']['facts'][1]['disposition'] == 'unavailable'
    events = result['changes']
    assert any(e['initial'] for e in events)
    assert any(e['terminal'] and e['changes'] == [] for e in events)
    assert result['grouped']['retained_status'] == 200
    assert all(method == 'GET' for method, _ in result['calls'])


@pytest.mark.parametrize('mode', ['strict', 'unknown_q', 'exhausted_q', 'unused', 'unopened'])
def test_sticky_mismatch_and_required_requests(mode):
    a, b, _ = original_reads()
    if mode.endswith('_q'):
        owner = scripted_sync_client(http_conversations=(HttpConversation((HttpStep(a, receipt_for(a, observations={"cycle_number": 1})),)),))
    else:
        owner = scripted_sync_client((HttpStep(a, receipt_for(a, observations={"cycle_number": 1})),), common_streams=(
            (CommonStreamScript('example-account', "ordinary_order", 'original-a', (StreamFrame('text', frame('original-a')),)),)
            if mode == 'unopened' else ()))
    with pytest.raises(ScriptMismatch):
        with owner as client:
            if mode in ('strict', 'unknown_q'):
                with pytest.raises(CalderClientError):
                    client.execute(b)
            elif mode == 'exhausted_q':
                assert client.execute(a) == receipt_for(a, observations={"cycle_number": 1})
                with pytest.raises(CalderClientError):
                    client.execute(a)
            elif mode == 'unopened':
                client.execute(a)
    assert owner.closed


def test_manual_close_active_adapters_no_dead_runner_work():
    owner = scripted_sync_client(common_streams=(CommonStreamScript('example-account', "ordinary_order", 'original-a', (
        StreamFrame('text', frame('original-a')), StreamFrame('text', frame('original-a')))),))
    with owner as client:
        with client.group_request_snapshots((('example-account', 'ordinary_order', 'original-a'),), timeout=1,
                                             max_snapshots=2, failure_policy='isolate') as events:
            assert next(events).index == 0
            client.close()
            assert owner.closed
            client.close()
            with pytest.raises(RuntimeError):
                client.execute(original_reads()[0])
    assert owner.closed


def test_caught_manual_mismatch_pending_and_later_primary_preserved():
    a, _, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a)),))
    with pytest.raises(ScriptMismatch):
        with owner as client:
            with pytest.raises(ScriptMismatch):
                client.close()
            client.close()  # Resource-idempotent; does not repeat pending error.
    primary = ValueError('later-body')
    owner = scripted_sync_client()
    with pytest.raises(ValueError) as caught:
        with owner as client:
            client.close()
            raise primary
    assert caught.value is primary and owner.closed


@pytest.mark.asyncio
async def test_factory_and_entry_running_loop_guards():
    with pytest.raises(RuntimeError, match='running event loop'):
        scripted_sync_client()


def test_wrong_thread_and_single_entry():
    owner = scripted_sync_client()
    failures = []
    def wrong():
        try:
            owner.__enter__()
        except RuntimeError as error:
            failures.append(error)
    thread = threading.Thread(target=wrong)
    thread.start()
    thread.join()
    assert len(failures) == 1 and not owner.closed
    async def attempt():
        with pytest.raises(RuntimeError):
            owner.__enter__()
    asyncio.run(attempt())
    with owner:
        with pytest.raises(RuntimeError):
            owner.__enter__()
    with pytest.raises(RuntimeError):
        owner.__enter__()


@pytest.mark.parametrize('mode', ['awaitable', 'non_bool', 'exception', 'reentry'])
def test_predicate_faults_and_busy_guard(mode):
    a, _, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": 1}})),))
    primary = ValueError('policy')
    returned = []
    with owner as client:
        async def accidental():
            return True
        def done(*_):
            if mode == 'exception':
                raise primary
            if mode == 'reentry':
                client.execute(a)
            if mode == 'awaitable':
                returned.append(accidental())
                return returned[-1]
            return 1
        with client.observe_read_values((a,), pointers=('/x',), done=done, interval=1,
                                        concurrency=1, timeout=1, max_samples=1,
                                        max_value_bytes=32, max_total_bytes=64) as events:
            with pytest.raises(ValueError if mode == 'exception' else RuntimeError if mode == 'reentry' else TypeError) as caught:
                next(events)
            if mode == 'exception':
                assert caught.value is primary
        with pytest.raises(RuntimeError):
            asyncio.get_running_loop()
    assert all(inspect.getcoroutinestate(c) == inspect.CORO_CLOSED for c in returned)


def test_raw_normalization_and_elapsed_timeout_sibling():
    a, b, _ = original_reads()
    waiting, release = asyncio.Event(), asyncio.Event()
    owner = scripted_sync_client((HttpStep(a, raw=RawBody((BodyChunk(b'{'),))),
        HttpStep(a, raw=RawBody((BodyChunk(__import__("json").dumps(receipt_for(a)).encode(), started=waiting, release=release),))), HttpStep(b, receipt_for(b))))
    with owner as client:
        outcomes = client.collect_reads((a,), concurrency=1, timeout=1)
        assert outcomes[0].value.status == 200
        with pytest.raises(CalderTimeoutError) as caught:
            client.execute(a, options=RequestOptions(0.02, 32))
        assert waiting.is_set() and caught.value.status == 200 and not release.is_set()
        assert client.execute(b) == receipt_for(b)
    assert owner.closed and len(owner.calls) == 3


def test_source_internal_cancel_exact_runner_task_at_chunk_witness(monkeypatch):
    """Internal task-cancellation check; installed public-client checks run separately."""
    import calder_markets.testing as testing
    a, _, _ = original_reads()
    started, release = asyncio.Event(), asyncio.Event()
    owner = scripted_sync_client((HttpStep(a, raw=RawBody((BodyChunk(b'1', started=started, release=release),))),))
    original_gate = testing._gate
    observed = []
    async def cancel_gate(mark, unblock, closed):
        if mark is started:
            task = asyncio.current_task()
            asyncio.get_running_loop().call_soon(task.cancel, 'witnessed-cancel')
        try:
            await original_gate(mark, unblock, closed)
        except asyncio.CancelledError as error:
            observed.append(error)
            raise
    monkeypatch.setattr(testing, '_gate', cancel_gate)
    with owner as client:
        with pytest.raises(asyncio.CancelledError) as caught:
            client.execute(a)
        assert caught.value.args == ('witnessed-cancel',) and started.is_set()
        assert caught.value is observed[0]
    assert owner.closed and not release._waiters


def test_source_internal_validation_before_client_and_runner(monkeypatch):
    import calder_markets.testing as testing
    def forbidden(*_, **__):
        raise AssertionError('allocation before full validation')
    a, _, _ = original_reads()
    conversation = HttpConversation((HttpStep(a, {}),))
    monkeypatch.setattr(testing, '_ScriptedClient', forbidden)
    monkeypatch.setattr(asyncio, 'Runner', forbidden)
    with pytest.raises(ValueError):
        scripted_sync_client(http_conversations=(conversation, conversation))
    with pytest.raises(TypeError):
        scripted_sync_client(http_steps=(object(),))


def test_source_internal_adapter_fixture_runner_order_and_manual_once(monkeypatch):
    import calder_markets.testing as testing
    log = []
    original_exit = testing._ScriptedFixture.__aexit__
    async def exit_fixture(self, *args):
        log.append('fixture')
        return await original_exit(self, *args)
    monkeypatch.setattr(testing._ScriptedFixture, '__aexit__', exit_fixture)
    owner = scripted_sync_client()
    with owner as client:
        original_close = client._runner.close
        def close_runner():
            log.append('runner')
            original_close()
        monkeypatch.setattr(client._runner, 'close', close_runner)
        class Adapter:
            def close(self):
                assert not client._closed and not owner._loop.is_closed()
                log.append('adapter')
                client._adapters.discard(self)
        client._adapters.update((Adapter(), Adapter()))
        client.close()
        client.close()
    assert log == ['adapter', 'adapter', 'fixture', 'runner']
    assert owner.closed


@pytest.mark.parametrize('primary_kind', ['none', 'ordinary', 'cancel', 'keyboard', 'system'])
@pytest.mark.parametrize('cleanup_kind', ['ordinary', 'cancel', 'keyboard'])
def test_source_internal_primary_cleanup_table(monkeypatch, primary_kind, cleanup_kind):
    primary = {'none': None, 'ordinary': ValueError('primary'), 'cancel': asyncio.CancelledError('primary'),
               'keyboard': KeyboardInterrupt(), 'system': SystemExit(7)}[primary_kind]
    cleanup = {'ordinary': RuntimeError('close'), 'cancel': asyncio.CancelledError('fresh'),
               'keyboard': KeyboardInterrupt()}[cleanup_kind]
    a, _, _ = original_reads()
    owner = scripted_sync_client((HttpStep(a, {}),))  # unused => M
    client = owner.__enter__()
    class Adapter:
        def close(self):
            client._adapters.discard(self)
            raise cleanup
    client._adapters.add(Adapter())
    expected = primary if primary is not None else None
    if not isinstance(primary, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)) and cleanup_kind != 'ordinary':
        expected = cleanup
    if expected is not None:
        if expected is primary:
            # Context exit returns; Python propagates the original body object.
            owner.__exit__(type(primary), primary, None)
        else:
            with pytest.raises(type(expected)) as caught:
                owner.__exit__(type(primary), primary, None)
            assert caught.value is expected
        assert getattr(expected, '__notes__', ()) == ['Synthetic transcript incomplete during cleanup']
    else:
        with pytest.raises(ScriptMismatch):
            owner.__exit__(None, None, None)
    assert owner.closed


@pytest.mark.parametrize('stage', ['constructor', 'get_loop', 'run_unowned', 'run_task_owned', 'entry_partial'])
def test_source_internal_fallible_entry(monkeypatch, stage):
    import calder_markets.testing as testing
    primary = RuntimeError('entry')
    original_runner = asyncio.Runner
    captured = []
    if stage == 'entry_partial':
        original_enter = testing._ScriptedFixture.__aenter__
        async def fail(self):
            await original_enter(self)
            raise primary
        monkeypatch.setattr(testing._ScriptedFixture, '__aenter__', fail)
    else:
        class FaultRunner:
            def __init__(self):
                if stage == 'constructor':
                    raise primary
                self.real = original_runner()
                self._loop = None
                captured.append(self)
            def get_loop(self):
                self._loop = self.real.get_loop()
                if stage == 'get_loop':
                    raise primary
                return self._loop
            def run(self, coroutine):
                if stage == 'run_task_owned':
                    self.task = self._loop.create_task(coroutine)
                    self.coroutine = coroutine
                else:
                    self.coroutine = coroutine
                raise primary
            def close(self):
                if stage == 'run_task_owned':
                    assert inspect.getcoroutinestate(self.coroutine) != inspect.CORO_CLOSED
                self.real.close()
        monkeypatch.setattr(asyncio, 'Runner', FaultRunner)
    owner = scripted_sync_client()
    with pytest.raises(RuntimeError) as caught:
        owner.__enter__()
    assert caught.value is primary
    with pytest.raises(RuntimeError):
        owner.__enter__()
    for runner in captured:
        if runner._loop is not None:
            assert runner._loop.is_closed()
        if hasattr(runner, 'coroutine'):
            assert inspect.getcoroutinestate(runner.coroutine) == inspect.CORO_CLOSED


def test_source_internal_exit_fallback_and_runner_failure_primary(monkeypatch):
    import calder_markets.testing as testing
    primary = ValueError('body')
    owner = scripted_sync_client()
    client = owner.__enter__()
    original_runner_close = client._runner.close
    log = []
    async def failed_exit(*_):
        log.append('exit')
        raise RuntimeError('fixture-close')
    monkeypatch.setattr(owner._fixture, '__aexit__', failed_exit)
    original_session_close = owner._fixture._session.close
    async def fallback():
        log.append('session')
        await original_session_close()
    monkeypatch.setattr(owner._fixture._session, 'close', fallback)
    def failed_runner():
        log.append('runner')
        original_runner_close()
        raise RuntimeError('runner-close')
    monkeypatch.setattr(client._runner, 'close', failed_runner)
    owner.__exit__(ValueError, primary, None)
    assert log == ['exit', 'session', 'runner'] and owner.closed
    assert not getattr(primary, '__notes__', ())


def test_disjoint_owners_interleaved_same_thread():
    a, _, _ = original_reads()
    first = scripted_sync_client((HttpStep(a, receipt_for(a, observations={"cycle_number": 1})),))
    second = scripted_sync_client((HttpStep(a, receipt_for(a, observations={"cycle_number": 2})),))
    with first as one:
        with second as two:
            assert one.execute(a) == receipt_for(a, observations={"cycle_number": 1})
            assert two.execute(a) == receipt_for(a, observations={"cycle_number": 2})
        assert second.closed and not first.closed
    assert first.closed


def test_public_source_bound_application_no_constructor_patch():
    result = demonstrate()
    assert result['closed'] and len(result['calls']) == 7
    assert result['changes'][-1]['terminal']


def test_source_internal_every_adapter_attempted_unclosed_fact(monkeypatch):
    owner = scripted_sync_client()
    client = owner.__enter__()
    attempts = []
    class Failed:
        def close(self):
            attempts.append('failed')
            raise RuntimeError('adapter')
    class Healthy:
        def close(self):
            attempts.append('healthy')
            client._adapters.discard(self)
    client._adapters.update((Failed(), Healthy()))
    with pytest.raises(ScriptMismatch):
        client.close()
    assert set(attempts) == {'failed', 'healthy'}
    assert not owner.closed and owner._loop.is_closed() and owner._fixture.closed
    with pytest.raises(ScriptMismatch):
        owner.__exit__(None, None, None)
    assert len(attempts) == 2


def test_source_internal_cleanup_only_identity_pending_then_new_primary():
    owner = scripted_sync_client()
    client = owner.__enter__()
    failure = RuntimeError('close')
    class Adapter:
        def close(self):
            client._adapters.discard(self)
            raise failure
    client._adapters.add(Adapter())
    with pytest.raises(RuntimeError) as caught:
        client.close()
    assert caught.value is failure and owner.closed
    client.close()
    with pytest.raises(RuntimeError) as pending:
        owner.__exit__(None, None, None)
    assert pending.value is failure
    primary = ValueError('later')
    owner.__exit__(ValueError, primary, None)
    assert not getattr(primary, '__notes__', ())


def test_source_internal_unclosable_session_factual_closed_false(monkeypatch):
    owner = scripted_sync_client()
    client = owner.__enter__()
    attempts = []
    async def fail():
        attempts.append('session')
        raise RuntimeError('not closed')
    monkeypatch.setattr(owner._fixture._session, 'close', fail)
    with pytest.raises(ScriptMismatch):
        client.close()
    assert len(attempts) >= 2 and not owner.closed and owner._loop.is_closed()


def test_source_internal_runner_failure_before_loop_close_reports_false(monkeypatch):
    owner = scripted_sync_client()
    client = owner.__enter__()
    actual_close = client._runner.close
    def fail():
        raise RuntimeError('runner shutdown failed')
    monkeypatch.setattr(client._runner, 'close', fail)
    try:
        with pytest.raises(ScriptMismatch):
            client.close()
        assert not owner.closed and not owner._loop.is_closed() and owner._fixture.closed
        with pytest.raises(ScriptMismatch):
            owner.__exit__(None, None, None)
    finally:
        # Test harness cleanup of the deliberately injected failure;
        # no replacement Runner or SDK recovery path is introduced.
        actual_close()


@pytest.mark.parametrize('primary_kind', ['none', 'ordinary', 'cancel', 'keyboard', 'system'])
@pytest.mark.parametrize('cleanup_kind', ['cancel', 'keyboard', 'system'])
@pytest.mark.parametrize('incomplete', [False, True])
def test_native_session_cleanup_control_reaches_sync_owner(primary_kind, cleanup_kind, incomplete):
    import subprocess
    import sys
    from pathlib import Path

    # Inject after actual native closure, not Runner.run or
    # an outer fixture replacement. A child bound also protects pytest itself.
    script = r'''
import asyncio
import sys
from unittest.mock import patch

from calder_markets.testing import (CommonStreamScript, HttpStep, ScriptMismatch,
                                   StreamFrame, scripted_sync_client)
from examples.collect_originals import original_reads
from examples.group_common_streams import frame
from examples.typed_configuration import receipt_for

primary_kind, cleanup_kind, incomplete = sys.argv[1:]
incomplete = incomplete == "True"
primary = {"none": None, "ordinary": ValueError("body"),
           "cancel": asyncio.CancelledError("body"),
           "keyboard": KeyboardInterrupt("body"), "system": SystemExit(17)}[primary_kind]
cleanup = {"cancel": asyncio.CancelledError("native session close"),
           "keyboard": KeyboardInterrupt("native session close"),
           "system": SystemExit(23)}[cleanup_kind]
a, b, _ = original_reads()
steps = (HttpStep(a, receipt_for(a)),) + ((HttpStep(b, receipt_for(b)),) if incomplete else ())
owner = scripted_sync_client(steps, common_streams=(CommonStreamScript(
    "example-account", "ordinary_order", "original-a", (StreamFrame("text", frame("original-a")),)),))
fixture, log = owner._fixture, []
session = fixture._session
original_session_close = session.close
original_client_close = fixture._client.close
original_exit = fixture.__aexit__

async def close_session():
    log.append("session")
    await original_session_close()
    assert session.closed and session.resources_closed
    if log.count("session") == 1:
        raise cleanup

async def close_client():
    log.append("client")
    await original_client_close()

async def exit_fixture(*args):
    log.append("fixture")
    await original_exit(*args)

caught = None
with patch.object(session, "close", close_session), \
     patch.object(fixture._client, "close", close_client), \
     patch.object(fixture, "__aexit__", exit_fixture):
    try:
        with owner as client:
            loop = owner._loop
            assert client.execute(a) == receipt_for(a)
            reader = client.request_snapshots("example-account", "ordinary_order", "original-a",
                                              max_snapshots=2, timeout=2)
            reader.__enter__()
            assert next(reader)["request_key"] == "original-a"
            connection, = session._connections
            response, = session._responses
            original_adapter_close = reader.close
            original_runner_close = client._runner.close

            def close_adapter():
                log.append("adapter")
                original_adapter_close()
                assert reader._closed and connection.closed

            def close_runner():
                log.append("runner")
                original_runner_close()
                assert loop.is_closed()

            reader.close = close_adapter
            client._runner.close = close_runner
            if primary is not None:
                raise primary
    except BaseException as error:
        caught = error
    controls = (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
    expected = primary if isinstance(primary, controls) else cleanup
    assert caught is expected, (caught, expected)
    assert log == ["adapter", "fixture", "client", "session", "session", "runner"], log
    assert owner.closed and fixture._exited and client._closed and loop.is_closed()
    assert reader._closed and not client._adapters and connection.closed and response.closed
    assert connection._position == 1 and len(session._connections) == len(session._responses) == 1
    assert owner.calls == (("GET", "/v4/accounts/example-account/requests/ordinary_order/original-a"),)
    expected_notes = ["Synthetic transcript incomplete during cleanup"] if incomplete else []
    assert getattr(caught, "__notes__", []) == expected_notes
    if incomplete:
        try:
            owner.assert_complete()
        except ScriptMismatch:
            pass
        else:
            raise AssertionError("Unused read must remain incomplete")
    else:
        owner.assert_complete()
    client.close()
    original_adapter_close()
    try:
        next(reader)
    except StopIteration:
        pass
    else:
        raise AssertionError("Closed adapter replayed a pull")
    before = list(log)
    later_primary = ValueError("later body after manual close")
    owner.__exit__(ValueError, later_primary, None)
    assert log == before
    assert getattr(later_primary, "__notes__", []) == expected_notes
    try:
        owner.__exit__(None, None, None)
    except BaseException as pending:
        # An original primary is not a stored cleanup fault. The fresh control
        # is pending only when no earlier primary control suppressed it.
        if isinstance(primary, controls):
            assert isinstance(pending, ScriptMismatch)
        else:
            assert pending is cleanup
    else:
        assert isinstance(primary, controls) and not incomplete
    assert log == before
print("Native session cleanup checks completed", *sys.argv[1:], flush=True)
'''
    result = subprocess.run(
        [sys.executable, '-c', script, primary_kind, cleanup_kind, str(incomplete)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert result.stdout.strip() == f'Native session cleanup checks completed {primary_kind} {cleanup_kind} {incomplete}'


@pytest.mark.parametrize('cleanup_kind', ['cancel', 'keyboard', 'system'])
def test_native_manual_close_control_defers_to_later_body_primary(cleanup_kind):
    import subprocess
    import sys
    from pathlib import Path

    script = r'''
import asyncio
import sys
from unittest.mock import patch

from calder_markets.testing import scripted_sync_client

cleanup = {"cancel": asyncio.CancelledError("close"),
           "keyboard": KeyboardInterrupt("close"), "system": SystemExit(23)}[sys.argv[1]]
owner = scripted_sync_client()
client = owner.__enter__()
session, attempts = owner._fixture._session, []
original_close = session.close

async def close():
    attempts.append("session")
    await original_close()
    assert session.resources_closed
    if len(attempts) == 1:
        raise cleanup

with patch.object(session, "close", close):
    try:
        client.close()
    except BaseException as error:
        assert error is cleanup
    else:
        raise AssertionError("Manual close lost native control")
    assert owner.closed and owner._loop.is_closed() and attempts == ["session", "session"]
    client.close()
    later = ValueError("later body")
    owner.__exit__(ValueError, later, None)
    try:
        owner.__exit__(None, None, None)
    except BaseException as pending:
        assert pending is cleanup
    else:
        raise AssertionError("Pending manual-close control lost")
    assert attempts == ["session", "session"] and not getattr(later, "__notes__", ())
print("Manual close checks completed", sys.argv[1], flush=True)
'''
    result = subprocess.run(
        [sys.executable, '-c', script, cleanup_kind],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert result.stdout.strip() == f'Manual close checks completed {cleanup_kind}'


@pytest.mark.parametrize('primary_kind', ['ordinary', 'cancel', 'keyboard', 'system'])
@pytest.mark.parametrize('cleanup_kind', ['cancel', 'keyboard', 'system'])
def test_native_entry_rollback_control_sets_exit_fact(primary_kind, cleanup_kind):
    import subprocess
    import sys
    from pathlib import Path

    script = r'''
import asyncio
import sys
from unittest.mock import patch

import calder_markets.testing as testing

primary_kind, cleanup_kind = sys.argv[1:]
primary = {"ordinary": ValueError("entry"), "cancel": asyncio.CancelledError("entry"),
           "keyboard": KeyboardInterrupt("entry"), "system": SystemExit(17)}[primary_kind]
cleanup = {"cancel": asyncio.CancelledError("rollback"),
           "keyboard": KeyboardInterrupt("rollback"), "system": SystemExit(23)}[cleanup_kind]
owner = testing.scripted_sync_client()
fixture, attempts = owner._fixture, []
original_enter = testing.CalderClient.__aenter__
original_close = fixture._session.close

async def enter(client):
    await original_enter(client)
    attempts.append("enter")
    raise primary

async def close():
    attempts.append("session")
    await original_close()
    assert fixture._session.resources_closed
    raise cleanup

caught = None
with patch.object(testing.CalderClient, "__aenter__", enter), \
     patch.object(fixture._session, "close", close):
    try:
        owner.__enter__()
    except BaseException as error:
        caught = error
expected = cleanup if primary_kind == "ordinary" else primary
assert caught is expected, (caught, expected)
assert attempts == ["enter", "session"], attempts
assert fixture._entered and fixture._exited and owner.closed
assert owner._loop.is_closed() and owner._sync._closed and not owner._sync._adapters
owner.assert_complete()
owner.__exit__(ValueError, ValueError("later body"), None)
assert attempts == ["enter", "session"]
print("Entry rollback checks completed", *sys.argv[1:], flush=True)
'''
    result = subprocess.run(
        [sys.executable, '-c', script, primary_kind, cleanup_kind],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=10, check=False,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert result.stdout.strip() == f'Entry rollback checks completed {primary_kind} {cleanup_kind}'
