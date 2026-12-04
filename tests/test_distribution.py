"""Exact archive membership and isolated installed timed-lifecycle checks.

Consumer checks run in fresh environments outside the source checkout.
"""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt
from email.parser import BytesParser
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import venv
import zipfile
import pytest

ROOT = Path(__file__).resolve().parents[1]
LICENSE_SHA256 = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
RUNTIME_MODULES = {'polling.py', 'transport.py', 'cli.py', 'errors.py', 'consumers.py', 'sync.py', 'resources/__init__.py', 'parsing.py', 'types/common.py', 'diagnostics.py', 'py.typed', 'openapi.json', 'resources/state.py', 'validation.py', 'options.py', 'types/__init__.py', 'serialization.py', 'observations.py', '__init__.py', 'types/responses.py', 'types/execution.py', 'traversal.py', 'resources/orders.py', 'preparation.py', 'client.py', 'streaming.py', 'snapshots.py'}
SDIST_SOURCES = {'contracts/mcp-tools.json', 'docs/agent-guide.md', 'docs/compatibility.md', 'calder_markets/streaming.py', 'tests/test_validation.py', 'calder_markets/resources/state.py', 'tests/test_types.py', 'calder_markets/observations.py', 'tests/test_resources.py', 'calder_markets/parsing.py', 'examples/observe_request.py', 'tests/test_observations.py', 'examples/sync_workflow.py', 'calder_markets/errors.py', 'contracts/catalog-manifest.json', 'tests/test_response_consumption.py', 'calder_markets/sync.py', 'docs/sdk-architecture.md', 'calder_markets/openapi.json', 'calder_markets/types/responses.py', 'pyproject.toml', 'calder_markets/polling.py', 'tests/test_diagnostics.py', 'tests/test_errors.py', 'tests/test_streaming.py', 'tests/test_contracts.py', 'examples/read_request.py', 'tests/test_sync.py', 'tests/test_transport.py', 'calder_markets/options.py', 'tests/test_client.py', 'calder_markets/py.typed', 'calder_markets/snapshots.py', 'calder_markets/transport.py', 'tests/test_distribution.py', 'contracts/openapi.json', 'MANIFEST.in', 'tests/test_polling.py', 'calder_markets/types/__init__.py', 'calder_markets/types/common.py', 'calder_markets/serialization.py', 'tests/test_preparation.py', 'README.md', 'docs/quickstart.md', 'calder_markets/traversal.py', 'tests/test_examples.py', 'calder_markets/diagnostics.py', 'calder_markets/__init__.py', 'calder_markets/resources/orders.py', 'calder_markets/types/execution.py', 'tests/test_serialization.py', 'docs/mcp.md', 'calder_markets/consumers.py', 'examples/typed_configuration.py', 'tests/test_options.py', 'calder_markets/client.py', 'tests/conftest.py', 'examples/consume_snapshots.py', 'tests/test_consumers.py', 'tests/test_http_boundary.py', 'LICENSE', 'calder_markets/resources/__init__.py', 'calder_markets/validation.py', 'contracts/responses.schema.json', 'tests/test_cli.py', 'docs/api.md', 'examples/offline_workflow.py', 'calder_markets/preparation.py', 'calder_markets/cli.py'}

RUNTIME_MODULES |= {'testing.py', '_cohort.py', 'collection.py', 'stream_groups.py', 'monitoring.py'}
SDIST_SOURCES |= {'calder_markets/stream_groups.py', 'examples/group_common_streams.py', 'calder_markets/monitoring.py', 'examples/follow_originals.py', 'calder_markets/_cohort.py', 'tests/test_stream_groups.py', 'tests/test_collection.py', 'tests/test_testing.py', 'tests/test_monitoring.py', 'tests/test_expansion_sync.py', 'calder_markets/collection.py', 'tests/test_cohort.py', 'calder_markets/testing.py', 'docs/coordinated-reads.md', 'examples/collect_originals.py'}

RUNTIME_MODULES |= {"read_values.py", "stream.json"}
SDIST_SOURCES |= {"calder_markets/stream.json", "contracts/stream.json"}
SDIST_SOURCES |= {'tests/test_testing_sync.py', 'examples/sync_follow_originals.py', 'examples/select_read_values.py', 'tests/test_read_values.py', 'examples/sync_offline_application.py', 'tests/test_raw_testing.py', 'examples/sync_group_common_streams.py', 'tests/test_testing_conversations.py', 'examples/concurrent_original_conversations.py', 'examples/sync_collect_originals.py', 'examples/observe_read_values.py', 'examples/sync_read_values.py', 'tests/test_cli_readset.py', 'examples/handle_raw_response.py', 'examples/cancel_raw_response.py', 'calder_markets/read_values.py'}


def verify_license_metadata(metadata):
    assert metadata["License-Expression"] == "Apache-2.0"
    assert metadata.get_all("License-File") == ["LICENSE"]
    requirements = metadata.get_all("Requires-Dist")
    assert [r for r in requirements if ";" not in r] == ["aiohttp==3.14.4"]
    assert set(requirements) - {"aiohttp==3.14.4"} == {
        name + '; extra == "dev"' for name in
        ("pytest", "pytest-asyncio", "mypy", "build", "setuptools>=77", "wheel")
    }
    assert metadata.get_all("Provides-Extra") == ["dev"]

def wheel_members(path):
    with zipfile.ZipFile(path) as archive:
        names = set(archive.namelist())
        metadata_names = [name for name in names if name.endswith(".dist-info/METADATA")]
        assert len(metadata_names) == 1
        metadata = BytesParser().parsebytes(archive.read(metadata_names[0]))
    return names, metadata

def verify_wheel(path):
    names, metadata = wheel_members(path)
    modules = {name.removeprefix("calder_markets/") for name in names if name.startswith("calder_markets/")}
    assert modules == RUNTIME_MODULES
    other = names - {"calder_markets/" + module for module in RUNTIME_MODULES}
    assert all(".dist-info/" in name for name in other)
    assert metadata["Name"] == "calder-markets-sdk"
    assert metadata["Version"] == "0.1.0"
    assert metadata["Requires-Python"] == ">=3.11"
    verify_license_metadata(metadata)
    with zipfile.ZipFile(path) as archive:
        license_name, = (name for name in names if name.endswith(".dist-info/licenses/LICENSE"))
        assert hashlib.sha256(archive.read(license_name)).hexdigest() == LICENSE_SHA256
        assert archive.read(license_name) == (ROOT / "LICENSE").read_bytes()
    assert not any(name.startswith(("tests/", "examples/", "contracts/", "docs/")) for name in names)
    return sorted(names)

def verify_sdist(path):
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
        assert len(members) <= 134 and sum(m.size for m in members) <= 4 * 2**20
        roots = {member.name.split("/")[0] for member in members}
        assert len(roots) == 1
        root = next(iter(roots)) + "/"
        assert len({m.name for m in members}) == len(members)
        assert all(m.isfile() or m.isdir() for m in members)
        assert all(".." not in Path(m.name).parts and not Path(m.name).is_absolute() for m in members)
        assert all(m.name == Path(m.name).as_posix() for m in members)
        names = {m.name.removeprefix(root) for m in members if m.isfile()}
        license_text = archive.extractfile(root + "LICENSE").read()
        assert hashlib.sha256(license_text).hexdigest() == LICENSE_SHA256
        assert license_text == (ROOT / "LICENSE").read_bytes()
        for name in ("PKG-INFO", "calder_markets_sdk.egg-info/PKG-INFO"):
            verify_license_metadata(BytesParser().parsebytes(archive.extractfile(root + name).read()))
    metadata = {"PKG-INFO", "setup.cfg"} | {
        "calder_markets_sdk.egg-info/" + name for name in
        ("PKG-INFO", "SOURCES.txt", "dependency_links.txt", "requires.txt", "top_level.txt", "entry_points.txt")
    }
    assert names == SDIST_SOURCES | metadata, (names - SDIST_SOURCES - metadata, SDIST_SOURCES - names)
    return sorted(names)

def run_sdist_consumer(artifact_directory):
    directory = Path(artifact_directory).resolve()
    archive_path, = directory.glob("*.tar.gz")
    verify_sdist(archive_path)
    with tempfile.TemporaryDirectory(prefix="calder-sdist-") as temporary:
        staging = Path(temporary)
        with tarfile.open(archive_path, "r:gz") as archive:
            # Safety and exact-member validation precede extraction.
            archive.extractall(staging, filter="data")
        source, = staging.iterdir()
        assert not source.is_relative_to(ROOT)
        target = staging / "built"
        subprocess.run([sys.executable, "-m", "build", "--wheel", "--no-isolation", "--outdir", str(target)], cwd=source, check=True)
        shutil.copy2(archive_path, target / archive_path.name)
        executable = staging / "environment/bin/python"
        venv.EnvBuilder(with_pip=True).create(executable.parents[1])
        wheel, = target.glob("*.whl")
        verify_wheel(wheel)
        subprocess.run([str(executable), "-m", "pip", "install", "--no-index", "--find-links", os.environ["CALDER_WHEELHOUSE"],
                        str(wheel), "pytest", "pytest-asyncio", "mypy"], cwd=staging, check=True)
        environment = os.environ.copy()
        for name in ("CALDER_BASELINE_TRANSPORT", "CALDER_BASELINE_HTTP", "CALDER_BASELINE_POLLING"):
            environment.pop(name, None)
        environment["CALDER_ARTIFACT_DIR"] = str(target)
        environment["PYTHONPATH"] = os.environ["CALDER_NETWORK_GUARD"]
        # Shipped tests intentionally inspect their extracted source tree. The
        # separate installed consumer below proves site-packages, not checkout.
        try:
            subprocess.run([str(executable), "-m", "pytest", "-q", "--junitxml=" + str(target / "sdist-tests.xml")],
                           cwd=source, env=environment, check=True)
            subprocess.run([str(executable), "-c",
                            "import runpy; runpy.run_path('tests/test_distribution.py', run_name='__main__')",
                            "--consumer", str(target)],
                           cwd=source, env=environment, check=True)
        finally:
            # Preserve partial diagnostics even if the rebuilt consumer fails.
            for path in target.iterdir():
                if path.name.endswith((".json", ".xml")):
                    shutil.copy2(path, directory / ("sdist-" + path.name))
        assert not any(str(ROOT) in p.read_text() for p in target.glob("*.json"))
    print("Source distribution checks passed")


def installed_timed_journey():
    """Executed outside the checkout against the installed package."""
    import asyncio
    import importlib.metadata
    import calder_markets
    from aiohttp import web
    from calder_markets import CalderClient, CalderSyncClient, RequestOptions, prepare_operation, CalderTransportError
    assert "site-packages" in str(Path(calder_markets.__file__).resolve())
    assert importlib.metadata.version("aiohttp") == "3.14.4"
    terms = {"market_ref":{"symbol":"SOL-USD"}, "direction":"buy", "quantity":"0.100000000000000001", "limit_price":"100.0000", "slice_count":2, "interval_seconds":10}
    account, key = "original-account", "original-reference"
    submit = prepare_operation("start_timed",
        path_parameters={"account_id":account}, body={"request_key":key, "configuration":terms})
    read = prepare_operation("read_request",
        path_parameters={**{"account_id":account, "request_key":key}, "task": "timed"})
    reviewed = submit.render()
    terms["quantity"] = "changed-after-freeze"
    assert submit.render() == reviewed
    captured = []
    async def handler(request):
        captured.append((request.method, request.path, await request.json() if request.can_read_body else None))
        assert request.headers["Authorization"] == "Bearer synthetic-installed"
        return web.json_response(request_receipt(account, "timed", key, operation="submit" if request.method == "POST" else "read"))
    async def run():
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        origin = "http://127.0.0.1:" + str(site._server.sockets[0].getsockname()[1])
        try:
            async with CalderClient(origin, "synthetic-installed", allow_loopback_http=True) as client:
                await client.execute(submit, options=RequestOptions(2))
                result = await client.read_timed(account, key)
                assert result["request_key"] == key
            def synchronous():
                with CalderSyncClient(origin, "synthetic-installed", allow_loopback_http=True) as client:
                    assert client.execute(read)["request_key"] == key
            await asyncio.to_thread(synchronous)
        finally:
            await runner.cleanup()
    asyncio.run(run())
    assert [row[:2] for row in captured] == [
        ("POST", "/v4/accounts/original-account/timed-orders"),
        ("GET", "/v4/accounts/original-account/requests/timed/original-reference"),
        ("GET", "/v4/accounts/original-account/requests/timed/original-reference")]
    assert captured[0][2] == reviewed["body"]
    print("Installed SDK checks passed")


def test_declared_runtime_files_are_exact():
    actual = {str(p.relative_to(ROOT/"calder_markets")) for p in (ROOT/"calder_markets").rglob("*")
              if p.is_file() and "__pycache__" not in p.parts}
    assert actual == RUNTIME_MODULES


def test_built_artifacts_when_ci_provides_them():
    directory = os.environ.get("CALDER_ARTIFACT_DIR")
    if directory:
        wheel, = Path(directory).glob("*.whl")
        sdist, = Path(directory).glob("*.tar.gz")
        verify_wheel(wheel)
        verify_sdist(sdist)


def installed_expansion_journey():
    """Installed collection and stream checks outside the source checkout."""
    import asyncio
    import inspect
    import json
    from unittest.mock import patch
    import calder_markets
    from calder_markets import (CalderSyncClient, CalderClientError, ExecutionResult,
                               RequestOptions, collect_reads, monitor_reads,
                               group_request_snapshots, prepare_operation)
    from calder_markets.testing import (HttpStep, CommonStreamScript, StreamFrame,
                                        ScriptMismatch, scripted_client)
    assert "site-packages" in str(Path(calder_markets.__file__).resolve())
    a = prepare_operation("read_request",
                          path_parameters={**{"account_id": "a", "request_key": "first"}, "task": "ordinary_order"})
    b = prepare_operation("read_request",
                          path_parameters={**{"account_id": "a", "request_key": "second"}, "task": "timed"})
    wire = json.dumps(stream_receipt("a", "ordinary_order", "first"))
    async def run():
        started_a, started_b, release_a = asyncio.Event(), asyncio.Event(), asyncio.Event()
        fixture = scripted_client((HttpStep(a, receipt_for(a), started=started_a, release=release_a),
                                   HttpStep(b, receipt_for(b), started=started_b)))
        async with fixture as client:
            task = asyncio.create_task(collect_reads(client, (a, b), concurrency=2, timeout=2))
            await asyncio.wait_for(started_a.wait(), 1)
            await asyncio.wait_for(started_b.wait(), 1)
            assert not task.done()
            release_a.set()
            values = await task
            assert [v.index for v in values] == [0, 1]
            assert [v.value.data for v in values] == [receipt_for(a), receipt_for(b)]
        assert fixture.closed
        fixture = scripted_client((HttpStep(a, receipt_for(a)), HttpStep(b, {}, status_code=403),
                                   HttpStep(a, receipt_for(a, worker="completed"))))
        async with fixture as client:
            async with monitor_reads(client, (a, b), done=lambda i, r: r.data["worker"]["state"] == "completed",
                                     interval=0.001, concurrency=1, timeout=2, max_samples=4) as samples:
                values = [v async for v in samples]
            assert [v.outcome.index for v in values] == [0, 1, 0]
            assert isinstance(values[1].outcome.value, CalderClientError)
            assert values[-1].number == 2
        fixture = scripted_client(common_streams=(CommonStreamScript("a", "ordinary_order", "first", (StreamFrame("text", wire),)),))
        async with fixture as client:
            async with group_request_snapshots(client, (("a", "ordinary_order", "first"),), timeout=1,
                                               max_snapshots=1, failure_policy="isolate") as events:
                sample = await anext(events)
                assert sample.index == 0 and sample.value["request_key"] == "first"
        assert fixture.closed
        mismatch = scripted_client((HttpStep(a, receipt_for(a)),))
        try:
            async with mismatch as client:
                values = await collect_reads(client, (b,), concurrency=1, timeout=1)
                assert isinstance(values[0].value, CalderClientError)
        except ScriptMismatch:
            pass
        else:
            raise AssertionError("Normalized mismatch escaped final strict check")
        assert mismatch.closed
        fixture = scripted_client((HttpStep(a, receipt_for(a)),))
        async with fixture as client:
            values = await collect_reads(client, (a,), concurrency=1, timeout=1,
                                         options=RequestOptions(max_response_bytes=8))
            assert isinstance(values[0].value, CalderClientError)
    asyncio.run(run())
    fixture = scripted_client((HttpStep(a, receipt_for(a)),))
    with patch("calder_markets.sync.CalderClient", return_value=fixture._client):
        sync = CalderSyncClient("https://offline.invalid", "synthetic")
    try:
        def done(index, result):
            assert sync._busy and asyncio.get_running_loop().is_running()
            try:
                sync.execute(a)
            except RuntimeError:
                pass
            else:
                raise AssertionError("Sync predicate reentry succeeded")
            return True
        with sync.monitor_reads((a,), done=done, interval=1, concurrency=1,
                                timeout=1, max_samples=1) as samples:
            assert next(samples).number == 1 and not sync._busy
    finally:
        sync.close()
        fixture.assert_complete()
    assert fixture.closed
    print("Installed collection checks passed")


def installed_supplement_journey():
    """Installed observation checks through public factories, without private state or module patches."""
    import asyncio
    import json
    import calder_markets
    from calder_markets import (CalderSyncClient, CalderClientError, CalderResponseError, RequestOptions,
                                prepare_operation, select_read_values, observe_read_values)
    from calder_markets.testing import (BodyChunk, RawBody, HttpConversation, HttpStep, ScriptMismatch,
                                        CommonStreamScript, StreamFrame, scripted_client, scripted_sync_client)
    assert "site-packages" in str(Path(calder_markets.__file__).resolve())
    a = prepare_operation("read_request",
                          path_parameters={**{"account_id": "installed", "request_key": "a"}, "task": "ordinary_order"})
    b = prepare_operation("read_request",
                          path_parameters={**{"account_id": "installed", "request_key": "b"}, "task": "timed"})
    owner = scripted_sync_client(http_conversations=(
        HttpConversation((HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": None}})), HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": "0.0100"}})),
                          HttpStep(a, receipt_for(a, observations={"accounting": {"pnl_quote": "0.0100"}}, worker="completed")),
                          HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a, observations={"accounting": {"pnl_quote": "0.0100"}})).encode()),))))),
        HttpConversation((HttpStep(b, raw=RawBody((BodyChunk(b'{'),))),))),
        common_streams=(CommonStreamScript("installed", "ordinary_order", "a", (StreamFrame("text", json.dumps(stream_receipt("installed", "ordinary_order", "a"))),)),))
    with owner as client:
        assert type(client) is CalderSyncClient
        facts = client.collect_reads((a, b), concurrency=2, timeout=1, options=RequestOptions(0.5, 4096))
        assert facts[0].value.data == receipt_for(a, observations={"accounting": {"pnl_quote": None}}) and isinstance(facts[1].value, CalderResponseError)
        null = select_read_values(facts[0].value, ("/observations/accounting/pnl_quote", "/missing"), max_value_bytes=32, max_total_bytes=64)
        assert null[0].present and null[0].value is None and not null[1].present
        with client.observe_read_values((a,), pointers=("/observations/accounting/pnl_quote",), done=lambda i, r: r.data["worker"]["state"] == "completed",
                                        interval=0.001, concurrency=1, timeout=1, max_samples=3,
                                        max_value_bytes=32, max_total_bytes=64) as events:
            changes = list(events)
        assert len(changes) == 2 and changes[0].initial and changes[-1].terminal
        assert changes[-1].changes == ()
        with client.group_request_snapshots((("installed", "ordinary_order", "a"),), timeout=1, max_snapshots=2,
                                             failure_policy="isolate") as events:
            assert next(events).index == 0
        assert client.execute(a) == receipt_for(a, observations={"accounting": {"pnl_quote": '0.0100'}})
        client.close()
        assert owner.closed
    owner.assert_complete()
    assert len(owner.calls) == 5
    # A caught normalized mismatch and a caught manual-close assertion still
    # fail normal outer exit. No testing-private fields are read here.
    mismatch = scripted_sync_client((HttpStep(a, receipt_for(a)),))
    try:
        with mismatch as client:
            try:
                client.execute(b)
            except CalderClientError:
                pass
            try:
                client.close()
            except ScriptMismatch:
                pass
    except ScriptMismatch:
        pass
    else:
        raise AssertionError("Public owner lost pending mismatch")
    assert mismatch.closed
    async def independent():
        started, release = asyncio.Event(), asyncio.Event()
        fixture = scripted_client(http_conversations=(HttpConversation((
            HttpStep(a, raw=RawBody((BodyChunk(json.dumps(receipt_for(a, observations={"cycle_number": 1})).encode(), started=started, release=release),))), HttpStep(a, receipt_for(a, observations={"cycle_number": 2})))),
            HttpConversation((HttpStep(b, receipt_for(b, observations={"cycle_number": 3})),))))
        async with fixture as client:
            task = asyncio.create_task(client.execute(a))
            await asyncio.wait_for(started.wait(), 1)
            assert await client.execute(b) == receipt_for(b, observations={"cycle_number": 3})
            assert await client.execute(a) == receipt_for(a, observations={"cycle_number": 2})
            release.set()
            assert await task == receipt_for(a, observations={"cycle_number": 1})
        assert fixture.closed
    asyncio.run(independent())
    print("Installed observation checks passed")


def run_installed_type_consumers(executable, consumer, environment, directory):
    """Inert source snippets checked only by the installed external mypy."""
    readme = (ROOT / "README.md").read_text()
    lifecycle = readme.split("```python\n", 1)[1].split("```", 1)[0]
    observer = '''from collections.abc import Iterator
from typing import assert_type
from calder_markets import (
    CalderSyncClient, ExecutionResult, PreparedOperation, ReadValueEvent, RequestOptions,
)

def completed(index: int, result: ExecutionResult) -> bool:
    return index == 0 and result.status_code == 200

def observe(client: CalderSyncClient, operation: PreparedOperation) -> None:
    with client.observe_read_values(
        (operation,), pointers=("/state",), done=completed, interval=0.1,
        concurrency=1, timeout=2.0, max_samples=3, max_value_bytes=64,
        max_total_bytes=128, options=RequestOptions(),
    ) as events:
        iterator: Iterator[ReadValueEvent] = events
        event = next(iterator)
        assert_type(event, ReadValueEvent)
        assert_type(event.terminal, bool)
        assert_type(event.index, int)
'''
    bodies = '''from calder_markets import prepare_operation
from calder_markets.types.common import JSONValue, RecoveryBody

legacy: JSONValue = {"request_key": "legacy", "configuration": {
    "market_ref": {"symbol": "SOL-USD"}, "direction": "buy", "quantity": "0.1000", "limit_price": "100.0000",
    "slice_count": 2, "interval_seconds": 10,
}}
prepare_operation("start_timed",
                  path_parameters={"account_id": "caller-account"}, body=legacy)
recovery: RecoveryBody = {"receipt_id": "00000000-0000-4000-8000-000000000001"}
prepare_operation("read_recovery",
                  path_parameters={"account_id": "caller-account", "request_key": "caller-limit-7"}, body=recovery)
'''
    cases = {
        "readme_lifecycle": (lifecycle, None),
        "sync_observer": (observer, None),
        "body_compatibility": (bodies, None),
        "wrong_observation_argument": (observer.replace("interval=0.1", 'interval="wrong"'),
                                       ('Argument "interval" to "observe_read_values"', "[arg-type]")),
        "misspelled_event_attribute": (observer.replace("assert_type(event.terminal, bool)", "event.termminal"),
                                      ('"ReadValueEvent" has no attribute "termminal"', "[attr-defined]")),
    }
    config = consumer / "typed-mypy.ini"
    config.write_text("[mypy]\npython_version = 3.11\ncheck_untyped_defs = True\nexplicit_package_bases = True\n")
    isolated = environment.copy()
    isolated.pop("MYPYPATH", None)
    isolated.pop("MYPY_CACHE_DIR", None)
    results = {}
    receipt = {"checker": "installed mypy; offline wheelhouse", "snippets_executed": False,
               "readme_lifecycle_sha256": hashlib.sha256(lifecycle.encode()).hexdigest(),
               "wheel_sha256": hashlib.sha256(next(directory.glob("*.whl")).read_bytes()).hexdigest(),
               "cases": results}
    for name, (source, expected) in cases.items():
        path = consumer / (name + ".py")
        path.write_text(source)
        command = [str(executable), "-m", "mypy", "--config-file", str(config),
                   "--no-incremental", "--show-error-codes", "--no-error-summary", "--no-pretty", str(path)]
        result = subprocess.run(command, cwd=consumer, env=isolated, text=True, capture_output=True)
        errors = [line for line in result.stdout.splitlines() if ": error:" in line]
        accepted = (result.returncode == 0 and not errors) if expected is None else (
            result.returncode == 1 and len(errors) == 1 and all(part in errors[0] for part in expected))
        results[name] = {"command": command, "cwd": str(consumer), "returncode": result.returncode,
                         "stdout": result.stdout, "stderr": result.stderr, "accepted": accepted,
                         "expected_error": expected, "source_sha256": hashlib.sha256(source.encode()).hexdigest()}
        # Write before asserting so a failed remote check retains its diagnostic.
        (directory / "installed-typed-consumer.json").write_text(json.dumps(receipt, indent=2))
        assert str(ROOT) not in result.stdout + result.stderr + json.dumps(command)
        assert accepted, results[name]
    return receipt


def run_consumer(artifact_directory):
    import ast
    directory = Path(artifact_directory).resolve()
    wheel, = directory.glob("*.whl")
    sdist, = directory.glob("*.tar.gz")
    verify_wheel(wheel)
    verify_sdist(sdist)
    with tempfile.TemporaryDirectory(prefix="calder-consumer-") as temporary:
        consumer = Path(temporary)
        assert not consumer.is_relative_to(ROOT)
        venv.EnvBuilder(with_pip=True).create(consumer/"environment")
        executable = consumer/"environment/bin/python"
        subprocess.run([str(executable), "-m", "pip", "install", "--no-index", "--find-links", os.environ["CALDER_WHEELHOUSE"], str(wheel), "mypy"], cwd=consumer, check=True)
        # Source extraction is inert; executing this external file proves installed imports.
        tree = ast.parse(Path(__file__).read_text())
        functions = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in
                     ("installed_timed_journey", "installed_expansion_journey", "installed_supplement_journey")]
        assert len(functions) == 3
        recipe = consumer/"journey.py"
        recipe.write_text("from pathlib import Path\nfrom examples.typed_configuration import receipt_for, request_receipt, stream_receipt\n" + "\n".join(ast.unparse(function) for function in functions) +
                          "\ninstalled_timed_journey()\ninstalled_expansion_journey()\ninstalled_supplement_journey()\n")
        environment = os.environ.copy()
        environment["PYTHONPATH"] = os.environ.get("CALDER_NETWORK_GUARD", "")
        shutil.copytree(ROOT/"examples", consumer/"examples", ignore=shutil.ignore_patterns("__pycache__"))
        typed_receipt = run_installed_type_consumers(executable, consumer, environment, directory)
        subprocess.run([str(executable), str(recipe)], cwd=consumer, env=environment, check=True)
        for module in ("offline_workflow", "collect_originals", "follow_originals", "group_common_streams",
                       "select_read_values", "observe_read_values", "sync_read_values", "handle_raw_response",
                       "cancel_raw_response", "concurrent_original_conversations", "sync_offline_application",
                       "sync_collect_originals", "sync_follow_originals") :
            subprocess.run([str(executable), "-m", "examples." + module], cwd=consumer, env=environment, check=True)
        subprocess.run([str(executable), "-m", "examples.sync_group_common_streams", "--failure-policy", "isolate"],
                       cwd=consumer, env=environment, check=True)
        source_examples = {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                           for path in (ROOT / "examples").glob("*.py")}
        assert all(hashlib.sha256((consumer / name).read_bytes()).hexdigest() == digest
                   for name, digest in source_examples.items())
        receipt = {"typed_consumer_receipt": "installed-typed-consumer.json",
                   "typed_consumer_cases": sorted(typed_receipt["cases"]),
                   "source_bound_examples": source_examples, "wheel_sha256":hashlib.sha256(wheel.read_bytes()).hexdigest(),
                   "sdist_sha256":hashlib.sha256(sdist.read_bytes()).hexdigest(),
                   "recipe_sha256":hashlib.sha256(recipe.read_bytes()).hexdigest()}
        (directory/"installed-consumer.json").write_text(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("--consumer", "--sdist-consumer"):
        raise SystemExit("Usage: test_distribution.py --consumer|--sdist-consumer ARTIFACT_DIRECTORY")
    (run_consumer if sys.argv[1] == "--consumer" else run_sdist_consumer)(sys.argv[2])
