"""Source-tree HTTP boundary checks with the pinned dependency and loopback sockets."""
from examples.typed_configuration import receipt_for, request_receipt, stream_receipt, connection_receipt, recovery_receipt


def installed_http_boundary():
    import asyncio
    from contextlib import asynccontextmanager
    import importlib.metadata
    import json
    import os
    from pathlib import Path
    import runpy
    import socket
    import sys
    sys.path.insert(0, str(Path.cwd()))
    from types import SimpleNamespace
    from unittest.mock import patch
    import zlib

    # Isolated child interpreters load the same trusted loopback restriction.
    if os.environ.get('CALDER_NETWORK_GUARD'):
        runpy.run_path(str(Path(os.environ['CALDER_NETWORK_GUARD']) / 'sitecustomize.py'))
    original_connect = socket.socket.connect
    def local_connect(sock, address):
        assert isinstance(address, tuple) and address[0] in ('127.0.0.1', '::1')
        return original_connect(sock, address)
    socket.socket.connect = local_connect
    import aiohttp
    from aiohttp import web
    from calder_markets import (
        CalderClient, CalderSyncClient, CalderResponseError, CalderTransportError,
        CalderTimeoutError, RequestOptions, prepare_operation,
    )
    from calder_markets import cli
    assert importlib.metadata.version('aiohttp') == '3.14.4'
    read = prepare_operation('read_request',
                             path_parameters={**{'account_id':'acct', 'request_key':'original'}, "task": "ordinary_order"})
    receipts = {}

    @asynccontextmanager
    async def service(handler):
        app = web.Application()
        app.router.add_route('*', '/{tail:.*}', handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '127.0.0.1', 0)
        await site.start()
        try:
            yield 'http://127.0.0.1:' + str(site._server.sockets[0].getsockname()[1])
        finally:
            await runner.cleanup()

    async def disconnects():
        counts = {}
        for mode in ('raw_get', 'raw_ws', 'sdk_get', 'sdk_ws', 'sdk_post'):
            seen = []
            async def drop(reader, writer):
                try:
                    header = await reader.readuntil(b'\r\n\r\n')
                    seen.append(header.split(b'\r\n', 1)[0].decode())
                finally:
                    writer.close()
                    await writer.wait_closed()
            server = await asyncio.start_server(drop, '127.0.0.1', 0)
            origin = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
            try:
                if mode.startswith('raw'):
                    async with aiohttp.ClientSession() as session:
                        try:
                            if mode == 'raw_get':
                                await session.get(origin + '/read')
                            else:
                                await session.ws_connect(origin + '/stream')
                        except (aiohttp.ClientOSError, aiohttp.ServerDisconnectedError):
                            pass
                        else:
                            raise AssertionError('Expected baseline disconnect')
                    assert len(seen) == 2, (mode, seen)
                else:
                    async with CalderClient(origin, 'synthetic', allow_loopback_http=True) as client:
                        try:
                            if mode == 'sdk_get':
                                await client.execute(read)
                            elif mode == 'sdk_ws':
                                await client.stream('acct', "ordinary_order", 'original')
                            else:
                                await client.submit_timed('acct', 'original', {'market_ref':{'symbol':'SOL-USD'}, 'direction':'buy', 'quantity':'0.0100', 'limit_price':'100', 'slice_count':2, 'interval_seconds':10})
                        except CalderTransportError as error:
                            assert error.status is None and error.__context__ is None
                        else:
                            raise AssertionError('Expected safe first failure')
                    assert len(seen) == 1, (mode, seen)
                counts[mode] = len(seen)
            finally:
                server.close()
                await server.wait_closed()
        receipts['disconnect_attempts'] = counts

    async def bodies():
        expected = request_receipt('acct', 'ordinary_order', 'original')
        state = {'body': json.dumps(expected).encode(), 'mime':'application/json',
                 'compressed':False, 'chunked':False}
        seen = []
        async def handler(request):
            seen.append((request.method, request.path_qs))
            body = state['body']
            headers = {'Content-Type': state['mime']}
            if state['compressed']:
                body = zlib.compress(body)
                headers['Content-Encoding'] = 'deflate'
            if state['chunked']:
                response = web.StreamResponse(headers=headers)
                response.enable_chunked_encoding()
                await response.prepare(request)
                for index in range(0, len(body), 7):
                    await response.write(body[index:index+7])
                await response.write_eof()
                return response
            return web.Response(body=body, headers=headers)

        async with service(handler) as origin:
            async with CalderClient(origin, 'synthetic', allow_loopback_http=True) as client:
                expected = request_receipt('acct', 'ordinary_order', 'original')
                for chunked, compressed in ((False,False),(True,False),(False,True),(True,True)):
                    state.update(chunked=chunked, compressed=compressed)
                    length = len(state['body'])
                    assert await client.execute(read, options=RequestOptions(max_response_bytes=length)) == expected
                    before = len(seen)
                    try:
                        await client.execute(read, options=RequestOptions(max_response_bytes=length-1))
                    except CalderResponseError as error:
                        assert error.status == 200 and error.elapsed_seconds >= 0
                        assert error.__context__ is error.__cause__ is None
                    else:
                        raise AssertionError('Next delivered byte must fail')
                    assert len(seen) == before + 1
                state.update(chunked=False, compressed=False, body=b'{"metric":1e400}')
                with __import__('pytest').raises(CalderResponseError):
                    await client.read('acct', 'ordinary_order', 'original')
                for payload in (b'{"opaque-secret":1e400}', b'{"opaque-secret":NaN}',
                                b'{"opaque-secret":Infinity}',
                                b'['*2000+b'0'+b']'*2000):
                    state['body'] = payload
                    for lane in ('prepared', 'info'):
                        before = len(seen)
                        try:
                            if lane == 'raw':
                                await client.read('acct',"ordinary_order", 'original')
                            elif lane == 'info':
                                await client.execute_with_info(read)
                            else:
                                await client.execute(read)
                        except CalderResponseError as error:
                            import traceback
                            assert error.status == 200 and error.elapsed_seconds >= 0
                            rendered = ''.join(traceback.format_exception(error))
                            assert 'opaque-secret' not in rendered and 'Authorization' not in rendered
                            assert error.__context__ is error.__cause__ is None
                        else:
                            raise AssertionError('Remote finite-data/depth failure must be safe')
                        assert len(seen) == before + 1
                # Valid deep JSON can be supported at different depths by
                # Python versions. Exercise an actual copy recursion failure
                # deterministically only after the native decoder has returned.
                from calder_markets import diagnostics
                copy_json = diagnostics.to_wire
                def shallow_copy(value):
                    previous = sys.getrecursionlimit()
                    try:
                        sys.setrecursionlimit(300)
                        return copy_json(value)
                    finally:
                        sys.setrecursionlimit(previous)
                state['body'] = b'['*700+b'0'+b']'*700
                with patch.object(diagnostics, 'to_wire', shallow_copy):
                    try:
                        await client.execute(read)
                    except CalderResponseError as error:
                        assert error.status == 200 and error.elapsed_seconds >= 0
                        assert error.__context__ is error.__cause__ is None
                    else:
                        raise AssertionError('Real remote detachment recursion failure must be safe')
                expected = receipt_for(read, references={'client_order_id': 'café', 'venue_order_id': None})
                charset_body = json.dumps(expected, ensure_ascii=False).encode('iso-8859-1')
                state.update(body=charset_body, mime='application/problem+json; charset=iso-8859-1')
                assert await client.execute(read, options=RequestOptions(max_response_bytes=len(charset_body))) == expected
                state.update(body=b'{"label":"\xff"}', mime='application/json')
                try:
                    await client.execute(read, options=RequestOptions(max_response_bytes=100))
                except CalderResponseError:
                    pass
                else:
                    raise AssertionError('Invalid Unicode must fail')
                state.update(body=b'{"valid":true}', mime='text/plain')
                try:
                    await client.execute(read, options=RequestOptions(max_response_bytes=100))
                except CalderResponseError:
                    pass
                else:
                    raise AssertionError('Native MIME restriction must remain')
                expected = receipt_for(read, references={'client_order_id': 'x' * 2048})
                state.update(body=json.dumps(expected).encode(), mime='application/json')
                assert len((await client.execute(read))['references']['client_order_id']) == 2048
                assert len((await client.read('acct', 'ordinary_order', 'original'))['references']['client_order_id']) == 2048

                # Cooperative postprocessing clock: actual native decoder and
                # detachment complete before the synthetic monotonic advance.
                # This demonstrates late-success rejection, not CPU preemption.
                from calder_markets import diagnostics, transport
                original_copy = diagnostics.to_wire
                clock = [0.0]
                def copy_then_advance(value):
                    copied = original_copy(value)
                    clock[0] = 2.0
                    return copied
                with patch.object(transport, 'time', SimpleNamespace(monotonic=lambda: clock[0])), patch.object(diagnostics, 'to_wire', copy_then_advance):
                    before = len(seen)
                    try:
                        await client.execute_with_info(read, options=RequestOptions(timeout=1))
                    except CalderTimeoutError as error:
                        assert error.status == 200 and error.elapsed_seconds == 2.0
                    else:
                        raise AssertionError('Late successful copy must be timeout')
                    assert len(seen) == before + 1
                clock[0] = 0.0
                with patch.object(transport, 'time', SimpleNamespace(monotonic=lambda: clock[0])), patch.object(diagnostics, 'to_wire', copy_then_advance):
                    result = await client.execute_with_info(read, options=RequestOptions(timeout=3))
                    assert result.elapsed_seconds == 2.0

            # CLI uses its real sync execution against loopback; only its
            # constructor's deliberate test-only origin opt-in is substituted.
            state.update(body=b'{"opaque-secret":1e400}')
            def command():
                captured = []
                def local_client(endpoint, bearer):
                    return CalderSyncClient(endpoint, bearer, allow_loopback_http=True)
                with patch.dict(os.environ, {'CALDER_ENDPOINT':origin,'CALDER_BEARER_TOKEN':'synthetic'}), patch.object(cli, 'CalderSyncClient', local_client), patch.object(cli, '_write', lambda value, **kw: captured.append(value)):
                    status = cli.main(['read','--operation',read.operation_id,'--account-id','acct','--request-key','original', "--task", "ordinary_order"])
                assert status == 3 and captured == [{'error':{'code':'remote','message':'Calder operation failed'}}]
                return status
            receipts['cli_remote_exit'] = await asyncio.to_thread(command)
            expected = receipt_for(read)
            state.update(body=json.dumps(expected).encode(), mime='application/json')
            def documented_command():
                captured = []
                def local_client(endpoint, bearer):
                    return CalderSyncClient(endpoint, bearer, allow_loopback_http=True)
                with patch.dict(os.environ, {'CALDER_ENDPOINT':origin,'CALDER_BEARER_TOKEN':'synthetic'}), patch.object(cli, 'CalderSyncClient', local_client), patch.object(cli, '_write', lambda value, **kw: captured.append(value)):
                    status = cli.main(['read','--operation','read_request','--account-id','acct','--request-key','original', "--task", "ordinary_order"])
                assert status == 0 and captured == [expected]
            await asyncio.to_thread(documented_command)
            assert seen[-1] == ('GET','/v4/accounts/acct/requests/ordinary_order/original')
        receipts['body_cases'] = 'exact/next-byte, chunked, compressed, native MIME/charset, finite/deep, no-limit, late-copy'

    async def run():
        await disconnects()
        await bodies()
    try:
        asyncio.run(run())
    finally:
        socket.socket.connect = original_connect
    print('HTTP boundary results: ' + json.dumps(receipts, sort_keys=True))


def test_real_http_boundary_source_tree_recipe():
    installed_http_boundary()


def test_bounded_reader_never_full_reads_or_decodes_after_overflow():
    import asyncio
    from types import SimpleNamespace
    from calder_markets.transport import _bounded_body
    class Content:
        def __init__(self):
            self.offset = 0
            self.requests = []
        async def read(self, count):
            assert count > 0
            self.requests.append(count)
            self.offset += count
            return b'x' * count
    content = Content()
    response = SimpleNamespace(content=content)
    try:
        asyncio.run(_bounded_body(response, 100000))
    except ValueError:
        pass
    else:
        raise AssertionError('Expected limit')
    assert content.offset == 100001 and content.requests == [65536,34465]
    assert not hasattr(response, '_body')


def test_readme_commands_belong_to_actual_catalog():
    import json
    from pathlib import Path
    import re
    root = Path(__file__).resolve().parents[1]
    spec = json.loads((root/'calder_markets/openapi.json').read_text())
    operations = {op['operationId'] for item in spec['paths'].values() for method,op in item.items() if method in {'get','post','put','delete','patch'}}
    commands = re.findall(r'calder (?:prepare|read) --operation (\S+)', (root/'README.md').read_text())
    assert commands and all(name in operations for name in commands)
    assert len(spec['paths']) == 8 and len(operations) == 8
    assert len(spec['components']['schemas']) >= 5
