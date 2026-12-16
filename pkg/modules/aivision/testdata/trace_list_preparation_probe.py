"""Paired real-SQL summary list probe; launched by the Go integration fixture."""
import json
import os
from pathlib import Path
import re
import resource
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path.cwd()))
import django
django.setup()
from apps.core.trace_query.memory_budget import _current, query_memory_scope
from apps.core.trace_query.signoz.provider import SignozTraceProvider, _SigNozClient
from apps.core.trace_query.signoz.read_model import PATH
from apps.core.trace_query.types import TraceListQuery, TraceQueryServiceError

mode, endpoint, start, extra = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
worker_config = {'endpoint': endpoint, 'agent_product_filter': 'OpenCode', 'api_key': 'worker'}
worker_client = _SigNozClient(worker_config)

def peak_mib():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024*1024 if sys.platform == 'darwin' else 1024), 1)

if mode == 'worker':
    import traceback
    from apps.core.trace_query.signoz import list_preparation
    from apps.core.trace_query.signoz.list_preparation import process_prepared_list_batch
    build_row = list_preparation.build_prepared_row
    def diagnosed_build_row(*args, **kwargs):
        try:
            return build_row(*args, **kwargs)
        except Exception:
            traceback.print_exc()
            raise
    list_preparation.build_prepared_row = diagnosed_build_row
    publish = worker_client.post
    def diagnosed_publish(path, *, payload, **kwargs):
        if payload.get('failure'):
            print('Preparation failure:', json.dumps(payload['failure']), flush=True)
        return publish(path, payload=payload, **kwargs)
    worker_client.post = diagnosed_publish
    totals = dict(claimed=0, published=0, conflicts=0, failed=0)
    at = time.perf_counter()
    for _ in range(10000):
        result = process_prepared_list_batch(worker_client, space_id='scope', prices=[], limit=25, worker_id='integration-worker')
        for key in totals:
            totals[key] += result[key]
        assert not result['failed'] and not result['conflicts'], result
        if not result['claimed']:
            break
    else:
        raise AssertionError('preparation did not terminate')
    print(json.dumps({'phase': 'background-preparation', **totals, 'seconds': round(time.perf_counter()-at, 3), 'workerPeakRssMiB': peak_mib()}), flush=True)
    raise SystemExit(0)

if mode == 'managed':
    from threading import Event
    from apps.core.trace_query.signoz.managed_projection import ManagedProjector, ProjectionTarget

    target = ProjectionTarget('integration', 'scope', worker_client, [])
    worker, stopped = ManagedProjector(), Event()
    publish = worker_client.post
    batches = []

    def observed_publish(path, *, payload, **kwargs):
        receipt = publish(path, payload=payload, **kwargs)
        if path.endswith('/list-publish'):
            assert receipt.get('published') and receipt['state'] != 'failed', receipt
            batches.append(len(payload['rows']))
            if receipt['state'] == 'ready':
                stopped.set()
        return receipt

    worker_client.post = observed_publish
    at = time.perf_counter()
    with patch('apps.core.trace_query.signoz.managed_projection.discover_targets', return_value=[target]):
        for cycle in range(1, 87):
            assert worker.iteration()[0]['state'] == 'ready'
            worker.wait_for_next_iteration(stopped, 2)
            if stopped.is_set():
                break
    assert stopped.is_set() and sum(batches) == extra + 43 and cycle < len(batches), (cycle, batches)
    print(json.dumps({'phase': 'managed-worker', 'cycles': cycle, 'batches': len(batches),
        'published': sum(batches), 'seconds': round(time.perf_counter()-at, 4), 'workerPeakRssMiB': peak_mib()}), flush=True)
    raise SystemExit(0)

if mode == 'project':
    from apps.core.trace_query.signoz.read_model_projection import project_batch
    at = time.perf_counter()
    after, published, deferred = '', 0, 0
    for _ in range(10000):
        result = project_batch(worker_client, space_id='scope', prices=[], limit=500, after_trace_id=after, backfill=True)
        published += result['published']
        deferred += result['deferred']
        assert not result['conflicts'], result
        after = result['afterTraceId']
        if result.get('backfillComplete') and not after:
            break
    else:
        raise AssertionError('projection did not terminate')
    assert deferred == 0, deferred
    print(json.dumps({'phase': 'background-indexing', 'published': published, 'seconds': round(time.perf_counter()-at, 3), 'workerPeakRssMiB': peak_mib()}), flush=True)
    raise SystemExit(0)

provider = SignozTraceProvider()
space = SimpleNamespace(uuid='scope', type=2)
config = {'endpoint': endpoint, 'agent_product_filter': 'OpenCode', 'api_key': 'foreground'}
source = (Path.cwd().parent/'vfe/src/components/traces-otel/types.ts').read_text()
field_block = re.search(r'export const TRACE_LIST_FIELDS = \[(.*?)\]', source, re.S)
fields = re.findall(r'"([^"]+)"', field_block.group(1))
params = {'from': start, 'to': start+60000, 'agent_uuid': 'agent', 'agent_product': 'OpenCode',
          'fields': fields, 'orderBy': 'start_time_unix_nano.desc', 'limit': 20}
measurements = []

def run_background(action='worker'):
    run = subprocess.run([sys.executable, __file__, action, endpoint, str(start), str(extra)],
                         text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=1200)
    if run.returncode:
        raise AssertionError(run.stdout+'\n'+run.stderr)
    print(run.stdout, end='', flush=True)

if mode in ('isolation', 'facets'):
    def fetch(**changes):
        query = TraceListQuery(space, None, {**params, **changes})
        try:
            with query_memory_scope():
                return provider.query_traces(query)
        except TraceQueryServiceError as exc:
            assert exc.code == 3039, (exc.code, exc.reason)
        run_background()
        with query_memory_scope():
            return provider.query_traces(query)

    with patch.object(provider, '_context', return_value=(_SigNozClient(config), config)):
        if mode == 'facets':
            for ids, limited in [([3], True), ([1, 2], True), ([1], False)]:
                wanted = [format(i, '032x') for i in ids]
                page = fetch(filters=[{'field': 'trace_id', 'op': 'in', 'value': wanted}])
                assert sorted(item['trace_id'] for item in page['data']) == wanted
                assert page['meta']['complete'] and page['meta']['totalItems'] == len(ids)
                assert page['meta'].get('unavailableFacets', []) == (['tags'] if limited else [])
                assert len(page['facets']['tags']) == (0 if limited else 499)
                assert page['facets']['env'] == [{'value': 'prod', 'count': len(ids)}]
            by_tag = fetch(tags=['t-2-3'])
            assert [item['trace_id'] for item in by_tag['data']] == [format(3, '032x')]
            raise SystemExit(0)

        first = fetch(page=1)
        second = fetch(page=2)
        assert [len(page['data']) for page in (first, second)] == [20, 2]
        items = first['data'] + second['data']
        assert len({row['trace_id'] for row in items}) == 22
        assert first['meta']['totalItems'] == 22 and first['meta']['partialItems'] == 1
        assert first['meta']['complete'] and not first['meta']['ioPreviewComplete']
        assert all(row['ioPreview']['complete'] for row in items[:-1])
        assert items[-1]['summaryPartial'] and items[-1]['span_count'] == 5
        assert 'ioPreview' not in items[-1] and items[-1]['summaryReason'] == 'source_trace_payload_limit'
        filtered = fetch(searchType='input', keyword='healthy')
        assert filtered['meta']['totalItems'] == 21 and filtered['meta']['incompleteItems'] == 1
        assert not filtered['meta']['complete'] and len(filtered['data']) == 20
    raise SystemExit(0)

def call(query, record=False):
    at = time.perf_counter()
    with query_memory_scope():
        result = provider.query_traces(TraceListQuery(space, None, query))
        read_bytes = _current.get().bytes_read
    body_bytes = len(json.dumps(result, ensure_ascii=False).encode())
    assert result['meta']['complete'] is True
    assert len(result['data']) <= query.get('limit', 50)
    for row in result['data']:
        assert not {'spans', 'payload', 'attributes.gen_ai.input.messages', 'attributes.gen_ai.output.messages',
                    'attributes.gen_ai.tool.call.arguments', 'attributes.gen_ai.tool.call.result'}.intersection(row)
        preview = row['ioPreview']
        assert preview['complete'] is True
        assert all(preview[key] is None or len(preview[key]) <= 1024 for key in ('input', 'output'))
    # Bound foreground transfer to summaries, including metadata and facets.
    assert read_bytes < max(65536, len(result['data'])*16384), (read_bytes, len(result['data']))
    assert body_bytes < max(32768, len(result['data'])*8192), (body_bytes, len(result['data']))
    measurement = {'page': query.get('page', 1), 'limit': query['limit'], 'mode': result['meta']['queryMode'],
                   'rows': len(result['data']), 'total': result['meta']['totalItems'], 'readBytes': read_bytes,
                   'responseBytes': body_bytes, 'seconds': round(time.perf_counter()-at, 4)}
    if record:
        measurements.append(measurement)
        print(json.dumps(measurement), flush=True)
    return result

def ready(query):
    for _ in range(4):
        try:
            return call(query)
        except TraceQueryServiceError as exc:
            assert exc.code == 3039, (exc.code, exc.message, exc.reason)
            run_background()
    raise AssertionError('query remained preparing after completed worker batches')

with patch.object(provider, '_context', return_value=(_SigNozClient(config), config)):
    # Registering a cold list cannot hydrate its raw window synchronously.
    try:
        call(params)
    except TraceQueryServiceError as exc:
        assert exc.code == 3039, (exc.code, exc.message, exc.reason)
    else:
        raise AssertionError('cold ordinary list returned before summary preparation')

    for _ in range(10000):
        enrollment = worker_client.post(PATH+'/backfill', payload={'space_id': 'scope', 'limit': 500})
        assert enrollment['supported'] is True, enrollment
        if enrollment.get('complete') is True:
            break
    else:
        raise AssertionError('source enrollment did not complete')

    original = ready(params)
    assert original['meta']['queryMode'] == 'prepared_summary', original['meta']
    assert original['meta']['totalItems'] == 42
    assert original['data'][0]['trace_id'] == format(39, '032x')
    assert original['data'][0]['span_count'] == 360
    for limit in (5, 20, 200):
        result = call({**params, 'limit': limit}, record=True)
        assert result['meta']['totalItems'] == 42
        assert len(result['data']) == min(limit, 42)
        assert result['data'][:min(limit, 20)] == original['data'][:min(limit, 20)]
    second = call({**params, 'page': 2, 'limit': 20}, record=True)
    assert not set(row['trace_id'] for row in original['data']).intersection(row['trace_id'] for row in second['data'])
    assert original['facets']['username'] == [{'value': 'tester', 'count': 41}]

    output = os.environ.get('SIGNOZ_TEST_TRACE_LIST_CAPTURE')
    if output:
        destination = Path(output); destination.mkdir(parents=True, exist_ok=True)
        for limit in (20, 5):
            result = call({**params, 'limit': limit})
            (destination/f'recovered-page-{limit}.json').write_text(json.dumps(result, ensure_ascii=False, indent=2)+'\n')

    selected = ready({**params, 'orderBy': 'total_tokens.desc', 'limit': 5,
                      'filters': [{'field': 'span_count', 'op': '>', 'value': 300}]})
    assert selected['meta']['totalItems'] == 1 and selected['data'][0]['span_count'] == 360
    tail = ready({**params, 'input_keyword': 'unique_giant_tail_match', 'limit': 5})
    assert tail['meta']['totalItems'] == 1 and tail['data'][0]['trace_id'] == format(40, '032x')
    assert tail['data'][0]['ioPreview']['inputTruncated'] is True
    assert 'tail_match' not in tail['data'][0]['ioPreview']['input'].lower()
    boundary = ready({**params, 'trace_id': format(41, '032x'), 'limit': 5})
    assert boundary['meta']['totalItems'] == 1 and boundary['data'][0]['span_count'] == 1
    assert 'boundary-selected' in boundary['data'][0]['ioPreview']['input']
    assert boundary['data'][0]['ioPreview']['rootObservationId'] == format(84, '016x')
    other = ready({**params, 'agent_uuid': 'other-agent', 'limit': 5})
    assert other['meta']['totalItems'] == 1 and other['data'][0]['trace_id'] == format(42, '032x')

    # Existing CLI/onboarding bodies may omit an Agent predicate.
    unscoped_params = {key: value for key, value in params.items() if key != 'agent_uuid'}
    unscoped = ready({**unscoped_params, 'limit': 200})
    assert unscoped['meta']['totalItems'] == 43
    assert format(42, '032x') in {row['trace_id'] for row in unscoped['data']}
    assert format(43, '032x') not in {row['trace_id'] for row in unscoped['data']}

    # A default-window API caller can poll the exact receipt after its clock moves.
    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromtimestamp((start+60000)/1000, tz=timezone.utc)
    implicit = {key: value for key, value in params.items() if key not in {'from', 'to'}}
    implicit['input_keyword'] = 'unique_giant_tail_match'
    with patch('apps.core.trace_query.signoz.provider.datetime', FixedClock):
        try:
            call(implicit)
        except TraceQueryServiceError as exc:
            assert exc.code == 3039 and exc.details.get('query_id'), (exc.code, exc.details)
            implicit.update({key: exc.details[key] for key in ('from', 'to')})
        else:
            raise AssertionError('default-window content query did not prepare')
    implicit_result = ready(implicit)
    assert implicit_result['meta']['totalItems'] == 1
    assert implicit_result['data'][0]['trace_id'] == format(40, '032x')
    print(json.dumps({'phase': 'optional-agent-and-frozen-default-window', 'unscopedTotal': 43, 'implicitContentMatches': 1}), flush=True)

    wide_params = {**params, 'from': start-14*24*3600*1000}
    wide_result = ready(wide_params)
    assert wide_result['meta']['totalItems'] == 42+extra
    for limit in (5, 20, 200):
        result = call({**wide_params, 'limit': limit}, record=True)
        assert len(result['data']) == min(limit, 42+extra)
    # Build normal canonical projections in a separate background process too.
    run_background('project')
    indexed = call(wide_params, record=True)
    assert indexed['meta']['queryMode'] == 'read_model', indexed['meta']
    assert indexed['meta']['totalItems'] == wide_result['meta']['totalItems']
    assert [row['trace_id'] for row in indexed['data']] == [row['trace_id'] for row in wide_result['data']]
    assert indexed['facets'] == wide_result['facets']

    # Name sorting is intentionally outside the indexed-page sort contract;
    # its prepared fallback should now reuse clean canonical projections.
    fallback_params = {**wide_params, 'orderBy': 'name.desc'}
    fallback = ready(fallback_params)
    assert fallback['meta']['queryMode'] == 'prepared_summary', fallback['meta']
    assert fallback['meta']['totalItems'] == 42+extra
    assert [row['trace_id'] for row in fallback['data']] == sorted((row['trace_id'] for row in fallback['data']), reverse=True)

    if extra:
        def measured(index, barrier=None, direct=False):
            if barrier:
                barrier.wait(timeout=30)
            at = time.perf_counter()
            try:
                if direct:
                    result = _SigNozClient(config).get(PATH+'/list-page', params={
                        'space_id': 'scope', 'query_id': fallback['meta']['query_id'], 'page': 1, 'limit': 20})
                    assert result['state'] == 'ready' and len(result['data']) == 20
                else:
                    query = wide_params if index % 2 else fallback_params
                    result = call({**query, 'limit': 5 if index % 3 else 20})
                    assert result['meta']['totalItems'] == 42+extra
                return {'code': 0, 'seconds': time.perf_counter()-at}
            except TraceQueryServiceError as exc:
                assert exc.code == 3037, (exc.code, exc.message, exc.reason)
                return {'code': exc.code, 'seconds': time.perf_counter()-at}

        def summarize(phase, results, elapsed):
            durations = sorted(item['seconds'] for item in results if item['code'] == 0)
            assert durations
            print(json.dumps({'phase': phase, 'requests': len(results), 'success': len(durations),
                'busy3037': len(results)-len(durations), 'elapsedSeconds': round(elapsed, 3),
                'p50Seconds': round(statistics.median(durations), 4),
                'p95Seconds': round(durations[min(len(durations)-1, int(len(durations)*.95))], 4),
                'maxSeconds': round(max(durations), 4), 'foregroundPeakRssMiB': peak_mib()}), flush=True)

        at = time.perf_counter()
        with ThreadPoolExecutor(max_workers=2) as pool:
            sustained = list(pool.map(measured, range(600)))
        assert all(item['code'] == 0 for item in sustained)
        summarize('steady-2-workers-indexed-and-prepared', sustained, time.perf_counter()-at)
        for phase, direct, waves in [('application-burst-8', False, 5), ('storage-burst-8', True, 3)]:
            at, results = time.perf_counter(), []
            for _ in range(waves):
                barrier = Barrier(8)
                with ThreadPoolExecutor(max_workers=8) as pool:
                    batch = list(pool.map(lambda i: measured(i, barrier, direct), range(8)))
                assert 0 < sum(item['code'] == 0 for item in batch) < 8, batch
                results.extend(batch)
            summarize(phase, results, time.perf_counter()-at)
        at = time.perf_counter()
        with ThreadPoolExecutor(max_workers=2) as pool:
            after = list(pool.map(measured, range(6)))
        assert all(item['code'] == 0 for item in after)
        summarize('after-overload', after, time.perf_counter()-at)
    if os.environ.get('SIGNOZ_TEST_TRACE_LIST_FILTER_STRESS') == '1':
        from trace_list_filter_probe import run_filter_matrix
        run_filter_matrix(provider=provider, space=space, config=config, params=wide_params,
            ready=ready, call=call, run_background=run_background, peak_mib=peak_mib,
            extra=extra, endpoint=endpoint)
    print(json.dumps({'phase': 'foreground-complete', 'foregroundPeakRssMiB': peak_mib(),
                      'measuredPages': len(measurements), 'wideTargetTraces': 42+extra}), flush=True)
