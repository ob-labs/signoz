"""Deterministic filter correctness and latency probe for the real SQL fixture.

The baseline comparison loads only the old Python read-model adapter. Both
adapters use the current storage service; this is not an old-deployment test.
"""
from collections import Counter
from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path
import statistics
import subprocess
import time
from types import ModuleType
from unittest.mock import patch


def _cases(extra):
    def case(name, mode, changes, predicate, order=None, cold_sources='zero', source_reason=None):
        selected = [i for i in range(extra) if predicate(i)]
        selected.sort(key=order or (lambda i: i), reverse=True)
        return {'name': name, 'mode': mode, 'changes': changes, 'indices': selected,
                'cold_sources': cold_sources, 'source_reason': source_reason}

    def condition(field, op, value):
        return {'field': field, 'op': op, 'value': value}

    return [
        case('environment-staging', 'read_model', {'env': 'staging'}, lambda i: i % 2 == 1),
        case('username-1', 'read_model', {'username': 'wide-user-1'}, lambda i: i % 4 == 1),
        case('tags-odd-and-scene-batch', 'read_model',
             {'tags': ['cohort-odd'], 'scene': 'batch'}, lambda i: i % 2 == 1),
        case('error-duration-desc', 'read_model', {'filters': [
            condition('status_code', '=', 2), condition('duration_ms', '>=', 2000)],
            'orderBy': 'duration_ms.desc'}, lambda i: i % 5 == 0 and i % 3 != 0,
            lambda i: (1000 * (1 + i % 3), i)),
        case('token-minimum-100-desc', 'read_model', {'username': 'wide-user-1',
            'filters': [condition('total_tokens', '>=', 100)], 'orderBy': 'total_tokens.desc'},
            lambda i: i % 4 == 1 and 12 + 10 * (i % 10) >= 100,
            lambda i: (12 + 10 * (i % 10), i)),
        case('indexed-conjunction', 'read_model', {'env': 'staging', 'username': 'wide-user-1',
            'tags': ['cohort-odd'], 'scene': 'batch', 'filters': [
                condition('status_code', '=', 1), condition('duration_ms', '>=', 2000)]},
            lambda i: i % 4 == 1 and i % 5 != 0 and i % 3 != 0),
        # NativeTracePage sends typed filters for these visible dimensions,
        # not the equivalent env/username shortcut parameters above.
        case('ui-env-user-filters', 'read_model', {'filters': [
            condition('environment', '=', 'staging'), condition('userId', '=', 'wide-user-1')]},
            lambda i: i % 4 == 1),
        case('ui-visible-combination', 'read_model', {'tags': ['cohort-odd'], 'filters': [
            condition('environment', '=', 'staging'), condition('userId', '=', 'wide-user-1'),
            condition('status_code', '=', 1), condition('duration_ms', '>=', 2000),
            condition('span_count', '>=', 1), condition('total_tokens', '>=', 100)]},
            lambda i: i % 4 == 1 and i % 5 != 0 and i % 3 != 0 and 12 + 10 * (i % 10) >= 100),
        # Restored scene equality has the same all-observation index as the shortcut.
        case('restored-scene-filter', 'read_model', {'tags': ['cohort-odd'], 'filters': [
            condition('resource.attributes.ant.agent.scene', '=', 'batch')]}, lambda i: i % 2 == 1),
        case('restored-scene-full-combination', 'read_model', {'tags': ['cohort-odd'], 'filters': [
            condition('environment', '=', 'staging'), condition('userId', '=', 'wide-user-1'),
            condition('resource.attributes.ant.agent.scene', '=', 'batch'),
            condition('status_code', '=', 1), condition('duration_ms', '>=', 2000),
            condition('span_count', '>=', 1), condition('total_tokens', '>=', 100)]},
            lambda i: i % 4 == 1 and i % 5 != 0 and i % 3 != 0 and 12 + 10 * (i % 10) >= 100),
        # Public lower bounds below 100 are rejected before storage. An upper
        # bound exercises valid low-Token predicates outside the indexed path.
        case('low-token-upper-bound-50', 'prepared_summary', {'username': 'wide-user-2',
            'filters': [condition('total_tokens', '<', 50)]},
            lambda i: i % 4 == 2 and 12 + 10 * (i % 10) < 50),
        case('name-like', 'prepared_summary', {'username': 'wide-user-2',
            'filters': [condition('name', 'LIKE', '%fixture%')]}, lambda i: i % 4 == 2),
        case('input-token-minimum-50', 'prepared_summary', {'username': 'wide-user-2',
            'filters': [condition('input_tokens', '>=', 50)]},
            lambda i: i % 4 == 2 and 10 * (1 + i % 10) >= 50),
        case('output-token-minimum-2', 'prepared_summary', {'username': 'wide-user-1',
            'filters': [condition('output_tokens', '>=', 2)]}, lambda i: i % 4 == 1),
        case('name-like-result-no-hit', 'prepared_summary', {'username': 'wide-user-2',
            'filters': [condition('name', 'LIKE', '%result%')]}, lambda i: False),
        case('trace-id-keyword-name-order', 'prepared_summary',
             {'searchType': 'traceId', 'keyword': format(1000 + 42, '032x'), 'orderBy': 'name.asc'},
             lambda i: i == 42),
        case('input-tail-group-1', 'prepared_summary',
             {'searchType': 'input', 'keyword': 'WIDE_NEEDLE_GROUP_1'}, lambda i: i % 7 == 1,
             cold_sources='positive'),
        case('output-special', 'prepared_summary',
             {'searchType': 'output', 'keyword': 'wide-output-special'}, lambda i: i % 11 == 0,
             cold_sources='positive'),
        case('any-observation-model-1', 'prepared_summary', {'filters': [
            condition('attributes.gen_ai.request.model', '=', 'wide-model-1')]}, lambda i: i % 3 == 1,
             cold_sources='positive'),
        case('content-no-hit', 'prepared_summary',
             {'searchType': 'input', 'keyword': 'WIDE_NEEDLE_NEVER_MATCH'}, lambda i: False,
             cold_sources='positive'),
    ]


def _facets(indices):
    values = {
        'env': lambda i: ('prod', 'staging')[i % 2],
        'scene': lambda i: ('chat', 'batch')[i % 2],
        'username': lambda i: f'wide-user-{i % 4}',
        'tags': lambda i: ('cohort-even', 'cohort-odd')[i % 2],
    }
    return {key: [{'value': value, 'count': count} for value, count in
                  sorted(Counter(select(i) for i in indices).items())]
            for key, select in values.items()}


def _check(result, query, case, extra):
    indices = case['indices']
    limit, page = query['limit'], query.get('page', 1)
    expected = indices[(page - 1) * limit:page * limit]
    assert [row['trace_id'] for row in result['data']] == [format(1000 + i, '032x') for i in expected], case['name']
    meta = result['meta']
    assert meta['complete'] is True and meta['queryMode'] == case['mode'], (case['name'], meta)
    assert meta['totalItems'] == len(indices), (case['name'], meta)
    assert meta['totalPages'] == math.ceil(len(indices) / limit), (case['name'], meta)
    assert meta['page'] == page and meta['limit'] == limit, (case['name'], meta)
    assert meta['windowTotalItems'] == 42 + extra, (case['name'], meta)
    assert result['facets'] == _facets(indices), (case['name'], result['facets'], _facets(indices))
    forbidden = {'spans', 'payload', 'attributes.gen_ai.input.messages', 'attributes.gen_ai.output.messages',
                 'attributes.gen_ai.tool.call.arguments', 'attributes.gen_ai.tool.call.result'}
    for row in result['data']:
        assert not forbidden.intersection(row), (case['name'], set(row))
        preview = row['ioPreview']
        assert preview['complete'] is True
        assert all(preview[key] is None or len(preview[key]) <= 1024 for key in ('input', 'output'))


def _stats(samples):
    durations = sorted(sample['seconds'] for sample in samples)
    return {'requests': len(samples), 'p50Seconds': round(statistics.median(durations), 6),
            'p95Seconds': round(durations[math.ceil(len(durations) * .95) - 1], 6),
            'maxSeconds': round(durations[-1], 6),
            'upstreamMaxBytes': max(sample['readBytes'] for sample in samples),
            'responseMaxBytes': max(sample['responseBytes'] for sample in samples)}


def _counts(endpoint):
    import requests
    response = requests.get(endpoint + '/__fixture__/request-counts', timeout=30)
    response.raise_for_status()
    result = response.json()
    assert isinstance(result, dict) and all(isinstance(result.get(role), dict) for role in ('foreground', 'worker')), result
    return result


def _delta(after, before):
    return {role: {path: count - before[role].get(path, 0) for path, count in after[role].items()
                   if count != before[role].get(path, 0)} for role in ('foreground', 'worker')}


def _source_calls(counts, role='worker'):
    return sum(count for path, count in counts[role].items()
               if path.rsplit('/', 1)[-1] in {'snapshot', 'source-page', 'batch-snapshot'})


def _assert_foreground_summary_only(counts):
    allowed = {'/api/v1/ai-vision/traces/read-model/' + suffix
               for suffix in ('page', 'list-prepare', 'list-page')}
    assert all(count >= 0 and path in allowed for path, count in counts['foreground'].items()), counts


def _without_elapsed(value):
    if isinstance(value, dict):
        return {key: _without_elapsed(item) for key, item in value.items() if key != 'elapsedMs'}
    if isinstance(value, list):
        return [_without_elapsed(item) for item in value]
    return value


def run_filter_matrix(*, provider, space, config, params, ready, call, run_background, peak_mib, extra, endpoint):
    from apps.core.trace_query.memory_budget import _current, query_memory_scope
    from apps.core.trace_query.signoz import read_model
    from apps.core.trace_query.types import TraceListQuery, TraceQueryServiceError

    assert extra == 2100, 'The filter fixture formulas require 2100 additional Traces'
    baseline_sha = '9be8608de4fa2a76814ae6a5aa4402926c0548ad'
    source_path = 'ai-vision/aivision-py-be/apps/core/trace_query/signoz/read_model.py'
    source = subprocess.run(['git', 'show', baseline_sha + ':' + source_path], cwd=Path.cwd(),
                            check=True, capture_output=True, text=True).stdout
    baseline = ModuleType('apps.core.trace_query.signoz._filter_baseline_9be8608')
    baseline.__package__ = 'apps.core.trace_query.signoz'
    baseline.__file__ = '<git:' + baseline_sha + ':' + source_path + '>'
    exec(compile(source, baseline.__file__, 'exec'), baseline.__dict__)
    assert baseline.projection_context([]) == read_model.projection_context([])
    print(json.dumps({'phase': 'filter-matrix-contract', 'extraTraces': extra,
        'baselineAdapterCommit': baseline_sha, 'baselineAdapterSha256': hashlib.sha256(source.encode()).hexdigest(),
        'comparisonScope': 'Python read-model adapter only; both use the current SigNoz service, not an old deployment',
        'fields': params['fields'], 'adapterPairsPerIndexedCase': 100, 'publicRequestsPerPageVariant': 30}), flush=True)

    def measure(operation):
        with query_memory_scope():
            at = time.perf_counter()
            error = None
            try:
                result = operation()
            except TraceQueryServiceError as exc:
                error, result = exc, None
            elapsed = time.perf_counter() - at
            read_bytes = _current.get().bytes_read
        return result, {'seconds': elapsed, 'readBytes': read_bytes,
                        'responseBytes': len(json.dumps(result, ensure_ascii=False).encode()) if result is not None else 0,
                        'code': error.code if error else 0}, error

    for case in _cases(extra):
        query = {**deepcopy(params), 'page': 1, 'limit': 20, **case['changes']}
        before = _counts(endpoint)
        result, first, error = measure(lambda: call(query))
        assert first['code'] == (3039 if case['mode'] == 'prepared_summary' else 0), (case['name'], first, error)
        preparation_seconds = 0.0
        if error:
            at = time.perf_counter()
            run_background()
            result = ready(query)
            preparation_seconds = time.perf_counter() - at
        _check(result, query, case, extra)
        after_ready = _counts(endpoint)
        cold_delta = _delta(after_ready, before)
        _assert_foreground_summary_only(cold_delta)
        print(json.dumps({'phase': 'filter-cold', 'filter': case['name'], 'mode': case['mode'],
            'count': len(case['indices']), 'firstRequestSeconds': round(first['seconds'], 6),
            'firstCode': first['code'], 'firstUpstreamBytes': first['readBytes'],
            'preparationCompletionSeconds': round(preparation_seconds, 6),
            'workerSourceCalls': _source_calls(cold_delta), 'coldSourceExpectation': case['cold_sources'],
            'coldSourceReason': case['source_reason'],
            'requestDeltas': cold_delta,
            'foregroundPeakRssMiB': peak_mib()}), flush=True)
        if case['cold_sources'] == 'zero':
            assert _source_calls(cold_delta) == 0, ('metadata-only preparation read raw source', case['name'], cold_delta)
        elif case['cold_sources'] == 'positive':
            # Jumbo IO, missing model values and multi-span model predicates need verification.
            assert 0 < _source_calls(cold_delta) < 100, (case['name'], cold_delta)
        if error:
            publications = cold_delta['worker']['/api/v1/ai-vision/traces/read-model/list-publish']
            assert publications == math.ceil((extra + 43) / 25), (case['name'], cold_delta)

        # The baseline adapter declines typed scenes. Keep the original eight pairs.
        if case['mode'] == 'read_model' and not case['name'].startswith('restored-scene-'):
            typed_query = TraceListQuery(space, None, query)
            client, actual_config = provider._context(typed_query)
            assert actual_config == config

            def adapter(which, capture=False):
                operation = (lambda: baseline.query_read_model(provider, typed_query)) if which == 'baseline' else (
                    lambda: read_model.query_read_model(provider, typed_query, bounded_summary=True))
                captured = []
                get = client.get
                def observed_get(path, **kwargs):
                    captured.append((path, deepcopy(kwargs)))
                    return get(path, **kwargs)
                if capture:
                    with patch.object(client, 'get', side_effect=observed_get):
                        value, sample, error = measure(operation)
                else:
                    value, sample, error = measure(operation)
                assert error is None, (case['name'], which, error)
                page, diagnostic = value
                assert page is not None and diagnostic['state'] == 'ready', (case['name'], which, diagnostic)
                _check(page, query, case, extra)
                # The adapter returns (page, diagnostics), not the public body.
                sample['responseBytes'] = len(json.dumps(page, ensure_ascii=False).encode())
                return page, sample, captured

            for warmup in range(3):
                old, _, old_wire = adapter('baseline', capture=warmup == 0)
                new, _, new_wire = adapter('current', capture=warmup == 0)
                assert _without_elapsed(old) == _without_elapsed(new), case['name']
                if warmup == 0:
                    assert old_wire == new_wire and len(old_wire) == 1, (old_wire, new_wire)
                    assert old_wire[0][0].endswith('/read-model/page')
                    assert old_wire[0][1]['params']['metadata_only'] == 'true'
            samples = {'baseline': [], 'current': []}
            paired_deltas = []
            for pair in range(100):
                pages = {}
                for which in (('baseline', 'current') if pair % 2 == 0 else ('current', 'baseline')):
                    pages[which], sample, _ = adapter(which)
                    samples[which].append(sample)
                assert _without_elapsed(pages['baseline']) == _without_elapsed(pages['current']), case['name']
                paired_deltas.append(samples['current'][-1]['seconds'] - samples['baseline'][-1]['seconds'])
            old_stats, new_stats = _stats(samples['baseline']), _stats(samples['current'])
            print(json.dumps({'phase': 'filter-adapter-comparison', 'filter': case['name'], 'mode': case['mode'],
                'count': len(case['indices']), 'baseline': old_stats, 'current': new_stats,
                'p50DeltaSeconds': round(new_stats['p50Seconds'] - old_stats['p50Seconds'], 6),
                'p95DeltaSeconds': round(new_stats['p95Seconds'] - old_stats['p95Seconds'], 6),
                'medianPairedDeltaSeconds': round(statistics.median(paired_deltas), 6),
                'p95Ratio': round(new_stats['p95Seconds'] / old_stats['p95Seconds'], 4)}), flush=True)

        for limit in (5, 20):
            for page in (1, 2):
                paged = {**query, 'page': page, 'limit': limit}
                for _ in range(3):
                    _check(call(paged), paged, case, extra)
                samples, controls = [], []
                compare = limit == 20 and page == 1

                def unfiltered():
                    value, sample, error = measure(lambda: call(params))
                    assert error is None and value['meta']['queryMode'] == 'read_model'
                    assert value['meta']['totalItems'] == 42 + extra and len(value['data']) == 20
                    controls.append(sample)

                for pair in range(30):
                    if compare and pair % 2 == 0:
                        unfiltered()
                    value, sample, error = measure(lambda: call(paged))
                    assert error is None, (case['name'], error)
                    _check(value, paged, case, extra)
                    samples.append(sample)
                    if compare and pair % 2:
                        unfiltered()
                if compare:
                    deltas = [s['seconds'] - c['seconds'] for s, c in zip(samples, controls)]
                    print(json.dumps({'phase': 'filter-control', 'filter': case['name'],
                        'unfiltered': _stats(controls), 'filtered': _stats(samples),
                        'medianPairedDeltaSeconds': round(statistics.median(deltas), 6)}), flush=True)
                print(json.dumps({'phase': 'filter-public-page', 'filter': case['name'], 'mode': case['mode'],
                    'count': len(case['indices']), 'page': page, 'limit': limit, **_stats(samples),
                    'foregroundPeakRssMiB': peak_mib()}), flush=True)
        warm_delta = _delta(_counts(endpoint), after_ready)
        _assert_foreground_summary_only(warm_delta)
        assert _source_calls(warm_delta) == 0, (case['name'], warm_delta)
        assert not warm_delta['worker'], (case['name'], warm_delta)
        print(json.dumps({'phase': 'filter-warm-source-proof', 'filter': case['name'],
            'mode': case['mode'], 'workerSourceCalls': 0, 'requestDeltas': warm_delta}), flush=True)

    # Run one distinct cold keyword conjunction through the production scheduler.
    managed = {'name': 'managed-io-conjunction', 'mode': 'prepared_summary',
               'indices': [i for i in reversed(range(extra)) if i % 7 == 1 and i % 11 == 0]}
    query = {**params, 'page': 1, 'limit': 20, 'searchType': 'output',
             'keyword': 'wide-output-special', 'input_keyword': 'WIDE_NEEDLE_GROUP_1'}
    before = _counts(endpoint)
    at = time.perf_counter()
    _, first, _ = measure(lambda: call(query))
    assert first['code'] == 3039, first
    run_background('managed')
    _check(call(query), query, managed, extra)
    delta = _delta(_counts(endpoint), before)
    _assert_foreground_summary_only(delta)
    assert 0 < _source_calls(delta) < 100, delta
    print(json.dumps({'phase': 'managed-first-page', 'seconds': round(time.perf_counter()-at, 4),
        'matches': len(managed['indices']), 'requestDeltas': delta}), flush=True)
