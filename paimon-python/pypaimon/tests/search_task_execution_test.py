# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Search scheduling preserves backend selection and opaque task ownership."""

from concurrent.futures import CancelledError
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from pypaimon.common.options import CoreOptions
from pypaimon.table.source.search_execution import SearchTaskExecutor
from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl


class InlineExecutor(SearchTaskExecutor):
    def __init__(self):
        self.tasks = []
        self.closed = 0

    def map(self, tasks, ordered=False):
        assert ordered
        self.tasks.extend(tasks)
        try:
            for ordinal, task in enumerate(tasks):
                yield ordinal, task.execute()
        finally:
            self.closed += 1


class MapExecutor(SearchTaskExecutor):
    def __init__(self, map_):
        self._map = map_

    def map(self, tasks, ordered=False):
        return self._map(tasks, ordered)


def test_hybrid_execute_without_scheduler_retains_a_local_instance_override():
    result = object()
    builder = HybridSearchBuilderImpl(None)
    builder.execute_local = Mock(return_value=result)
    assert builder.execute() is result
    builder.execute_local.assert_called_once_with()


def test_search_schedules_opaque_tasks_without_constructing_python_reader():
    def execute_task(payload, shared):
        assert shared == b'shared-context'
        return payload.replace(b'task', b'result')

    table = SimpleNamespace(execute_search_task=execute_task)
    executor = InlineExecutor()
    callback = executor.bind_search(table)
    assert list(callback(b'shared-context', [b'index-task', b'raw-task'])) == [b'index-result', b'raw-result']
    callback.close()
    assert [task.item for task in executor.tasks] == [b'index-task', b'raw-task']
    assert all(task.context is executor.tasks[0].context for task in executor.tasks)
    assert executor.tasks[0].context == (table, b'shared-context')
    assert executor.closed == 1


@pytest.mark.parametrize('values', [[], [(1, b'wrong-order')], [(0, b'ok'), (0, b'duplicate')]])
def test_task_adapter_rejects_missing_or_misordered_results(values):
    executor = MapExecutor(lambda tasks, ordered: iter(values))
    with pytest.raises(ValueError, match='Search task executor'):
        list(executor.bind_search(object())(b'context', [b'one-task']))


def test_scheduler_cancellation_is_not_replaced_by_cleanup_failure_or_python_replay():
    failure = CancelledError('query cancelled')

    class FailedResults:
        def __iter__(self):
            return self

        def __next__(self):
            raise failure

        def close(self):
            raise RuntimeError('cleanup failed')

    executor = MapExecutor(lambda tasks, ordered: FailedResults())
    with pytest.raises(CancelledError) as caught:
        list(executor.bind_search(object())(b'context', [b'task']))
    assert caught.value is failure


def test_closed_scheduler_callback_does_not_accept_additional_work():
    executor = InlineExecutor()
    callback = executor.bind_search(object())
    callback.close()
    with pytest.raises(CancelledError):
        list(callback(b'context', [b'additional-task']))
    callback.close()
    assert executor.tasks == []


def test_sibling_cancellation_during_slow_cleanup_preserves_the_original_worker_error():
    failure = ValueError('worker could not read the pinned index')
    closing, release = Event(), Event()

    class FailedResults:
        def __iter__(self):
            return self

        def __next__(self):
            raise failure

        def close(self):
            closing.set()
            assert release.wait(10)

    def read(executor):
        with ThreadPoolExecutor(max_workers=1) as pool:
            failed = pool.submit(lambda: list(executor(b'context', [b'failed-task'])))
            assert closing.wait(10)
            try:
                # Model the SDK receiving the sibling cancellation first while
                # the actual failure is still closing its pending resources.
                list(executor(b'context', [b'sibling-task']))
            finally:
                release.set()
                with pytest.raises(ValueError) as original:
                    failed.result(timeout=10)
                assert original.value is failure

    callback = MapExecutor(lambda tasks, ordered: FailedResults()).bind_search(object())
    with pytest.raises(CancelledError):
        read(callback)
    with pytest.raises(ValueError) as caught:
        callback.close()
    assert caught.value is failure


def test_closing_callback_iterator_does_not_replace_a_core_error_with_generator_exit():
    callback = MapExecutor(lambda tasks, ordered: iter([(0, b'result')])).bind_search(object())
    results = callback(b'context', [b'task'])
    assert next(results) == b'result'
    results.close()
    callback.close()


def test_closing_callback_after_a_core_error_does_not_promote_a_cleanup_failure():
    class FailedCleanup:
        def __iter__(self):
            return iter([(0, b'result')])

        def close(self):
            raise RuntimeError('worker cleanup failed')

    callback = MapExecutor(lambda tasks, ordered: FailedCleanup()).bind_search(object())
    results = callback(b'context', [b'task'])
    assert next(results) == b'result'
    results.close()
    callback.close()


@pytest.mark.parametrize('columns,expected', [
    (['title'], []), (['body'], [1]), (['title', 'body'], [1]),
])
def test_scheduled_full_text_read_keeps_each_source_column(columns, expected):
    from pypaimon.common.options.core_options import CoreOptions
    from pypaimon.common.options.options import Options
    from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
    from pypaimon.globalindex.global_index_reader import _completed_future
    from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
    from pypaimon.execution.python.read.search.full_text_search_split import IndexFullTextSearchSplit
    from pypaimon.execution.python.read.search.search_types import FullTextScanPlan
    from pypaimon.tests.vector_search_filter_test import _StubTable, _entry, _field, match_query

    fields = [_field(0, 'title', 'STRING'), _field(1, 'body', 'STRING')]
    entries = [_entry(None, field.id, 'full-text', field.name, 0, 1) for field in fields]
    table = _StubTable(fields, entries)
    table.options = CoreOptions(Options({'data-evolution.enabled': 'true'}))
    files_by_column = {field.name: entry.index_file for field, entry in zip(fields, entries)}
    splits = [IndexFullTextSearchSplit(column, 0, 1, [files_by_column[column]]) for column in columns]
    query = match_query('needle')
    read = DataEvolutionFullTextRead(table, 1, fields[1], query)
    executor = InlineExecutor()

    class IndexReader:
        def __init__(self, name):
            self.name = name

        def visit_full_text_search(self, search):
            assert search.field_name == 'body' and search.query == query
            return _completed_future(DictBasedScoredIndexResult(
                {0: 0.9} if self.name == 'title' else {1: 0.7}))

        def close(self):
            pass

    with patch('pypaimon.execution.python.read.search.full_text_read._create_full_text_reader',
               side_effect=lambda kind, io, path, metas, bound: IndexReader(metas[0].file_name)):
        plan = FullTextScanPlan(splits)
        local = read.read_plan(plan)
        scheduled = read.read_plan(plan, executor=executor)
    assert list(local.results()) == list(scheduled.results()) == expected
    assert [task.item.column_name for task in executor.tasks] == (['body'] if expected else [])


@pytest.mark.parametrize('family', ['single', 'batch', 'full-text'])
@pytest.mark.parametrize('failure_type', [None, ValueError, CancelledError, KeyboardInterrupt])
def test_python_scheduled_read_preserves_primary_and_surfaces_cleanup_errors(family, failure_type):
    from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
    from pypaimon.execution.python.read.search.vector_search_read import (
        BatchVectorSearchReadImpl, DataEvolutionVectorRead,
    )
    from pypaimon.execution.python.read.search.full_text_search_split import IndexFullTextSearchSplit
    from pypaimon.execution.python.read.search.search_types import FullTextScanPlan, VectorSearchScanPlan
    from pypaimon.execution.python.read.search.vector_search_split import IndexVectorSearchSplit

    table = SimpleNamespace(options=CoreOptions.from_dict({'data-evolution.enabled': 'true'}))
    table.copy = lambda options: table
    column = SimpleNamespace(name='value')
    index = SimpleNamespace(index_type='full-text' if family == 'full-text' else 'ivf-flat')
    if family == 'full-text':
        reader = DataEvolutionFullTextRead(table, 1, column, 'needle')
        plan = FullTextScanPlan([IndexFullTextSearchSplit('value', 0, 1, [index])])
        execute = reader.read_plan
        result = {1: 0.5}
    else:
        reader = (BatchVectorSearchReadImpl(table, 1, column, [[1.]]) if family == 'batch'
                  else DataEvolutionVectorRead(table, 1, column, [1.]))
        plan = VectorSearchScanPlan([IndexVectorSearchSplit(0, 1, [index])])
        execute = reader.read_batch_plan if family == 'batch' else reader.read_plan
        result = (None, [{1: 0.5}] if family == 'batch' else {1: 0.5})

    primary = None if failure_type is None else failure_type('worker failed')
    cleanup = RuntimeError('scheduler cleanup failed')

    class Results:
        def __init__(self):
            self.returned = False
            self.closed = 0

        def __iter__(self):
            return self

        def __next__(self):
            if primary is not None:
                raise primary
            if self.returned:
                raise StopIteration
            self.returned = True
            return 0, result

        def close(self):
            self.closed += 1
            raise cleanup

    results = Results()
    with pytest.raises(BaseException) as caught:
        execute(plan, executor=MapExecutor(lambda tasks, ordered: results))
    assert caught.value is (cleanup if primary is None else primary)
    assert results.closed == 1
