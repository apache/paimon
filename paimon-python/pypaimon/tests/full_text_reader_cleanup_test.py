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

from concurrent.futures import Future
from unittest.mock import Mock, patch

import pytest

from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.globalindex.vector_search_result import DictBasedScoredIndexResult
from pypaimon.execution.python.read.native_full_text_global_index_reader import NativeFullTextGlobalIndexReader
from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
from pypaimon.tests.vector_search_filter_test import _StubTable, _entry, _field


def test_full_text_reader_opens_once_and_can_reopen_after_close():
    io = Mock()
    first, second = Mock(), Mock()
    module = Mock()
    module.FullTextIndexReader.side_effect = [first, second]
    reader = NativeFullTextGlobalIndexReader(io, 'indexes', [GlobalIndexIOMeta('text', 1)])
    with patch.dict('sys.modules', paimon_ftindex=module):
        reader._ensure_loaded()
        reader._ensure_loaded()
        assert reader._native_reader is first
        reader.close()
        reader.close()
        reader._ensure_loaded()
        assert reader._native_reader is second
        reader.close()
    assert module.FullTextIndexReader.call_count == 2
    first.close.assert_called_once_with()
    second.close.assert_called_once_with()
    assert io.new_input_stream.return_value.close.call_count == 2


def test_full_text_close_releases_stream_and_reports_the_first_error():
    io, module = Mock(), Mock()
    native = module.FullTextIndexReader.return_value
    native.close.side_effect = OSError('reader close failed')
    stream = io.new_input_stream.return_value
    stream.close.side_effect = OSError('stream close failed')
    reader = NativeFullTextGlobalIndexReader(io, 'indexes', [GlobalIndexIOMeta('text', 1)])
    with patch.dict('sys.modules', paimon_ftindex=module):
        reader._ensure_loaded()
    with pytest.raises(OSError, match='reader close failed'):
        reader.close()
    reader.close()
    native.close.assert_called_once_with()
    stream.close.assert_called_once_with()


def test_unsupported_scalar_predicates_complete_without_opening_the_index():
    io = Mock()
    reader = NativeFullTextGlobalIndexReader(io, 'indexes', [GlobalIndexIOMeta('text', 1)])
    field = _field(0, 'text', 'STRING')
    for future in (reader.visit_equal(field, 'a'), reader.visit_is_null(field),
                   reader.visit_in(field, ['a']), reader.visit_between(field, min_v='a', max_v='b')):
        assert future.done() and future.result() is None
    io.new_input_stream.assert_not_called()


@pytest.mark.parametrize("mode", ["sync_error", "sync_interrupt", "completed", "pending", "failed"])
def test_full_text_reader_lifetime(mode):
    field = _field(0, "text", "STRING")
    table = _StubTable([field], [])
    entry = _entry(None, 0, "full-text", "index", 10, 19)
    native = Mock()
    future = Future()
    failure = KeyboardInterrupt() if mode == "sync_interrupt" else ValueError("search failed")
    if mode.startswith("sync_"):
        native.visit_full_text_search.side_effect = failure
    else:
        native.visit_full_text_search.return_value = future
        if mode == "completed":
            future.set_result(DictBasedScoredIndexResult({1: 0.5}))

    with patch("pypaimon.execution.python.read.search.full_text_read._create_full_text_reader", return_value=native):
        read = DataEvolutionFullTextRead(table, 1, field, "query")
        if mode.startswith("sync_"):
            with pytest.raises(type(failure)) as exc:
                read._eval(10, 19, [entry.index_file], None)
            assert exc.value is failure
        else:
            result = read._eval(10, 19, [entry.index_file], None)
            if mode != "completed":
                native.close.assert_not_called()
                assert not result.done()
                if mode == "failed":
                    future.set_exception(failure)
                else:
                    future.set_result(DictBasedScoredIndexResult({1: 0.5}))
            if mode == "failed":
                with pytest.raises(ValueError) as exc:
                    result.result()
                assert exc.value is failure
            else:
                assert list(result.result().results()) == [11]
    native.close.assert_called_once_with()
