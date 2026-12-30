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

"""Shared authorization metadata stays independent of Python rule evaluation."""

import subprocess
import sys
from pathlib import Path


def test_authorization_metadata_roundtrips_without_loading_either_backend():
    source = r'''
import importlib.abc
import json
import sys
from pathlib import Path

class RejectExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution', 'pypaimon_rust', 'pypaimon.common.predicate_json_parser')):
            raise AssertionError('Authorization metadata loaded ' + fullname)

guard = RejectExecution()
sys.meta_path.insert(0, guard)

from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.read.split_serializer import deserialize_split_v1, serialize_split_v1
from pypaimon.schema.data_types import AtomicType, DataField

frame = Path(sys.argv[1]).read_bytes()
split = deserialize_split_v1(frame, [DataField(0, 'y', AtomicType('INT')), DataField(1, 'm', AtomicType('INT'))],
                             key_fields=[DataField(0, 'k', AtomicType('BIGINT'))])
assert isinstance(split.auth_result, TableQueryAuthResult)
assert split.auth_result.has_restrictions
assert serialize_split_v1(split) == frame

def year_filter(name):
    return json.dumps({
        'kind': 'LEAF', 'function': 'EQUAL', 'literals': [2026],
        'transform': {'name': 'YEAR', 'fieldRef': {'name': name, 'type': 'TIMESTAMP(3)'}},
    })

rule = year_filter('event_time')
mask = json.dumps({'name': 'UPPER', 'inputs': [{'name': 'secret', 'type': 'STRING'}]})
result = TableQueryAuthResult([rule], {'secret': mask})
assert vars(result) == {'filter': [rule], 'column_masking': {'secret': mask}}
assert not any(name.startswith(('pypaimon.execution', 'pypaimon_rust'))
               for name in sys.modules)

sys.meta_path.remove(guard)
from pypaimon.execution.python.read.query_auth_rules import QueryAuthRules

fields = [DataField(0, 'event_time', AtomicType('TIMESTAMP(3)')),
          DataField(1, 'secret', AtomicType('STRING'))]
rules = QueryAuthRules(result)
assert rules.filter_fields == {'event_time'}
rules.validate_against_schema(fields)
rules.validate_readable_without_rename(fields, fields)
rules.validate_read_type(fields, fields)
assert rules.get_extra_fields([fields[1]], fields) == [fields[0]]
assert 'pypaimon.execution.python.read.arrow_predicate' not in sys.modules

try:
    QueryAuthRules(TableQueryAuthResult([year_filter('missing')], None)).validate_against_schema(fields)
except ValueError as error:
    assert "references column 'missing'" in str(error)
else:
    raise AssertionError('A stale date-transform field was accepted')

from datetime import datetime
import pyarrow as pa
from pypaimon.execution.python.read.arrow_predicate import compile_row_filter

batch = pa.RecordBatch.from_pydict({
    'event_time': pa.array([datetime(2026, 1, 2), datetime(2025, 1, 2)], type=pa.timestamp('ms')),
    'secret': ['first', 'second'],
})
assert compile_row_filter(result.filter)(batch).to_pylist() == [True, False]
cast = json.dumps({
    'kind': 'LEAF', 'function': 'EQUAL', 'literals': ['42'],
    'transform': {'name': 'CAST', 'fieldRef': {'name': 'value', 'type': 'INT'}, 'type': 'STRING'},
})
assert compile_row_filter([cast])(
    pa.RecordBatch.from_pydict({'value': [42, 43]})).to_pylist() == [True, False]
like = json.dumps({
    'kind': 'LEAF', 'function': 'LIKE', 'literals': ['a%'],
    'transform': {'name': 'FIELD_REF', 'fieldRef': {'name': 'value', 'type': 'STRING'}},
})
assert compile_row_filter([like])(
    pa.RecordBatch.from_pydict({'value': ['abc', 'xyz']})).to_pylist() == [True, False]
assert "pypaimon.execution.python.read.arrow_predicate" in sys.modules
assert not any(name.startswith(("pypaimon.execution.native", "pypaimon_rust"))
               for name in sys.modules)
'''
    frame = Path(__file__).parent / 'resources' / 'split_v1_query_auth.bin'
    result = subprocess.run([sys.executable, '-c', source, str(frame)], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
