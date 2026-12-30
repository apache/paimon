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

"""Standalone index shard validation in the Python reader."""

import subprocess
import sys
from types import SimpleNamespace

import pytest

from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.execution.python.globalindex.vindex.vindex_vector_global_index_reader import (
    PythonVindexVectorGlobalIndexReader,
)


def test_centroid_files_require_table_level_search():
    files = [GlobalIndexIOMeta("router", 100, b"PAIMCENT" + bytes(20))]
    with pytest.raises(NotImplementedError, match="table-level search with pypaimon-rust"):
        PythonVindexVectorGlobalIndexReader(SimpleNamespace(), '/indexes', files)


@pytest.mark.parametrize('flags', [[], ['-O']])
def test_range_reader_requires_one_index_file_even_with_optimization(flags):
    script = """
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta
from pypaimon.execution.python.globalindex.vindex.vindex_vector_global_index_reader import (
    PythonVindexVectorGlobalIndexReader,
)
for size in (0, 2):
    files = [GlobalIndexIOMeta(str(i), 1) for i in range(size)]
    try:
        PythonVindexVectorGlobalIndexReader(None, '/indexes', files)
    except ValueError:
        continue
    raise AssertionError('invalid shard accepted')
"""
    subprocess.run([sys.executable] + flags + ['-c', script], check=True, timeout=30)
