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

"""Streaming builders do not load an execution backend on import."""

import subprocess
import sys
import textwrap


def test_stream_builder_import_does_not_load_either_backend():
    source = """
        import importlib.abc
        import importlib.util
        import sys

        class RejectBackends(importlib.abc.MetaPathFinder):
            def find_spec(self, fullname, path=None, target=None):
                if fullname.startswith(('pypaimon.execution.python', 'pypaimon.execution.native')):
                    raise AssertionError('Unexpected backend import: ' + fullname)

        sys.meta_path.insert(0, RejectBackends())
        from pypaimon.read.stream_read_builder import StreamReadBuilder
        assert callable(StreamReadBuilder.new_streaming_scan)
        assert importlib.util.find_spec('pypaimon.read.streaming_table_scan') is None
    """
    result = subprocess.run([sys.executable, '-c', textwrap.dedent(source)],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
