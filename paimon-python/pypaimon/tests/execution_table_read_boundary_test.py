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

"""Special-table APIs load backends only for operations that need them."""

import subprocess
import sys
import textwrap


def test_importing_and_configuring_special_table_readers_is_lazy():
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent("""
            import sys
            from pypaimon.execution.python.table.format.format_table_read import FormatTableRead
            from pypaimon.execution.python.table.format.format_table_scan import FormatTableScan
            from pypaimon.execution.python.table.object.object_table_read import ObjectTableRead
            from pypaimon.execution.python.table.object.object_table_scan import ObjectTableScan
            from pypaimon.table.system.system_table_read import SystemTableRead
            from pypaimon.table.system.system_table_scan import SystemTableScan

            table = object()
            FormatTableRead(table, projection=['id'], limit=1)
            FormatTableScan(table, partition_filter={'part': 'a'})
            ObjectTableRead(table, projection=['name'], limit=1)
            ObjectTableScan(table)
            SystemTableRead(table, [], predicate=None, limit=1)
            SystemTableScan()
            for module in (
                'format_table_read', 'format_table_scan',
                'object_table_read', 'object_table_scan',
            ):
                assert 'pypaimon.execution.python.read.' + module not in sys.modules, module
            assert 'pypaimon_rust' not in sys.modules
        """)],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr


def test_system_scan_returns_a_single_task_without_rows():
    from pypaimon.table.system.system_table_scan import SystemSplit, SystemTableScan

    split, = SystemTableScan().plan().splits()
    assert isinstance(split, SystemSplit)
    assert split.row_count == 1
    assert split.snapshot is None
    assert split.files == []
