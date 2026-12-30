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

"""The catalog selects one execution backend for each table and its copies."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pypaimon.execution.python.read.plan import Plan
from pypaimon.write.row_id_plan import capture_row_id_plan


@pytest.mark.execution_defaults
@pytest.mark.parametrize("enabled", [True, False])
def test_enabled_selects_the_table_and_all_operations(tmp_path, enabled):
    import pyarrow as pa
    from pypaimon import CatalogFactory, Schema, Table
    from pypaimon.execution.native.catalog.rust_catalog import RustCatalog
    from pypaimon.execution.native.rust_table import RustTable

    if enabled:
        pytest.importorskip("pypaimon_rust.datafusion")
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), "native.enabled": enabled})
    assert isinstance(catalog, RustCatalog) == enabled
    catalog.create_database("default", True)
    catalog.create_table("default.t", Schema.from_pyarrow_schema(pa.schema([("id", pa.int64())])), False)
    original = catalog.get_table("default.t")
    tables = [original, original.copy({"read.batch-size": "32"}),
              Table.from_path(original.location(), {"native.enabled": enabled})]
    assert isinstance(original.copy({"native.enabled": not enabled}), RustTable) == enabled
    if enabled:
        tables.append(catalog.catalog_loader().load().get_table("default.t"))
    for table in tables:
        assert isinstance(table, RustTable) == enabled
        assert "native.enabled" not in table.options()
        if not enabled:
            from pypaimon.execution.native.table import _native_table
            with pytest.raises(TypeError, match="RustTable"):
                _native_table(table)


@pytest.mark.execution_defaults
def test_python_write_preference_keeps_row_id_routing_in_python():
    from pypaimon.execution.python.write.row_id_plan import PythonRowIdPlan

    from pypaimon.execution.python.write import builder
    table = SimpleNamespace(_write=builder, resolve_snapshot=lambda: SimpleNamespace(id=7))
    table.copy_with_snapshot = lambda snapshot: table
    with patch('pypaimon.execution.native.write.builder.create_row_id_plan',
               side_effect=AssertionError('Python write preference selected Native row-ID routing')):
        captured = capture_row_id_plan(table, Plan([], 7))
    assert isinstance(captured._execution, PythonRowIdPlan)
    assert not captured.groups


@pytest.mark.execution_defaults
@pytest.mark.parametrize('native_target', [True, False])
def test_table_bound_operations_reject_mixed_backends(tmp_path, native_target):
    import pyarrow as pa
    from pypaimon import CatalogFactory, Schema
    from pypaimon.table.data_evolution_merge_into import merge_into
    from pypaimon.write.table_delete import create_row_id_delete_execution

    pytest.importorskip('pypaimon_rust.datafusion')
    native = CatalogFactory.create({'warehouse': str(tmp_path)})
    python = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    native.create_database('default', True)
    native.create_table('default.t', Schema.from_pyarrow_schema(
        pa.schema([('id', pa.int64())]),
        options={'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'}), False)
    target, source = (native.get_table('default.t'), python.get_table('default.t'))
    if not native_target:
        target, source = source, target
    with pytest.raises(ValueError, match='same execution backend'):
        merge_into(target, source, on='id', commit_user='test')
    captured = capture_row_id_plan(source)
    with pytest.raises(ValueError, match='same execution backend'):
        create_row_id_delete_execution(target, captured)
