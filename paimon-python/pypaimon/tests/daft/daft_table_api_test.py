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


"""Daft must use the catalog table's own split and commit implementations."""

import pickle

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.daft.daft_paimon import _read_table, _source_for_table, _write_table

daft = pytest.importorskip("daft")


@pytest.fixture
def rest():
    from pypaimon.tests.rest.rest_base_test import RESTBaseTest
    fixture = RESTBaseTest()
    fixture.setUp()
    try:
        yield fixture.rest_catalog, fixture.options
    finally:
        fixture.tearDown()


def test_format_table_commit_and_read(rest):
    catalog, options = rest
    name = "default.events_format"
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int32())]),
        options={"type": "format-table", "file.format": "parquet", "target-file-row-num": "1"})
    catalog.create_table(name, schema, False)
    table = catalog.get_table(name)
    summary = _write_table(daft.from_pydict({"id": [1, 2]}), table).to_pydict()
    assert summary["rows"] == [1, 1]
    assert all(size > 0 for size in summary["file_size"])
    assert len(set(summary["file_name"])) == 2
    assert sorted(_read_table(table, options).to_pydict()["id"]) == [1, 2]

    replacement = daft.from_pydict({"id": [3, 4, 5, 6]}).into_partitions(2)
    summary = _write_table(replacement, table, mode="overwrite").to_pydict()
    assert sum(summary["rows"]) == 4
    assert set(summary["operation"]) == {"OVERWRITE"}
    assert sorted(_read_table(table, options).to_pydict()["id"]) == [3, 4, 5, 6]


def test_system_table_restores_full_identifier_and_reader(tmp_path):
    from pypaimon import CatalogFactory

    options = {"warehouse": str(tmp_path)}
    catalog = CatalogFactory.create(options)
    catalog.create_database("db", False)
    catalog.create_table("db.events", Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int32())]), options={"read.parallelism": "2"}), False)
    table = catalog.get_table("db.events$options")
    source = pickle.loads(pickle.dumps(_source_for_table(table, options)))
    assert source._table.full_name() == table.full_name()
    data = source.read().select("key").to_pydict()
    assert "read.parallelism" in data["key"]

    base = catalog.get_table("db.events")
    for value in (1, 2):
        _write_table(daft.from_pydict({"id": [value]}), base)
    files = catalog.get_table("db.events$files").copy({"scan.snapshot-id": "1"})
    historical = pickle.loads(pickle.dumps(_source_for_table(files, options)))
    assert historical.read().select("record_count").to_pydict() == {"record_count": [1]}


def test_object_table_uses_own_reader(rest):
    catalog, options = rest
    catalog.create_table("default.objects", Schema(options={"type": "object-table"}), False)
    table = catalog.get_table("default.objects")
    table.file_io.check_or_mkdirs(table.location())
    with table.file_io.new_output_stream(table.location() + "/sample") as out:
        out.write(b"abc")
    data = _read_table(table, options).where(daft.col("name") == "sample")
    assert data.select("length").limit(1).to_pydict() == {"length": [3]}
