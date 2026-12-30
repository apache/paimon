# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import os
import sys
from functools import wraps
from pathlib import Path

import pytest


_EXECUTION_ENV = "PYPAIMON_TEST_EXECUTION"
_counts = {}


@pytest.fixture
def rest_catalog(tmp_path):
    """Run client operations against the REST server using this session's catalog."""
    from pypaimon import CatalogFactory
    from pypaimon.execution.python.rest.api_response import ConfigResponse
    from pypaimon.execution.python.rest.auth import BearTokenAuthProvider
    from pypaimon.tests.rest.rest_server import RESTCatalogServer

    server = RESTCatalogServer(str(tmp_path), BearTokenAuthProvider('test-token'),
                               ConfigResponse(defaults={'prefix': 'native-test'}), 'warehouse')
    server.start()
    try:
        catalog = CatalogFactory.create({
            'metastore': 'rest', 'uri': server.get_url(), 'warehouse': 'warehouse',
            'token.provider': 'bear', 'token': 'test-token', 'data-token.enabled': 'false'})
        catalog.create_database('default', True)
        yield catalog, server
    finally:
        server.shutdown()


@pytest.fixture
def rest_client(rest_catalog):
    return rest_catalog[0]


def pytest_configure(config):
    config.addinivalue_line("markers", "python_only: exercise Python implementation details")
    config.addinivalue_line("markers", "execution_defaults: exercise product defaults without CI overrides")
    execution = os.environ.get(_EXECUTION_ENV)
    if execution not in (None, "native", "python"):
        raise pytest.UsageError("PYPAIMON_TEST_EXECUTION must be native or python")
    if execution == "native" and "PYPAIMON_CI_SHARD" in os.environ:
        _track_operations()


def _track(cls, method, operation, exercised):
    original = getattr(cls, method)

    @wraps(original)
    def tracked(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        if exercised(self, result, *args, **kwargs):
            _counts[operation] = _counts.get(operation, 0) + 1
        return result

    setattr(cls, method, tracked)


def _track_operations():
    """Observe successful operations without changing the selected backend."""
    from pypaimon.execution.native.read.plan import NativeTableScan
    from pypaimon.execution.native.read.streaming_table_scan import StreamTableScan
    from pypaimon.execution.native.read.table_read import NativeTableRead
    from pypaimon.execution.native.write.native_merge_into import NativeTableMergeInto
    from pypaimon.execution.native.write.native_update import (
        NativePredicateTableUpdate, NativeTableUpdateByRowId,
        NativeTableUpsert, NativeShardTableUpdator,
    )
    from pypaimon.execution.native.write.native_write import NativeTableWrite
    from pypaimon.execution.native.write import builder
    from pypaimon.write.table_update import BatchTableUpdate, StreamTableUpdate

    def prepared(owner, result, *args, **kwargs):
        return result is not None

    def read(owner, result, splits, *args, **kwargs):
        return result is not None and splits

    def written(owner, result, data, *args, **kwargs):
        return owner._native_writer is not None and data.num_rows

    def native_row_update(owner, messages, *args, **kwargs):
        return messages and owner.table._write is builder

    def updated(owner, messages, *args, **kwargs):
        return messages

    _track(NativeTableScan, '_plan', 'plan', prepared)
    _track(StreamTableScan, 'plan', 'plan', prepared)
    _track(NativeTableRead, 'read_batches', 'read', read)
    _track(NativeTableWrite, 'write_arrow_batch', 'write', written)
    _track(builder, 'prepare_commit', 'commit', prepared)
    for cls in (BatchTableUpdate, StreamTableUpdate):
        _track(cls, 'update_by_arrow_with_row_id', 'update.row_id', native_row_update)
    _track(BatchTableUpdate, 'update_by_arrow_batches_with_row_id', 'update.grouped', native_row_update)
    _track(NativePredicateTableUpdate, 'update', 'update.predicate', updated)
    _track(NativeTableUpsert, 'upsert', 'update.upsert', updated)
    _track(NativeTableUpdateByRowId, 'update_columns', 'update.incremental', updated)
    _track(NativeTableMergeInto, 'prepare_commit', 'update.merge', updated)
    _track(NativeShardTableUpdator, 'prepare_commit', 'update.shard', updated)


@pytest.hookimpl(hookwrapper=True)
def pytest_collection_modifyitems(config, items):
    # Shard the same set of test cases pytest would run after marker selection.
    yield
    shard = os.environ.get("PYPAIMON_CI_SHARD")
    if shard is not None:
        from dev.ci_shards import select_shard

        version = "{}.{}".format(*sys.version_info[:2])
        selected, deselected, report = select_shard(items, os.environ[_EXECUTION_ENV], version, int(shard))
        config.paimon_shard_report = report
        items[:] = selected
        config.hook.pytest_deselected(items=deselected)


def _catalog_default(execution):
    from pypaimon.common.options.config_options import ConfigOptions
    return ConfigOptions.key("native.enabled").boolean_type().default_value(execution == "native")


@pytest.fixture(scope="session", autouse=True)
def catalog_execution_default():
    # unittest.setUpClass can open a catalog before function fixtures run.
    from pypaimon.common.options.config import CatalogOptions
    default = CatalogOptions.NATIVE_ENABLED
    execution = os.environ.get(_EXECUTION_ENV)
    if execution:
        CatalogOptions.NATIVE_ENABLED = _catalog_default(execution)
    try:
        yield default
    finally:
        CatalogOptions.NATIVE_ENABLED = default


@pytest.fixture(autouse=True)
def catalog_for_test(request, monkeypatch, catalog_execution_default):
    from pypaimon.common.options.config import CatalogOptions
    for marker in request.node.iter_markers():
        if marker.name == "python_only":
            monkeypatch.setattr(CatalogOptions, "NATIVE_ENABLED", _catalog_default("python"))
            break
        if marker.name == "execution_defaults":
            monkeypatch.setattr(CatalogOptions, "NATIVE_ENABLED", catalog_execution_default)
            break


@pytest.fixture
def python_catalog(request):
    """Reopen a unittest class's shared warehouse for Python implementation tests."""
    from pypaimon import CatalogFactory
    options = request.instance.catalog.catalog_context.options.to_map()
    request.instance.catalog = CatalogFactory.create({**options, 'native.enabled': False})


def pytest_sessionfinish(session, exitstatus):
    report = getattr(session.config, "paimon_shard_report", None)
    if report is not None and exitstatus == 0:
        report["native"] = _counts
        Path(os.environ["PYPAIMON_CI_SHARD_REPORT"]).write_text(json.dumps(report), encoding="utf-8")
