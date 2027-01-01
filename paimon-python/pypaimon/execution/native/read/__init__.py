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

"""Native read operations used by the shared PyPaimon read API."""

from pypaimon.execution.common.read import ReadBuilder, StreamReadBuilder
from pypaimon.execution.native.read import torch_read as torch
from pypaimon.execution.native.read.plan import FrameReader as frame_reader, NativeTableScan
from pypaimon.execution.native.read.split_adapter import read_split
from pypaimon.execution.native.read.system_table import (
    RustSystemTable as load_system_table, read_system_table, system_table_type)
from pypaimon.execution.native.read.table_read import NativeReader
from pypaimon.execution.native.schema import arrow_schema as schema_for_fields
from pypaimon.execution.native.table import new_read_builder

__all__ = ['NativeReadBuilder', 'NativeStreamReadBuilder', 'torch', 'frame_reader', 'read_split',
           'load_system_table', 'read_system_table', 'system_table_type', 'schema_for_fields']

reader_type = NativeReader
blob_as_descriptor = False


class NativeReadBuilder(ReadBuilder):
    reader_type = NativeReader
    scan_type = NativeTableScan
    schema_for_fields = staticmethod(schema_for_fields)

    def with_filter(self, predicate):
        # Ray can send an already translated SDK filter for a self-MERGE.
        if self._update_read and isinstance(predicate, dict):
            self._predicate = predicate
            return self
        return super().with_filter(predicate)


class NativeStreamReadBuilder(StreamReadBuilder):
    reader_type = NativeReader

    def new_streaming_scan(self):
        from pypaimon.execution.native import runtime
        self._validate_map_key_filter()
        try:
            builder = new_read_builder(self.table, predicate=self._predicate)
            scan = builder.with_read_type(self._read_type).new_stream_scan()
            scan.poll_interval = self._poll_interval_ms / 1000.0
            if self._bucket_filter is not None:
                scan.with_bucket_filter(self._bucket_filter)
            if self._consumer_id is not None:
                scan.with_consumer_id(self._consumer_id)
            return scan
        except Exception as error:
            runtime.propagate_fork_safety_error(error)
            raise
