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

"""Two-phase Format Table writes through the Rust batch interfaces."""

import pyarrow as pa

from pypaimon.execution.native.file_table import public_path
from pypaimon.execution.native.table import _native_table
from pypaimon.table.format.format_batch_write_builder import FormatBatchWriteBuilder
from pypaimon.table.format.format_commit_message import FormatTableCommitMessage
from pypaimon.table.sink import BatchTableCommit, BatchTableWrite, WrittenFile


class RustFormatWriteBuilder(FormatBatchWriteBuilder):
    def _builder(self):
        # Workers and the coordinator construct their builders independently.
        native = _native_table(self.table, for_write=True).new_batch_write_builder().with_commit_user('pypaimon-format')
        return native.with_overwrite(self._static_partition or {}) if self._overwrite else native

    def new_write(self):
        return _FormatWrite(self.table, self._builder())

    def new_commit(self):
        return _FormatCommit(self.table, self._builder().new_commit())


class _FormatWrite(BatchTableWrite):
    def __init__(self, table, builder):
        self.table = table
        self._schema = table.new_read_builder().arrow_schema()
        self._builder = builder
        self._writer = builder.new_write()
        self._messages = None

    def write_arrow(self, data):
        for batch in data.to_batches():
            self.write_arrow_batch(batch)

    def write_pandas(self, df):
        self.write_arrow_batch(pa.RecordBatch.from_pandas(df, schema=self._schema))

    def write_arrow_batch(self, data):
        if not data.schema.equals(self._schema, check_metadata=True):
            self.table.validate_write_columns(data.schema.names)
            data = data.select(self._schema.names).cast(self._schema, safe=True)
        self._writer.write_arrow(data)

    def prepare_commit(self):
        if self._messages is None:
            files = self._writer.prepare_commit()
            paths = [public_path(f.target_path()) for f in files]
            stats = [WrittenFile(f.target_path().rsplit('/', 1)[-1], *f.file_stats()) for f in files]
            self._messages = [FormatTableCommitMessage(paths, stats, staged=True, _native_messages=files)]
        return self._messages

    def abort(self):
        commit = _FormatCommit(self.table, self._builder.new_commit())
        try:
            commit.abort(self.prepare_commit())
        finally:
            commit.close()

    def close(self):
        self._writer.close()


def _files(messages):
    files = []
    for msg in messages:
        if msg._native_messages is None:
            raise ValueError("Native format commit requires native messages")
        files.extend(msg._native_messages)
    return files


class _FormatCommit(BatchTableCommit):
    def __init__(self, table, commit):
        self.table = table
        self._commit = commit

    def commit(self, commit_messages):
        self._commit.commit(_files(commit_messages))

    def abort(self, commit_messages):
        self._commit.abort(_files(commit_messages))

    def close(self):
        self._commit.close()
