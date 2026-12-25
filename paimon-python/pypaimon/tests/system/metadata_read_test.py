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

"""System-table reads retain a single snapshot across multiple requests."""

import pyarrow as pa

from pypaimon import CatalogFactory, Schema


def test_read_same_metadata_with_different_filters(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int64())])
    catalog.create_table('default.events', Schema.from_pyarrow_schema(schema), False)
    table = catalog.get_table('default.events')
    builder = catalog.get_table('default.events$snapshots').new_read_builder()
    pb = builder.new_predicate_builder()
    for i in range(3):
        write = table.new_batch_write_builder()
        writer, committer = write.new_write(), write.new_commit()
        try:
            writer.write_arrow(pa.table({'id': [i]}))
            committer.commit(writer.prepare_commit())
        finally:
            writer.close()
            committer.close()
        if i == 1:
            splits = builder.new_scan().plan().splits()
    builder.with_projection(['snapshot_id']).with_limit(1)
    for version in range(1, 4):
        builder.with_filter(pb.and_predicates([pb.contains('commit_kind', 'APP'),
                                               pb.equal('snapshot_id', version)]))
        assert builder.new_read().to_arrow(splits).to_pydict() == {
            'snapshot_id': [version] if version < 3 else []}
