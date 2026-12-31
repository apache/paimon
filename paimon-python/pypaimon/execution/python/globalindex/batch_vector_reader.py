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

"""Common single-query and batch execution for Python vector readers."""

from pypaimon.globalindex.global_index_reader import GlobalIndexReader, _completed_future


class _BatchVectorReader(GlobalIndexReader):
    """Normalize single and batched queries before opening an index file."""

    def visit_vector_search(self, vector_search):
        return _completed_future(self._search([vector_search.vector], vector_search)[0])

    def visit_batch_vector_search(self, batch_vector_search):
        return _completed_future(self._search(batch_vector_search.vectors, batch_vector_search))

    def _search(self, vectors, query):
        if query.include_row_ids is not None and query.include_row_ids.is_empty():
            return [None] * len(vectors)
        self._ensure_loaded()
        return self._run_search(vectors, query.limit, query.include_row_ids, query.options)
