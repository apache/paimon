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

"""Builder to build full-text search."""

from abc import ABC, abstractmethod

from pypaimon.globalindex.global_index_result import GlobalIndexResult


class FullTextSearchBuilder(ABC):
    """Builder to build full-text search."""

    @abstractmethod
    def with_limit(self, limit: int) -> 'FullTextSearchBuilder':
        """The top k results to return."""
        pass

    @abstractmethod
    def with_query(self, field_name: str, query: str) -> 'FullTextSearchBuilder':
        """The full-text query string to search against the given field."""
        pass

    @abstractmethod
    def with_partition_filter(self, partition_filter) -> 'FullTextSearchBuilder':
        """Partition predicate used to prune index manifest entries."""
        pass

    @abstractmethod
    def with_filter(self, predicate) -> 'FullTextSearchBuilder':
        """Filter data-evolution rows before full-text ranking."""
        pass

    @abstractmethod
    def new_full_text_scan(self):
        """Create full-text scan to scan index files."""
        pass

    @abstractmethod
    def new_full_text_read(self):
        """Create full-text read to read index files."""
        pass

    def execute_local(self) -> GlobalIndexResult:
        """Execute full-text index search in local."""
        return self.new_full_text_read().read_plan(self.new_full_text_scan().scan())
