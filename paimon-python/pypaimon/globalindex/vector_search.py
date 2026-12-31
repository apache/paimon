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

"""VectorSearch for performing vector similarity search."""

from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Union
import numpy as np

from pypaimon.globalindex.global_index_result import _RowIdFilter


@dataclass
class VectorSearch(_RowIdFilter):
    """
    VectorSearch to perform vector similarity search.
    
    Attributes:
        vector: The query vector (float[] or byte[])
        limit: Maximum number of results to return
        field_name: Name of the vector field to search
        include_row_ids: Optional bitmap of row IDs to include in search
        options: Query-time options for vector indexes
    """

    vector: Union[List[float], np.ndarray]
    limit: int
    field_name: str
    include_row_ids: Optional['RoaringBitmap64'] = field(default=None)
    options: Optional[Dict[str, str]] = field(default=None)

    def __post_init__(self):
        if self.vector is None:
            raise ValueError("Search vector cannot be None")
        if self.limit <= 0:
            raise ValueError(f"Limit must be positive, got: {self.limit}")
        if not self.field_name:
            raise ValueError("Field name cannot be null or empty")
        
        # Convert list to numpy array if needed
        if isinstance(self.vector, list):
            self.vector = np.array(self.vector, dtype=np.float32)
        if self.options is None:
            self.options = {}
        else:
            self.options = dict(self.options)

    def visit(self, visitor: 'GlobalIndexReader') -> 'Future[Optional[GlobalIndexResult]]':
        """Visit the global index reader with this vector search."""
        return visitor.visit_vector_search(self)

    def __repr__(self) -> str:
        return f"VectorSearch(field_name={self.field_name}, limit={self.limit})"
