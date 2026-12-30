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

"""Vector index names and logical column types."""

from pypaimon.schema.data_types import ArrayType, AtomicType, DataType, VectorType

VINDEX_IDENTIFIERS = ("ivf-flat", "ivf-pq", "ivf-sq", "ivf-rq", "diskann")
NPROBE_PARAMETER = "ivf.nprobe"
L_SEARCH_PARAMETER = "diskann.l_search"
READ_PARALLELISM_PARAMETER = "vindex.read.parallelism"


def is_multi_vector_type(data_type: DataType) -> bool:
    return (isinstance(data_type, ArrayType) and isinstance(data_type.element, (ArrayType, VectorType))
            and _is_float_type(data_type.element.element))


def _is_float_type(data_type: DataType) -> bool:
    return (
        isinstance(data_type, AtomicType)
        and data_type.type.upper() == "FLOAT"
    )
