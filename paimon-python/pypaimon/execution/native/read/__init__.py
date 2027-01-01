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

from pypaimon.execution.native.read import plan as planner, table_read as reader, torch_read as torch
from pypaimon.execution.native.read.plan import FrameReader as frame_reader, create_scan, stream_scan
from pypaimon.execution.native.read.split_adapter import read_split
from pypaimon.execution.native.read.system_table import (
    RustSystemTable as load_system_table, read_system_table, system_table_type)
from pypaimon.execution.native.read.table_read import prepare_read
from pypaimon.execution.native.schema import arrow_schema as schema_for_fields

__all__ = ['planner', 'reader', 'torch', 'frame_reader', 'create_scan', 'stream_scan', 'read_split',
           'load_system_table', 'read_system_table', 'system_table_type', 'prepare_read', 'schema_for_fields']

captures_scan_request = True
blob_as_descriptor = False
