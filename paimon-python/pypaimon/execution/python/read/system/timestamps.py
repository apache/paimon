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

def metadata_local_millis(millis):
    """Java DateTimeUtils.toLocalDateTime for an epoch-millisecond instant."""
    from pypaimon.utils.temporal_utils import _local_offset
    from pypaimon.execution.python.utils.temporal_utils import _signed
    return _signed(int(millis) + _local_offset(int(millis) // 1000) * 1000, 64)


def metadata_epoch_millis(millis):
    """Java DataFileMeta.creationTimeEpochMillis for a stored local TIMESTAMP."""
    from pypaimon.utils.temporal_utils import _local_to_utc_seconds
    from pypaimon.execution.python.utils.temporal_utils import _signed
    seconds, fraction = divmod(int(millis), 1000)
    return _signed(_local_to_utc_seconds(seconds) * 1000 + fraction, 64)
