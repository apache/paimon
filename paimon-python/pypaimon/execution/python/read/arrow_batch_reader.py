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

"""Keep a Python batch iterator alive until its Arrow reader closes."""

import pyarrow


class _ClosableArrowBatchReader:
    """PyArrow's from_batches does not close a retained Python iterator."""

    @classmethod
    def from_batches(cls, schema, batches):
        iterator = iter(batches)
        return cls(pyarrow.ipc.RecordBatchReader.from_batches(schema, iterator), iterator)

    def __init__(self, reader, batch_iterator):
        self._reader = reader
        self._batch_iterator = batch_iterator

    def __getattr__(self, name):
        return getattr(self._reader, name)

    def __iter__(self):
        return self

    def __next__(self):
        return self._reader.read_next_batch()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def close(self):
        iterator, self._batch_iterator = self._batch_iterator, None
        try:
            close = getattr(iterator, "close", None)
            if close is not None:
                close()
        finally:
            close = getattr(self._reader, "close", None)
            if close is not None:
                close()
