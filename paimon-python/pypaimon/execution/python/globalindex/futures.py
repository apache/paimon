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

"""Transform asynchronously evaluated index results."""

from concurrent.futures import Future


def map_future(source, transform):
    """Create a new Future whose result is transform(source.result())."""
    result = Future()

    def on_done(f):
        try:
            result.set_result(transform(f.result()))
        except Exception as e:
            result.set_exception(e)

    source.add_done_callback(on_done)
    return result
