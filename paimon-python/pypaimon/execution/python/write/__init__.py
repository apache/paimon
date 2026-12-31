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

try:
    from functools import cached_property as cached_property
except ImportError:
    class cached_property:
        """Cache a writer property in the instance dictionary on Python 3.6 and 3.7."""

        def __init__(self, getter):
            self.getter = getter

        def __get__(self, instance, owner=None):
            if instance is None:
                return self
            value = self.getter(instance)
            instance.__dict__[self.getter.__name__] = value
            return value
