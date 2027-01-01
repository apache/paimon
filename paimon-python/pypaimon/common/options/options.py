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

from datetime import timedelta

from pypaimon.common.options.config_option import ConfigOption
from pypaimon.common.options.options_utils import OptionsUtils


class Options:
    def __init__(self, data: dict):
        self.data = data

    @classmethod
    def from_none(cls):
        return cls({})

    def to_map(self) -> dict:
        return self.data

    def get(self, key: ConfigOption, default=None):
        """Return the typed value or the caller's override of the configured default."""
        value = self.data.get(key.key())
        if value is None:
            return key.default_value() if default is None else default
        return OptionsUtils.convert_value(value, key.get_clazz())

    def set(self, key: ConfigOption, value):
        """Store non-negative timedelta options in microseconds, leaving millisecond rounding to get()."""
        if isinstance(value, timedelta) and key.get_clazz() is timedelta and value >= timedelta(0):
            value = f"{value // timedelta(microseconds=1)} micro"
        self.data[key.key()] = OptionsUtils.convert_to_string(value)

    def contains(self, key: ConfigOption):
        return key.key() in self.data

    def contains_key(self, key: str) -> bool:
        """Check if the given key string exists in the options."""
        return key in self.data

    def copy(self) -> 'Options':
        return Options(dict(self.data))
