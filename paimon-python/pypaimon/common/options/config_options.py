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
from enum import Enum
from typing import Dict, Type

from pypaimon.common.memory_size import MemorySize
from pypaimon.common.options.config_option import ConfigOption


class ConfigOptions:
    """Fluent declaration API for custom options."""

    @staticmethod
    def key(key: str) -> 'ConfigOptions.OptionBuilder':
        if not key:
            raise ValueError("Key must not be None or empty.")
        return ConfigOptions.OptionBuilder(key)

    class OptionBuilder:
        def __init__(self, key: str):
            self.key = key

        def boolean_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, bool)

        def int_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, int)

        long_type = int_type

        def float_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, float)

        double_type = float_type

        def string_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, str)

        def duration_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, timedelta)

        def memory_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, MemorySize)

        def enum_type(self, enum_class: Type[Enum]):
            if not issubclass(enum_class, Enum):
                raise ValueError("enum_class must be a subclass of Enum")
            return ConfigOptions.TypedConfigOptionBuilder(self.key, enum_class)

        def map_type(self):
            return ConfigOptions.TypedConfigOptionBuilder(self.key, Dict[str, str])

        def default_value(self, value):
            if value is None:
                raise ValueError("Value must not be None.")
            return ConfigOption(self.key, type(value), default_value=value)

        def no_default_value(self):
            return ConfigOption(self.key, str)

    class TypedConfigOptionBuilder:
        def __init__(self, key: str, clazz: Type):
            self.key = key
            self.clazz = clazz

        def default_value(self, value):
            return ConfigOption(self.key, self.clazz, default_value=value)

        def no_default_value(self):
            return ConfigOption(self.key, self.clazz)
