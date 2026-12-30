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

from typing import Optional, Any, Type, Union, Generic, TypeVar
from dataclasses import dataclass


@dataclass(frozen=True)
class Description:
    """Configuration option description."""

    text: str


T = TypeVar('T')


class ConfigOption(Generic[T]):
    """A configuration key with a value type, description and optional default."""

    EMPTY_DESCRIPTION = Description("")

    def __init__(self, key: str, clazz: Type,
                 description: Optional[Union[str, Description]] = None, default_value: Any = None):
        if not key:
            raise ValueError("Key must not be null.")
        self._key = key
        self._clazz = clazz
        if isinstance(description, str):
            description = Description(description)
        self._description = description or self.EMPTY_DESCRIPTION
        self._default_value = default_value

    def key(self) -> str:
        """Gets the configuration key."""
        return self._key

    def get_clazz(self) -> Type:
        """Gets the type class of this config option."""
        return self._clazz

    def description(self) -> Description:
        """Returns the description of this option."""
        return self._description

    def has_default_value(self) -> bool:
        """Checks if this option has a default value."""
        return self._default_value is not None

    def default_value(self) -> Any:
        """Returns the default value, or None if there is no default value."""
        return self._default_value

    def with_description(self, description: Union[str, Description]) -> 'ConfigOption':
        return ConfigOption(self._key, self._clazz, description, self._default_value)

    def __eq__(self, other) -> bool:
        """Check equality with another ConfigOption."""
        if not isinstance(other, ConfigOption):
            return False

        return (self._key == other._key and
                self._default_value == other._default_value)

    def __hash__(self) -> int:
        """Calculate hash code."""
        return hash((self._key, self._default_value))

    def __str__(self) -> str:
        """String representation of the config option."""
        return f"key: '{self._key}'; default_value: {self._default_value}"
