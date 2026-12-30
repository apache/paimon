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

import json
from dataclasses import field, fields, is_dataclass
from typing import Any, Dict, Type, TypeVar, Union, List

T = TypeVar("T")


def json_field(json_name: str, **kwargs):
    """Create a field with custom JSON name"""
    metadata = kwargs.pop("metadata", {})
    return field(metadata={"json_name": json_name, **metadata}, **kwargs)


def json_ignore_field(**kwargs):
    """Create a field excluded from JSON serialization and deserialization."""
    metadata = kwargs.pop("metadata", {})
    return field(metadata={"json_ignore": True, **metadata}, **kwargs)


def optional_json_field(json_name: str, json_include: str):
    """Create a field with custom JSON name"""
    return field(metadata={"json_name": json_name, "json_include": json_include}, default=None)


def json_field_with_codec(json_name: str, encoder, decoder, json_include: str = "non_null"):
    """Create an optional field with a custom JSON name and value codec.

    ``encoder`` maps the Python value to its JSON representation on serialization;
    ``decoder`` maps the JSON representation back to the Python value on
    deserialization. Both are only invoked for non-``None`` values. This is used
    for fields whose on-disk JSON shape must match a non-trivial Java/Jackson
    encoding (e.g. ``LocalDateTime`` arrays, ``Duration`` decimal seconds).
    """
    return field(
        metadata={
            "json_name": json_name,
            "json_include": json_include,
            "encoder": encoder,
            "decoder": decoder,
        },
        default=None,
    )


class JSON:

    @staticmethod
    def to_json(obj: Any, **kwargs) -> str:
        """Convert to JSON string"""
        return json.dumps(JSON.to_dict(obj), ensure_ascii=False, **kwargs)

    @staticmethod
    def from_json(json_str: str, target_class: Type[T]) -> T:
        """Create instance from JSON string"""
        data = json.loads(json_str)
        if data is None:
            return None
        return JSON.from_dict(data, target_class)

    @staticmethod
    def to_dict(obj: Any) -> Dict[str, Any]:
        if callable(getattr(obj, "to_dict", None)):
            return obj.to_dict()

        result = {}
        for info in fields(obj):
            meta = info.metadata
            if meta.get("json_ignore"):
                continue
            value = getattr(obj, info.name)
            if value is None and meta.get("json_include") == "non_null":
                continue
            encoder = meta.get("encoder")
            if encoder is not None and value is not None:
                value = encoder(value)
            elif isinstance(value, list):
                value = [_encode(item) for item in value]
            else:
                value = _encode(value)
            result[meta.get("json_name", info.name)] = value
        return result

    @staticmethod
    def from_dict(data: Dict[str, Any], target_class: Type[T]) -> T:
        if callable(getattr(target_class, "from_dict", None)):
            return target_class.from_dict(data)

        kwargs = {}
        for info in fields(target_class):
            meta = info.metadata
            if meta.get("json_ignore"):
                continue
            key = meta.get("json_name", info.name)
            if key not in data:
                if "json_missing_default" in meta:
                    kwargs[info.name] = meta["json_missing_default"]
                continue
            value = data[key]
            if value is not None:
                decoder = meta.get("decoder")
                value = decoder(value) if decoder is not None else _decode(value, info.type)
            kwargs[info.name] = value
        return target_class(**kwargs)


def _encode(value):
    if is_dataclass(value) or callable(getattr(value, "to_dict", None)):
        return JSON.to_dict(value)
    return value


def _decode(value, field_type):
    # Keep typing inspection compatible with Python 3.6.
    if getattr(field_type, '__origin__', None) is Union and len(field_type.__args__) == 2:
        field_type = field_type.__args__[0]
    if is_dataclass(field_type):
        return JSON.from_dict(value, field_type)
    if getattr(field_type, '__origin__', None) in (list, List):
        args = getattr(field_type, '__args__', ())
        if args and is_dataclass(args[0]):
            return [JSON.from_dict(item, args[0]) for item in value]
    return value
