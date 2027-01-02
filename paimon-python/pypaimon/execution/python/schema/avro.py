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

"""Convert PyArrow file schemas for Python's fastavro writer."""

import pyarrow as pa


def _is_string(field_type):
    return pa.types.is_string(field_type) or pa.types.is_large_string(field_type)


def to_avro_type(field_type, field_name, parent_name="record"):
    if pa.types.is_integer(field_type):
        signed = pa.types.is_signed_integer(field_type)
        return "int" if field_type.bit_width < 32 or (signed and field_type.bit_width == 32) else "long"
    if pa.types.is_float32(field_type):
        return "float"
    if pa.types.is_float64(field_type):
        return "double"
    if pa.types.is_boolean(field_type):
        return "boolean"
    if _is_string(field_type):
        return "string"
    if pa.types.is_binary(field_type) or pa.types.is_large_binary(field_type):
        return "bytes"
    if pa.types.is_decimal(field_type):
        return {"type": "bytes", "logicalType": "decimal",
                "precision": field_type.precision, "scale": field_type.scale}
    if pa.types.is_date(field_type):
        return {"type": "int", "logicalType": "date"}
    if pa.types.is_time(field_type):
        return {"type": "int", "logicalType": "time-millis"}
    if pa.types.is_timestamp(field_type):
        # Avro's coarsest timestamp unit is milliseconds.
        precision = {"s": "millis", "ms": "millis", "us": "micros"}.get(field_type.unit)
        if precision is None:
            raise ValueError(f"Avro does not support pyarrow timestamp with unit {field_type.unit}.")
        prefix = "timestamp" if field_type.tz is None else "local-timestamp"
        return {"type": "long", "logicalType": f"{prefix}-{precision}"}
    if (pa.types.is_fixed_size_list(field_type) or pa.types.is_list(field_type)
            or pa.types.is_large_list(field_type)):
        element = field_type.value_field
        # Only records use the element name. Name maps after the field, like Java, so that
        # the entry records of sibling arrays differ.
        element_name = element.name if pa.types.is_struct(element.type) else field_name
        items = to_avro_type(element.type, element_name, parent_name)
        if element.nullable and not pa.types.is_fixed_size_list(field_type):
            items = ["null", items]
        return {"type": "array", "items": items}
    if pa.types.is_map(field_type):
        value = field_type.item_field
        if _is_string(field_type.key_type):
            values = to_avro_type(value.type, field_name, parent_name)
            return {"type": "map", "values": ["null", values] if value.nullable else values}
        # Avro maps only have string keys. Like Java, store other keys as an array of entries.
        entry = pa.schema([pa.field("key", field_type.key_type, nullable=False),
                           pa.field("value", value.type, nullable=value.nullable)])
        return {"type": "array", "logicalType": "map",
                "items": to_avro_schema(entry, name=f"{parent_name}_{field_name}")}
    if pa.types.is_struct(field_type):
        return to_avro_schema(field_type, name=f"{parent_name}_{field_name}")
    raise ValueError(f"Unsupported pyarrow type for Avro conversion: {field_type}")


def to_avro_schema(pyarrow_schema, name="record", namespace="org.apache.paimon.avro.generated"):
    fields = []
    for field in pyarrow_schema:
        avro_type = to_avro_type(field.type, field.name, name)
        fields.append({"name": field.name, "type": ["null", avro_type] if field.nullable else avro_type})
    return {"type": "record", "name": name, "namespace": namespace, "fields": fields}


def contains_map(field_type):
    if pa.types.is_map(field_type):
        return True
    if pa.types.is_struct(field_type):
        return any(contains_map(field.type) for field in field_type)
    if (pa.types.is_fixed_size_list(field_type) or pa.types.is_list(field_type)
            or pa.types.is_large_list(field_type)):
        return contains_map(field_type.value_type)
    return False


def to_avro_value(value, field_type):
    """Convert PyArrow's list of key/value tuples for each map to the shape of ``to_avro_type``."""
    if value is None or not contains_map(field_type):
        return value
    if pa.types.is_struct(field_type):
        return {field.name: to_avro_value(value[field.name], field.type) for field in field_type}
    if not pa.types.is_map(field_type):
        return [to_avro_value(element, field_type.value_type) for element in value]

    entries = [(to_avro_value(key, field_type.key_type), to_avro_value(item, field_type.item_type))
               for key, item in value]
    if not _is_string(field_type.key_type):
        return [{"key": key, "value": item} for key, item in entries]
    result = dict(entries)
    if len(result) != len(entries):
        raise ValueError("Cannot write a MAP with duplicate keys to Avro.")
    return result


def from_avro_value(value, field_type):
    """Turn maps read from Avro back into key/value tuples. Older PyArrow cannot convert a dict to a map."""
    if value is None or not contains_map(field_type):
        return value
    if pa.types.is_struct(field_type):
        return {field.name: from_avro_value(value.get(field.name), field.type) for field in field_type}
    if not pa.types.is_map(field_type):
        return [from_avro_value(element, field_type.value_type) for element in value]

    entries = value.items() if isinstance(value, dict) else ((entry["key"], entry["value"]) for entry in value)
    return [(from_avro_value(key, field_type.key_type), from_avro_value(item, field_type.item_type))
            for key, item in entries]
