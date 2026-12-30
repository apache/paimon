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

_AVRO_NAMESPACE = "org.apache.paimon.avro.generated"


def to_avro_type(field_type, field_name, parent_name="record"):
    return _to_avro_type(field_type, field_name, parent_name, {})


def _to_avro_type(field_type, field_name, parent_name, record_suffixes):
    if pa.types.is_integer(field_type):
        signed = pa.types.is_signed_integer(field_type)
        return "int" if field_type.bit_width < 32 or (signed and field_type.bit_width == 32) else "long"
    if pa.types.is_float32(field_type):
        return "float"
    if pa.types.is_float64(field_type):
        return "double"
    if pa.types.is_boolean(field_type):
        return "boolean"
    if pa.types.is_string(field_type) or pa.types.is_large_string(field_type):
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
        items = _to_avro_type(element.type, element.name, parent_name, record_suffixes)
        if element.nullable and not pa.types.is_fixed_size_list(field_type):
            items = ["null", items]
        return {"type": "array", "items": items}
    if pa.types.is_struct(field_type):
        return _to_avro_schema(field_type, f"{parent_name}_{field_name}", record_suffixes)
    raise ValueError(f"Unsupported pyarrow type for Avro conversion: {field_type}")


def to_avro_schema(pyarrow_schema, name="record", namespace=_AVRO_NAMESPACE):
    return _to_avro_schema(pyarrow_schema, name, {}, namespace)


def _to_avro_schema(pyarrow_schema, name, record_suffixes, namespace=_AVRO_NAMESPACE):
    # Avro ignores the namespace when the record name is already qualified.
    prefix = f"{namespace}." if namespace and "." not in name else ""
    full_name = prefix + name
    # Reserve each record, including the root, before visiting its fields.
    # Sibling arrays often share the element name "item".
    if full_name in record_suffixes:
        suffix = record_suffixes[full_name] + 1
        while f"{full_name}_{suffix}" in record_suffixes:
            suffix += 1
        record_suffixes[full_name] = suffix
        name = f"{name}_{suffix}"
    record_suffixes[prefix + name] = 0

    fields = []
    for field in pyarrow_schema:
        avro_type = _to_avro_type(field.type, field.name, name, record_suffixes)
        fields.append({"name": field.name, "type": ["null", avro_type] if field.nullable else avro_type})
    return {"type": "record", "name": name, "namespace": namespace, "fields": fields}
