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

"""Java text used by Python partition paths, schema validation and system tables."""

from pypaimon.common.time_utils import submicrosecond_nanos


def is_null_or_whitespace_only(value) -> bool:
    if value is None:
        return True
    s = str(value)
    # Character.isWhitespace, as used by Java StringUtils. Python isspace also
    # folds NBSP, NEL and other characters Java keeps in a partition name.
    return all(char in '\t\n\v\f\r\x1c\x1d\x1e\x1f \u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006'
               '\u2008\u2009\u200a\u2028\u2029\u205f\u3000' for char in s)


def _decode_java_utf8(value: bytes) -> str:
    """BinaryString.toString replaces a malformed surrogate as one sequence."""
    value = bytes(value)
    parts = []
    while value:
        try:
            parts.append(value.decode('utf-8'))
            break
        except UnicodeDecodeError as error:
            parts.append(value[:error.start].decode('utf-8'))
            value = value[error.start:]
            length = error.end - error.start
            if len(value) >= 2 and value[0] == 0xed and 0xa0 <= value[1] <= 0xbf:
                length = 3 if len(value) >= 3 and value[2] & 0xc0 == 0x80 else 2
            parts.append('\ufffd')
            value = value[length:]
    return ''.join(parts)


def render_value(value, data_type=None) -> str:
    """Render a field with Java's SQL cast to STRING."""
    if value is None:
        return "null"
    if data_type is None:
        return str(value).lower() if isinstance(value, bool) else str(value)
    from pypaimon.table.row.generic_row import _is_ltz_type
    from pypaimon.utils.row_to_string import cast_value_to_string

    type_name = str(getattr(data_type, 'type', data_type)).upper()
    root = type_name.split('(', 1)[0].split()[0]
    if root in ('FLOAT', 'REAL', 'DOUBLE'):
        from pypaimon.execution.python.utils.numeric_utils import java_floating_string
        return java_floating_string(value, root != 'DOUBLE')
    if root in ('BYTES', 'BINARY', 'VARBINARY'):
        return _decode_java_utf8(value)
    if _is_ltz_type(type_name):
        from pypaimon.execution.python.utils.temporal_utils import format_timestamp_millis, metadata_local_millis
        from pypaimon.table.row.generic_row import (
            _datetime_to_millis_and_nanos, _normalize_ltz, _parse_type_precision_scale)
        millis, nanos = _datetime_to_millis_and_nanos(_normalize_ltz(value))
        precision, _ = _parse_type_precision_scale(data_type)
        return format_timestamp_millis(metadata_local_millis(millis), nanos, precision)
    return cast_value_to_string(value, data_type)


def render_object(value, data_type=None) -> str:
    # Java InternalRowUtils.get returns integer DATE/TIME and a Timestamp
    # whose toString is ISO LocalDateTime, including for LTZ key/stats cells.
    if value is None:
        return 'null'
    type_name = str(getattr(data_type, 'type', data_type)).upper()
    if type_name == 'DATE':
        from datetime import date
        return str((value - date(1970, 1, 1)).days)
    if type_name.startswith('TIME') and not type_name.startswith('TIMESTAMP'):
        return str(((value.hour * 60 + value.minute) * 60 + value.second) * 1000 + value.microsecond // 1000)
    if type_name.startswith('TIMESTAMP'):
        from pypaimon.table.row.generic_row import _normalize_ltz
        value = _normalize_ltz(value)
        nanos = value.microsecond * 1000 + submicrosecond_nanos(value)
        text = '{:04d}-{:02d}-{:02d}T{:02d}:{:02d}'.format(
            value.year, value.month, value.day, value.hour, value.minute)
        if value.second or nanos:
            text += ':{:02d}'.format(value.second)
        if nanos:
            precision = 3 if nanos % 1000000 == 0 else 6 if nanos % 1000 == 0 else 9
            text += '.' + '{:09d}'.format(nanos)[:precision]
        return text
    return render_value(value, data_type)
