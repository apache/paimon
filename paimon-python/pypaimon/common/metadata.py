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

"""Equality for metadata records that allow client subclasses."""

from dataclasses import fields


def same_fields(cls, left, right) -> bool:
    """Compare declared fields of the base class, ignoring subclass annotations."""
    return isinstance(right, cls) and all(
        getattr(left, field.name) == getattr(right, field.name) for field in fields(cls))
