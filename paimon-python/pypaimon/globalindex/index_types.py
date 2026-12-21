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

"""Global index identifiers shared by execution backends."""

BTREE_IDENTIFIER = "btree"
BITMAP_IDENTIFIER = "bitmap"
LUMINA_IDENTIFIER = "lumina"
LUMINA_VECTOR_ANN_IDENTIFIER = "lumina-vector-ann"
LUMINA_IDENTIFIERS = (LUMINA_IDENTIFIER, LUMINA_VECTOR_ANN_IDENTIFIER)


def exclusive_family(index_type, extra_field_ids=None):
    """Use the primary vector field even when a centroid index carries filter fields."""
    if index_type in (BTREE_IDENTIFIER, BITMAP_IDENTIFIER):
        return None if extra_field_ids else "sorted"
    # Match Java CoreOptions.isVectorIndexType, including external vector implementations.
    if index_type not in ("multivalue", "fm", "full-text", "rtree"):
        return "vector"
    return None


def _index_choices(entries):
    choices = {}
    for entry in entries:
        meta = entry.index_file.global_index_meta
        if entry.kind != 0 or meta is None:
            continue
        kind = entry.index_file.index_type.lower()
        family = exclusive_family(kind, meta.extra_field_ids)
        if family:
            choices.setdefault((meta.index_field_id, family), set()).add(kind)
    return choices


def _conflict(field, kind, other):
    return ValueError(
        "Conflicting Data Evolution global indexes '%s' and '%s' on field %s. "
        "Drop the existing index before changing its type." % (kind, other, field))


def validate_index_build(entries, field, kind):
    existing = _index_choices(entries).get((field, exclusive_family(kind)))
    if existing and kind not in existing:
        raise _conflict(field, kind, min(existing))


def validate_index_change(previous, merged):
    """A legacy combination can be maintained or removed but cannot gain a new type."""
    before = _index_choices(previous)
    for key, current in _index_choices(merged).items():
        if len(current) > 1:
            added = current - before.get(key, set())
            if added:
                kind = min(added)
                raise _conflict(key[0], kind, min(current - {kind}))
