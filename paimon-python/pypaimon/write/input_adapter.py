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

"""Backend selection for distributed bucket routing."""


def create_postpone_bucket_planner(table, known_num_buckets=None):
    """Resolve metadata before Ray materializes or writes any input."""
    return table._write.create_postpone_bucket_planner(table, known_num_buckets)


def create_input_router(table, bucket_plan=None):
    """Select bucket routing before a distributed task receives input rows."""
    return table._write.create_input_router(table, bucket_plan)


def create_dynamic_bucket_assigner_router(table, num_channels, num_assigners):
    """Select routing to dynamic bucket assigners before a task receives rows."""
    return table._write.create_dynamic_bucket_assigner_router(table, num_channels, num_assigners)


def create_dynamic_bucket_assigner(table, num_channels, num_assigners, assign_id,
                                   ignore_existing=False, base_snapshot_id=None):
    """Select restoration before assignment; authorization failures are terminal."""
    return table._write.create_dynamic_bucket_assigner(
        table, num_channels, num_assigners, assign_id, ignore_existing, base_snapshot_id)
