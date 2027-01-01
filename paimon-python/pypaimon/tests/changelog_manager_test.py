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

import dataclasses

from pypaimon.changelog import Changelog, ChangelogManager
from pypaimon.execution.python.changelog_manager import PythonChangelogManager
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO
from pypaimon.snapshot.snapshot import Snapshot


def test_python_changelog_manager(tmp_path):
    path = str(tmp_path)
    manager = PythonChangelogManager(LocalFileIO(), path)
    assert isinstance(manager, ChangelogManager)
    assert manager.branch == 'main'
    assert manager.changelog_directory() == f"{path}/changelog"
    assert manager.long_lived_changelog_path(123) == f"{path}/changelog/changelog-123"
    assert manager.latest_long_lived_changelog_id() is None
    assert manager.earliest_long_lived_changelog_id() is None
    assert list(manager.changelogs()) == []


def test_python_changelog_manager_with_branch(tmp_path):
    manager = PythonChangelogManager(LocalFileIO(), str(tmp_path), branch='feature')
    assert manager.branch == 'feature'
    assert manager.changelog_directory() == f"{tmp_path}/branch/branch-feature/changelog"


def test_changelog_from_snapshot():
    """Test that Changelog can be created from a Snapshot."""
    snapshot = Snapshot(
        version=3,
        id=1,
        schema_id=2,
        base_manifest_list="base",
        delta_manifest_list="delta",
        total_record_count=10,
        delta_record_count=5,
        commit_user="user",
        commit_identifier=3,
        commit_kind="APPEND",
        time_millis=1000,
        writer_version="python-2.1.dev-commit-id",
    )

    changelog = Changelog.from_snapshot(snapshot)

    for field in dataclasses.fields(Snapshot):
        assert getattr(snapshot, field.name) == getattr(changelog, field.name), field.name
