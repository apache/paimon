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

from typing import List, Optional

from pypaimon.branch.branch_manager import BranchManager
from pypaimon.catalog.catalog_loader import CatalogLoader
from pypaimon.common.identifier import Identifier


class CatalogBranchManager(BranchManager):
    """
    Branch manager for managing branches via catalog.

    This implementation delegates branch operations to the underlying catalog,
    which handles branch storage and management at the catalog level.
    This is useful for catalog-based table access (e.g., REST catalog).
    """

    def __init__(self, catalog_loader: CatalogLoader, identifier: Identifier):
        """Initialize CatalogBranchManager.

        Args:
            catalog_loader: CatalogLoader instance to load catalog
            identifier: Identifier for the table
        """
        self.catalog_loader = catalog_loader
        self.identifier = identifier

    def create_branch(self, branch_name: str, tag_name: Optional[str] = None,
                      ignore_if_exists: bool = False) -> None:
        BranchManager.validate_branch(branch_name)
        catalog = self.catalog_loader.load()
        if ignore_if_exists and branch_name in catalog.list_branches(self.identifier):
            return
        catalog.create_branch(self.identifier, branch_name, tag_name)

    def drop_branch(self, branch_name: str) -> None:
        self.catalog_loader.load().drop_branch(self.identifier, branch_name)

    def rename_branch(self, from_branch: str, to_branch: str) -> None:
        self.catalog_loader.load().rename_branch(self.identifier, from_branch, to_branch)

    def fast_forward(self, branch_name: str) -> None:
        BranchManager.fast_forward_validate(branch_name, self.identifier.get_branch_name_or_default())
        self.catalog_loader.load().fast_forward(self.identifier, branch_name)

    def branches(self) -> List[str]:
        return self.catalog_loader.load().list_branches(self.identifier)
