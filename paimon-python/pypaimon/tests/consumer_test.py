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

"""Tests for Consumer and ConsumerManager."""

import json
import os
import tempfile
import unittest

from pypaimon.consumer.consumer import Consumer
from pypaimon.execution.python.consumer_manager import PythonConsumerManager
from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO


class ConsumerTest(unittest.TestCase):
    """Tests for Consumer data class."""

    def test_consumer_to_json(self):
        """Consumer should serialize to JSON with nextSnapshot field."""
        consumer = Consumer(next_snapshot=42)
        json_str = consumer.to_json()

        # Parse and verify
        data = json.loads(json_str)
        self.assertEqual(data["nextSnapshot"], 42)

    def test_consumer_from_json(self):
        """Consumer should deserialize from JSON."""
        json_str = '{"nextSnapshot": 42}'
        consumer = Consumer.from_json(json_str)

        self.assertEqual(consumer.next_snapshot, 42)

    def test_consumer_from_json_ignores_unknown_fields(self):
        """Consumer should ignore unknown fields in JSON."""
        json_str = '{"nextSnapshot": 42, "unknownField": "value"}'
        consumer = Consumer.from_json(json_str)

        self.assertEqual(consumer.next_snapshot, 42)

    def test_consumer_roundtrip(self):
        """Consumer should survive JSON roundtrip."""
        original = Consumer(next_snapshot=12345)
        json_str = original.to_json()
        restored = Consumer.from_json(json_str)

        self.assertEqual(restored.next_snapshot, original.next_snapshot)


class ConsumerManagerTest(unittest.TestCase):
    """Tests for ConsumerManager."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.table_path = directory.name
        self.manager = PythonConsumerManager(LocalFileIO(self.table_path), self.table_path)

    def test_consumer_manager_reset_consumer(self):
        """reset_consumer should write consumer state to file."""
        consumer = Consumer(next_snapshot=42)

        self.manager.reset_consumer("my-consumer", consumer)

        # Verify file exists
        consumer_file = os.path.join(self.table_path, "consumer", "consumer-my-consumer")
        self.assertTrue(os.path.exists(consumer_file))

        # Verify content
        with open(consumer_file, 'r') as f:
            content = f.read()
        data = json.loads(content)
        self.assertEqual(data["nextSnapshot"], 42)

    def test_consumer_manager_get_consumer(self):
        """consumer() should read consumer state from file."""
        # Write consumer file directly
        consumer_dir = os.path.join(self.table_path, "consumer")
        os.makedirs(consumer_dir, exist_ok=True)
        consumer_file = os.path.join(consumer_dir, "consumer-my-consumer")
        with open(consumer_file, 'w') as f:
            f.write('{"nextSnapshot": 42}')

        # Read via manager
        consumer = self.manager.consumer("my-consumer")

        self.assertIsNotNone(consumer)
        self.assertEqual(consumer.next_snapshot, 42)

    def test_consumer_manager_get_nonexistent_consumer(self):
        """consumer() should return None for non-existent consumer."""
        consumer = self.manager.consumer("nonexistent")

        self.assertIsNone(consumer)

    def test_consumer_manager_delete_consumer(self):
        """delete_consumer should remove consumer file."""
        # Create consumer first
        self.manager.reset_consumer("my-consumer", Consumer(next_snapshot=42))
        consumer_file = os.path.join(self.table_path, "consumer", "consumer-my-consumer")
        self.assertTrue(os.path.exists(consumer_file))

        # Delete
        self.manager.delete_consumer("my-consumer")

        self.assertFalse(os.path.exists(consumer_file))

    def test_consumer_manager_update_consumer(self):
        """reset_consumer should update existing consumer."""
        # Create initial consumer
        self.manager.reset_consumer("my-consumer", Consumer(next_snapshot=42))

        # Update
        self.manager.reset_consumer("my-consumer", Consumer(next_snapshot=100))

        # Verify updated
        consumer = self.manager.consumer("my-consumer")
        self.assertEqual(consumer.next_snapshot, 100)

    def test_consumer_path(self):
        """Consumer files should be in {table_path}/consumer/consumer-{id}."""
        path = self.manager._consumer_path("test-id")

        expected = f"{self.table_path}/consumer/consumer-test-id"
        self.assertEqual(path, expected)

    def test_validate_rejects_empty(self):
        with self.assertRaises(ValueError):
            self.manager._consumer_path("")

    def test_validate_rejects_path_separators(self):
        for bad_id in ("foo/bar", "foo\\bar"):
            with self.assertRaises(ValueError, msg=bad_id):
                self.manager._consumer_path(bad_id)

    def test_validate_rejects_relative_components(self):
        for bad_id in (".", ".."):
            with self.assertRaises(ValueError, msg=bad_id):
                self.manager._consumer_path(bad_id)


if __name__ == '__main__':
    unittest.main()
