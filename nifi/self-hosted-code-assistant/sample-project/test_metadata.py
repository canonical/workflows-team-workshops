"""Offline contract tests for the sample metadata HTTP client."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parent / "src"))

import requests
from metadata import fetch_metadata, get_service_version


class MetadataClientTests(unittest.TestCase):
    @patch("metadata.requests.get")
    def test_fetch_metadata_uses_timeouts_and_checks_http_status(self, mock_get: Mock) -> None:
        response = Mock()
        response.json.return_value = {"version": "1.2.3"}
        mock_get.return_value = response

        result = fetch_metadata("http://metadata.example.test/metadata")

        self.assertEqual(result, {"version": "1.2.3"})
        _, kwargs = mock_get.call_args
        timeout = kwargs.get("timeout")
        self.assertIsInstance(timeout, tuple, "Use separate connect and read timeouts")
        self.assertEqual(len(timeout), 2)
        self.assertTrue(all(isinstance(value, (int, float)) and value > 0 for value in timeout))
        response.raise_for_status.assert_called_once_with()

    @patch("metadata.requests.get")
    def test_fetch_metadata_rejects_non_object_json(self, mock_get: Mock) -> None:
        response = Mock()
        response.json.return_value = ["not", "an", "object"]
        mock_get.return_value = response

        with self.assertRaises(ValueError):
            fetch_metadata("http://metadata.example.test/metadata")

    @patch("metadata.requests.get")
    def test_fetch_metadata_propagates_http_errors(self, mock_get: Mock) -> None:
        response = Mock()
        response.raise_for_status.side_effect = requests.HTTPError("503 Service Unavailable")
        mock_get.return_value = response

        with self.assertRaises(requests.HTTPError):
            fetch_metadata("http://metadata.example.test/metadata")

    @patch("metadata.fetch_metadata")
    def test_get_service_version_normalizes_base_url(self, mock_fetch: Mock) -> None:
        mock_fetch.return_value = {"version": "1.2.3"}

        result = get_service_version("http://metadata.example.test/")

        self.assertEqual(result, "1.2.3")
        mock_fetch.assert_called_once_with("http://metadata.example.test/metadata")

    @patch("metadata.fetch_metadata")
    def test_get_service_version_does_not_hide_request_failures(self, mock_fetch: Mock) -> None:
        mock_fetch.side_effect = requests.Timeout("metadata service timed out")

        with self.assertRaises(requests.Timeout):
            get_service_version("http://metadata.example.test")

    @patch("metadata.fetch_metadata")
    def test_get_service_version_rejects_a_missing_or_invalid_version(self, mock_fetch: Mock) -> None:
        mock_fetch.return_value = {"version": 123}

        with self.assertRaises(ValueError):
            get_service_version("http://metadata.example.test")


if __name__ == "__main__":
    unittest.main(verbosity=2)
