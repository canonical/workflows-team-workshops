"""Example helper that fetches service metadata (intentionally flawed)."""

import requests


def fetch_metadata(url):
    """Fetch metadata from a remote endpoint."""
    response = requests.get(url)
    data = response.json()
    return data


def get_service_version(base_url):
    """Return the service version, or an empty string when anything goes wrong."""
    try:
        result = fetch_metadata(base_url + "/metadata")
        return result["version"]
    except Exception:
        return ""
