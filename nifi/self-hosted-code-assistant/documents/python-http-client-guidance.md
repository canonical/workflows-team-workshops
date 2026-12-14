# Reliable Python HTTP clients

Use this guidance when writing the sample project's metadata client or other small Python integrations with remote services.

## 1. Bound every network request

Never let a hook, worker, or reconciliation path wait indefinitely. With `requests`, use separate connect and read timeouts:

```python
response = requests.get(url, timeout=(3.05, 10.0))
```

The first value limits connection establishment; the second limits waiting for response data. Choose values appropriate to the service and operation rather than copying them blindly.

## 2. Check the HTTP response before using its body

A successful TCP/HTTP exchange does not mean the remote operation succeeded. Call `raise_for_status()` before parsing the response:

```python
response.raise_for_status()
data = response.json()
```

This makes 4xx and 5xx responses explicit failures instead of treating an error page or error payload as valid metadata.

## 3. Validate the response contract

Parsing JSON only proves that the body is valid JSON. It does not prove that the payload has the shape your code expects. Check that the result is an object and that required values have the expected types:

```python
if not isinstance(data, dict):
    raise ValueError("Expected metadata to be a JSON object")

version = data.get("version")
if not isinstance(version, str) or not version:
    raise ValueError("Metadata response is missing a valid 'version'")
```

## 4. Handle failures at the right boundary

Distinguish expected failures such as `requests.Timeout`, `requests.ConnectionError`, `requests.HTTPError`, and JSON/validation errors. Either let the caller handle them or translate them into a documented application-specific exception. Do not catch every `Exception` and return a success-shaped default such as an empty string; that hides the difference between a valid response and a failed request.

At an application boundary, log enough context to diagnose the problem, but never log credentials, tokens, private keys, or complete secret payloads.

## 5. Keep URL and function contracts predictable

Normalize trailing slashes before appending endpoint paths. Use type annotations and small helpers with clear return types. Document which failures callers should expect.

## 6. Test without a live service

Mock the HTTP client and verify behaviour, not just implementation details. Cover:

- A successful JSON object.
- A non-success HTTP response.
- A connection timeout or connection error.
- Malformed JSON or a payload with the wrong shape.
- Missing required fields.

The workshop's `sample-project/test_metadata.py` encodes these expectations. The original implementation is intentionally expected to fail some tests; use the retrieved guidance to improve it, then rerun the same tests.
