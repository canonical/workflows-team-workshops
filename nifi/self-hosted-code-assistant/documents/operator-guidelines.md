# Workshop engineering guidelines for Juju operators

These are fictional internal engineering guidelines supplied as the private knowledge base for this workshop. They are deliberately small and specific so retrieval can demonstrate how project-local guidance changes a coding assistant's recommendations.

## Reliability

- Network calls must use explicit connection/read timeouts. A hook or reconciliation event must not wait indefinitely for an external service.
- Check HTTP response status before decoding the response body.
- Handle expected transport and decoding failures explicitly. Do not silently convert every exception into a successful result.
- Log enough context to diagnose a failure, but never log credentials, access tokens, private keys, or complete secret payloads.
- Keep hook handlers short. Put reusable workload interactions in small helper methods that can be unit-tested.

## Configuration

- Read user configuration through the Juju model configuration interface rather than hardcoding environment-specific values.
- Validate required configuration before using it and provide an actionable blocked status when configuration is invalid.
- Do not store credentials in ordinary charm configuration or source files. Use Juju secrets for sensitive values.

## Maintainability and testing

- Use descriptive names and type annotations for helpers that are part of the charm's behaviour.
- Prefer the standard `ops` framework APIs over shelling out to the Juju CLI from a charm hook.
- Unit tests should cover successful responses, non-success HTTP responses, connection timeouts, and malformed response bodies.
- Make retry behaviour explicit. A transient service failure should be distinguishable from invalid configuration or a permanent client error.
