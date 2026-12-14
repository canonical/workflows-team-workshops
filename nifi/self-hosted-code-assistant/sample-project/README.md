# Sample project: Python metadata client

`src/metadata.py` deliberately has reliability and error-handling problems. The tests are the acceptance criteria for the refactor.

From the workshop root, run:

```bash
just test-sample
```

The baseline should fail. Open this folder in VS Code and use Continue to review `src/metadata.py`:

1. Ask for a review with `@Current File`, but without `@Private Technical Docs`.
2. Ask the same question again with `@Private Technical Docs` included.
3. Ask Continue to implement a minimal change that satisfies `test_metadata.py`.
4. Run `just test-sample` again. The goal is for all six tests to pass.

The tests use mocks, so they do not call a real metadata service or require internet access. They check observable behaviour: bounded timeouts, HTTP status validation, JSON shape validation, normalized URLs, and visible failures instead of silently returning an empty version.
