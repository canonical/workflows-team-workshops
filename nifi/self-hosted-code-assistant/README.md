# Self-hosted LLM Coding Assistant with Charmed NiFi

A self-guided workshop for building a local AI coding assistant that uses private technical documentation as context while you work in VS Code.

**What you'll build:** Charmed Apache NiFi reads and splits Markdown documents, Ollama generates embeddings, Qdrant stores searchable chunks, and Continue retrieves relevant documentation for your coding questions.

Estimated hands-on time: **30–45 minutes**, excluding initial cluster, image, and model downloads.

> This is a local-development workshop, not a production deployment.

## Components

| Component | Purpose |
|---|---|
| Charmed NiFi (`2.10/edge`) | Document ingestion and chunking |
| Ollama | Local coding-model inference and embeddings |
| Qdrant | Vector database |
| FastAPI | Chunk-ingestion and retrieval API |
| Continue | VS Code integration and workspace context |

| Model | Purpose |
|---|---|
| `qwen2.5-coder:7b` | Local coding assistant |
| `nomic-embed-text` | Document and query embeddings |

All models run locally through Ollama. No hosted LLM API is required.

## Requirements

Recommended host configuration:

- Ubuntu 24.04 LTS or later, amd64.
- 8 CPU cores, 32 GiB RAM, and approximately 100 GiB free disk space.
- Snap support, `sudo` access, and internet access for initial downloads.

You also need:

- `git`, `python3`, and `just`.
- Juju 3.6 or newer and a working `kubectl` context.
- Canonical Kubernetes with a default dynamic StorageClass. The workloads request approximately 75 GiB of persistent storage in total.
- VS Code and the Continue extension.

On a fresh machine, setup can use Concierge to prepare Juju and Canonical Kubernetes. Use a disposable local environment, not a shared or production controller. A clean Ubuntu VM is recommended; setup will not automatically replace an existing Docker/containerd installation.

## 1. Clone and configure

```bash
git clone https://github.com/canonical/workflows-team-workshops.git
cd nifi/self-hosted-code-assistant
sudo snap install just --classic  # if just is not installed
cp .env.example .env              # optional: customize defaults
```

Default settings:

| Setting | Default |
|---|---|
| Juju controller / cloud | `concierge-k8s` / `k8s` |
| Juju model | `nifi-self-host-llm` |
| NiFi channel | `2.10/edge` |
| Coding / embedding model | `qwen2.5-coder:7b` / `nomic-embed-text` |
| RAG API / NiFi UI / Ollama ports | `8000` / `18080` / `11434` |

For an existing environment, set `JUJU_CONTROLLER` and `JUJU_CLOUD` in `.env` and ensure `kubectl` targets the same cluster. Chunking can be adjusted with `NIFI_SPLIT_LINE_COUNT` and `NIFI_SPLIT_MAX_SIZE`.

## 2. Deploy the workshop

```bash
just setup
```

Setup checks local tools, prepares Concierge if needed, creates or reuses the Juju model, deploys Charmed NiFi and the Ollama/Qdrant/FastAPI workloads, pulls the models, creates the NiFi ingestion flow, and indexes the starter documents.

Check deployment:

```bash
just status
```

Local endpoints (default ports):

| Service | URL |
|---|---|
| NiFi UI | <http://localhost:18080/nifi/> |
| Ollama API | <http://localhost:11434/api/tags> |
| RAG API health / indexed chunks | <http://localhost:8000/health> / <http://localhost:8000/stats> |

Port-forwards bind to `127.0.0.1` and are not exposed directly to your LAN. Use your configured port values if you changed them.

## 3. Inspect document ingestion

Setup creates this NiFi flow:

```text
GetFile -> SplitText -> UpdateAttribute -> InvokeHTTP -> FastAPI
```

Open the NiFi UI and inspect the processors. `SplitText` creates fragments (default: 24 lines or 16 KB per chunk). `UpdateAttribute` attaches the original filename and fragment index/count. `InvokeHTTP` sends each chunk to `/ingest/chunk` with `X-Document-Id`, `X-Chunk-Index`, and `X-Chunk-Count` headers. The API requests an embedding from Ollama and stores the chunk, vector, and metadata in Qdrant. Failed processor relationships are routed to `LogAttribute`.

Verify that indexing completed:

```bash
curl -s http://localhost:8000/stats | python3 -m json.tool
```

You should see a non-zero `points_count`. After adding or editing Markdown files, run:

```bash
just ingest
```

This clears the workshop collection and re-ingests all files through NiFi. Wait for the previous run to finish before starting another one; use `just status` and the NiFi queues to check progress.

## 4. Establish a baseline in Continue

1. Open `sample-project/` in VS Code and install the Continue extension if needed.
2. Run `just configure-continue`, then reload VS Code. If you already use Continue, do not overwrite your personal config; merge `manifests/continue_config.yaml` manually.
3. Select **Local Qwen Coder** in Continue Chat.
4. Ask Continue to review `src/metadata.py` for reliability, error-handling, and maintainability problems. Include `@Current File`, but leave out `@Private Technical Docs`. Save the answer as your baseline.
5. Run the sample's acceptance tests:

   ```bash
   just test-sample
   ```

The original sample is intentionally flawed, so the baseline is expected to fail. The tests use mocked HTTP responses and do not call a live metadata service. The first test run creates an isolated Python environment and installs the sample's `requests` dependency.

## 5. Apply and test the RAG-assisted improvement

Ask the same review question again, this time including both `@Current File` and `@Private Technical Docs`. Ask Continue to make a minimal refactor that satisfies `test_metadata.py`.

The retrieved guidance in `documents/python-http-client-guidance.md` covers bounded timeouts, HTTP status checks, response validation, explicit error handling, predictable URL handling, and offline tests. Review the suggested code diff, then run:

```bash
just test-sample
```

The goal is for all six tests to pass. Compare the before/after answers and use the tests to verify that the refactor changes observable behaviour.

## 6. Privacy boundaries

- Ollama runs the coding and embedding models locally; no hosted LLM API is configured.
- NiFi reads and chunks the Markdown documents; Qdrant stores their text, embeddings, and metadata.
- Continue supplies workspace code context to the local coding model. Code is not copied into NiFi or indexed in Qdrant.
- Continue's HTTP context provider may send `query` and `fullInput` to the local RAG API. The API uses `query` for retrieval and discards `fullInput`.

> This is not a production security boundary. Authentication, authorization, encryption, backups, and multi-user isolation are not configured. The workshop does not audit or disable VS Code telemetry or OS-level backups. Do not use confidential material without reviewing your organization's policies and workstation settings.

## Useful commands

```bash
just setup              # Deploy the workshop
just status             # Check Juju, Kubernetes, API, and indexed chunks
just ingest             # Clear the index and re-ingest documents through NiFi
just forwards           # Restart localhost-only port-forwards
just nifi-flow          # Ensure the NiFi ingestion flow exists and is running
just configure-continue # Install Continue configuration
just test-sample        # Run the offline acceptance tests
just teardown           # Remove the workshop model and its storage
```

Additional inspection:

```bash
juju status -m concierge-k8s:nifi-self-host-llm
kubectl get pods,pvc,svc -n nifi-self-host-llm
kubectl logs -n nifi-self-host-llm deploy/rag-api
kubectl logs -n nifi-self-host-llm deploy/ollama
```

## Troubleshooting

| Problem | First check |
|---|---|
| No default StorageClass | `kubectl get storageclass` |
| NiFi is Blocked | `juju status -m concierge-k8s:nifi-self-host-llm nifi-k8s` |
| NiFi UI unavailable | `kubectl get pods -n nifi-self-host-llm` and `.workshop/nifi.log` |
| Ollama model unavailable | `kubectl exec -n nifi-self-host-llm deploy/ollama -- ollama list` |
| No chunks indexed | Check `/health`, `/stats`, NiFi queues, and `LogAttribute` output |
| Port-forward stopped | Run `just forwards` |

Replace `concierge-k8s` in Juju commands with your configured `JUJU_CONTROLLER` if it differs.

## Cleanup

```bash
just teardown
```

This removes the `nifi-self-host-llm` Juju model, its Kubernetes workloads and persistent volumes, and the workshop's port-forwards. It does **not** remove the Juju controller or Kubernetes cluster. The previous `private-ai-workshop` model is not automatically deleted; remove it separately only after confirming you no longer need its data.

## Repository layout

```text
.
├── README.md
├── justfile
├── .env.example
├── .gitignore
├── LICENSE
├── api/                 # FastAPI chunk-ingestion and retrieval service
├── documents/           # Starter technical documentation
├── manifests/           # Kubernetes workloads and Continue configuration
├── sample-project/      # Example project and acceptance tests
└── scripts/             # Setup, NiFi flow, ingestion, and cleanup
```

## References

- [Canonical NiFi Kubernetes operator](https://github.com/canonical/nifi-k8s-operator/tree/track/2.10)
- [Apache NiFi SplitText](https://nifi.apache.org/components/org.apache.nifi.processors.standard.SplitText/)
- [Apache NiFi InvokeHTTP](https://nifi.apache.org/components/org.apache.nifi.processors.standard.InvokeHTTP/)
- [Ollama documentation](https://docs.ollama.com/)
- [Qdrant documentation](https://qdrant.tech/documentation/)
- [Continue documentation](https://docs.continue.dev/)
- [Concierge documentation](https://canonical.com/juju/docs/concierge/)
