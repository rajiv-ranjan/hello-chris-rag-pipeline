# Extended lab: PDF knowledge base + incident history RAG

An add-on to the *Building Intelligent Applications with Python and RAG* workshop. It changes no existing lab file; everything lives in this folder.

## Why

Module 3 (event-driven PDF ingestion) parses an uploaded PDF with Docling, but the pipeline **stops at a JSON artifact** in the Data Science Pipelines bucket (`s3://<user>/pdf-to-docling-debug-pipeline/.../docling_output_json`). Nothing from the PDF reaches Milvus, so the RAG notebook (3.8) can only answer from ServiceNow incidents.

This extension adds the missing step and a notebook that uses both sources.

```
PDF upload ─► MinIO ─► Kafka/Knative ─► kfp-s3-trigger ─► simple-pdf-processing-pipeline (Docling)   [existing lab]
                                                                 │ docling_output_json (KFP artifact)
                                                                 ▼
                                       docling-json-to-milvus pipeline ─► Milvus "knowledge_base"     [this folder]
                                                                                       │
mock ServiceNow API ─► api-to-milvus pipeline ─► Milvus "servicenow_incidents"         │              [existing lab]
                                                          │                            │
                                                          └──► 04-01 notebook ◄────────┘ ─► LLM (MaaS)
```

## Contents

| File | What it is |
|---|---|
| `docling_json_to_milvus_pipeline.py` | KFP v2 source. Two steps: **collect** Docling JSON artifacts from the DSPA bucket, then **chunk** (Docling `HybridChunker`), **embed** (`all-MiniLM-L6-v2`, 384-d, the same model as `servicenow_incidents`) and **upsert** into Milvus `knowledge_base`. |
| `docling_json_to_milvus_pipeline.yaml` | Compiled pipeline. Import it in the OpenShift AI dashboard. |
| `04-01-kb-and-incidents-rag.ipynb` | Notebook: retrieve from `knowledge_base`, then from `servicenow_incidents`, then generate one cited answer with the LLM. Model names are listed in a comment so you can switch easily. |

> The collection is named `knowledge_base` (underscore) because Milvus collection names allow only letters, digits and `_`.

## Prerequisites (in the workshop environment)

- Module 2 completed: `servicenow_incidents` populated
- Module 3 completed: at least one PDF uploaded to `<user>-pdf-inbox` and its `simple-pdf-processing-pipeline` run succeeded
- Your LiteLLM API key (shown on the lab instructions page)

## Participant steps

### 1. Clone this repo into your workbench

In JupyterLab: **Terminal**, then run:

```bash
cd /opt/app-root/src
git clone -b extended/knowledge-base https://github.com/rajiv-ranjan/hello-chris-rag-pipeline.git rag-extended
```

Open `rag-extended/lab-content/extended/` in the file browser. This is a separate folder from the lab's own `hello-chris-rag-pipeline` clone, so nothing in the original lab changes.

### 2. Load your PDFs into the knowledge base

**Option A (dashboard):** right-click `docling_json_to_milvus_pipeline.yaml`, then **Download**. In the OpenShift AI dashboard go to **Pipelines → Import pipeline**, name it `docling-json-to-milvus`, and upload the file. Then use **Create run** and keep all defaults.

**Option B (notebook):** in the notebook, set `RUN_PIPELINE = True` in the last code cell and run it.

The defaults work as-is in the workshop:

| Parameter | Default | Meaning |
|---|---|---|
| `artifact_bucket` | *(empty)* | Empty means use your namespace name, which is your DSPA bucket |
| `docling_json_key` | *(empty)* | Empty means **sweep** every Docling JSON in your project. Set it to one S3 key to ingest a single document. |
| `milvus_host` / `milvus_port` | `vectordb-milvus` / `19530` | Your Milvus |
| `collection_name` | `knowledge_base` | Target collection (created if missing, never dropped) |
| `embedding_model` | `sentence-transformers/all-MiniLM-L6-v2` | Must match the model used at query time |
| `max_tokens` | `256` | Maximum chunk size in tokens |

Re-running is safe: chunk IDs are derived from the PDF's content hash, so the same PDF is **updated, not duplicated**. Upload more PDFs (module 3), then re-run to add them.

### 3. Run the notebook

Open `04-01-kb-and-incidents-rag.ipynb` and run the cells in order. Enter your LiteLLM key when prompted, or set it in the environment variable `LITELLM_API_KEY`. To try another model, change `MODEL_NAME` (the options are listed in the comment above it), or call `ask("...", model="qwen3-14b")`.

## Instructor notes / known issues

- **KFP caching:** pipeline runs with the same inputs are cached. Re-running the module 2 `servicenow-ticket-ingestion` pipeline from the dashboard can finish "Succeeded" without executing anything, and therefore without rebuilding Milvus. To force a real run, submit the YAML with caching disabled:
  `kfp.Client(...).create_run_from_pipeline_package("<path>/lab-content/3.5/api_to_milvus_pipeline.yaml", arguments={...}, enable_caching=False)`.
  The pipeline in this folder disables caching on its own tasks.
- **Milvus etcd fills up:** the lab's Milvus etcd (`vectordb-etcd`) runs without auto-compaction and reaches its 2 GB quota after roughly 16 hours. Every write then fails with `etcdserver: mvcc: database space exceeded`. One-off fix per user namespace:
  ```bash
  oc exec -n <user> vectordb-etcd-0 -- sh -c 'R=$(etcdctl endpoint status -w json | sed -E "s/.*\"revision\":([0-9]+).*/\1/"); etcdctl compact $R --physical; etcdctl defrag --command-timeout=120s; etcdctl alarm disarm'
  ```
  Milvus may restart once while this runs. The permanent fix is `ETCD_AUTO_COMPACTION_MODE=revision`, `ETCD_AUTO_COMPACTION_RETENTION=1000` and `ETCD_QUOTA_BACKEND_BYTES=4294967296` on the etcd StatefulSet in `services/milvus/deployment.yaml`. That is the same setting the upstream Milvus Helm chart uses.
- **Milvus after a cluster stop/start:** in testing, `servicenow_incidents` was stuck at "Loading 50%" after the cluster resumed, because its segment files were missing from the shared MinIO `milvus` bucket. Re-running the module 2 pipeline **without cache** (see above) rebuilds it. Check this before a session with `utility.load_state("servicenow_incidents")`.
- **Same file name, new content:** a re-uploaded PDF whose content changed is stored as a new document; the old version's chunks stay. Drop the collection to start clean: `utility.drop_collection("knowledge_base")`.
- The pipeline reuses the image `quay.io/cnuland/docling-pipeline:latest` (pre-pulled on all nodes). It already contains docling, pymilvus and sentence-transformers. The first run downloads the embedding model from Hugging Face, so the cluster needs internet access, as the rest of the lab already does.
