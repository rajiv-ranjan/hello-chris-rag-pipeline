# Extended lab: PDF knowledge base + incident history RAG

An add-on to the *Building Intelligent Applications with Python and RAG* workshop. It changes no existing lab file; everything lives in this folder. It also records the environment problems found while testing the lab, with steps to fix and verify each one (see [Known problems](#known-problems-diagnose--fix--verify)).

## Why

Module 3 (event-driven PDF ingestion) parses an uploaded PDF with Docling, but the pipeline **stops at a JSON artifact** in the Data Science Pipelines bucket (`s3://<user>/pdf-to-docling-debug-pipeline/.../docling_output_json`). Nothing from the PDF reaches Milvus, so the RAG notebook (3.8) can only answer from ServiceNow incidents.

This extension adds the missing step and a notebook that uses both sources.

### Ingestion: how data reaches each Milvus collection

Green boxes are this extension; everything else is the existing lab. Solid arrows are the data flow. Dotted arrows are the optional clean-up done by notebook 04-02.

```mermaid
flowchart LR
    subgraph M3["Module 3 · event-driven PDF ingestion (existing lab)"]
        UP(["Upload PDF"]) --> INBOX[("MinIO<br/>userN-pdf-inbox")]
        INBOX -- "webhook<br/>PUT *.pdf" --> BRIDGE["minio-event-bridge<br/>builds CloudEvent"]
        BRIDGE -- "HTTP POST" --> BROKER{{"Knative Kafka Broker"}}
        BROKER -- "Trigger" --> KFPTRIG["kfp-s3-trigger<br/>Knative Service"]
        KFPTRIG -- "start run on<br/>userN DSPA" --> PDFPIPE["KFP: simple-pdf-processing-pipeline<br/>download → Docling parse"]
        PDFPIPE --> ART[("DSPA bucket userN<br/>docling_output_json")]
    end

    subgraph EXT["Extension · lab-content/extended"]
        INGEST["KFP: docling-json-to-milvus<br/>collect → chunk → embed → upsert"]
        MANAGE["04-02 notebook<br/>manage knowledge base"]
    end

    subgraph M2["Module 2 · API ingestion (existing lab)"]
        API["Mock ServiceNow API"] --> APIPIPE["KFP: api-to-milvus pipeline<br/>fetch → embed → insert"]
    end

    subgraph MILVUS["Milvus · vectordb-milvus (userN)"]
        KB[("knowledge_base<br/>PDF chunks")]
        INC[("servicenow_incidents<br/>past tickets")]
    end

    ART -- "sweep all<br/>Docling JSON" --> INGEST --> KB
    APIPIPE --> INC
    MANAGE -. "delete document /<br/>version / all" .-> KB
    MANAGE -. "option E:<br/>delete sources" .-> ART

    classDef ext fill:#e8f4ea,stroke:#2e7d32,color:#1b3d1f
    classDef store fill:#eef2fb,stroke:#3f51b5,color:#1a237e
    class INGEST,MANAGE ext
    class INBOX,ART,KB,INC store
```

### Query time: what notebook 04-01 does for each question

The knowledge base is searched first (the primary source of truth), then the incident history (precedent). Both results go into separate, labelled sections of one prompt.

```mermaid
sequenceDiagram
    autonumber
    actor U as Participant
    participant NB as 04-01 notebook
    participant EM as Embedding model<br/>all-MiniLM-L6-v2
    participant KB as Milvus<br/>knowledge_base
    participant IN as Milvus<br/>servicenow_incidents
    participant LLM as LLM via LiteLLM MaaS<br/>granite-4-0-h-tiny / qwen3-14b

    U->>NB: question
    NB->>EM: embed question
    EM-->>NB: 384-dim vector
    NB->>KB: similarity search (top-k)
    KB-->>NB: PDF chunks + source_file, pages
    NB->>IN: similarity search (top-k)
    IN-->>NB: incidents + incident_pk, resolution
    NB->>LLM: system prompt + KNOWLEDGE BASE + INCIDENT HISTORY + question
    LLM-->>NB: streamed answer
    NB-->>U: answer citing documents and incident numbers
```

<details>
<summary>Plain-text version (for viewers without Mermaid support)</summary>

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

</details>

## Contents

| File | What it is |
|---|---|
| `docling_json_to_milvus_pipeline.py` | KFP v2 source. Two steps: **collect** Docling JSON artifacts from the DSPA bucket, then **chunk** (Docling `HybridChunker`), **embed** (`all-MiniLM-L6-v2`, 384-d, the same model as `servicenow_incidents`) and **upsert** into Milvus `knowledge_base`. |
| `docling_json_to_milvus_pipeline.yaml` | Compiled pipeline. Import it in the OpenShift AI dashboard. |
| `04-01-kb-and-incidents-rag.ipynb` | Notebook: retrieve from `knowledge_base`, then from `servicenow_incidents`, then generate one cited answer with the LLM. Model names are listed in a comment so you can switch easily. |
| `04-02-manage-knowledge-base.ipynb` | Notebook: list what is in `knowledge_base`, then delete **one document**, **one version** of a document, **all chunks** (keep the collection) or **drop** the collection. Optionally delete the sources too, so the next pipeline sweep does not re-add them. **Option F is a one-step reset**: all vectors plus all PDF-related files in S3. Preview (`DRY_RUN = True`) by default. |
| `git-cheat-sheet-1.pdf`, `rhacs-reference-5-0-pdf.pdf` | Sample documents for the knowledge base: a 2-page Git CLI cheat sheet and the 76-page Red Hat Advanced Cluster Security `roxctl` reference. The questions in notebook 04-01 are answered from these. |
| `ops/healthcheck.sh` | Read-only health check for one user namespace: etcd quota, pods, Milvus collections, event chain. |
| `ops/milvus-etcd-compactor.yaml` | CronJob that keeps the Milvus etcd under its quota (problem P2). |
| `ops/rebuild_servicenow_incidents.py` | Rebuilds the module 2 collection with the KFP cache bypassed (problems P3 and P4). |

> The collection is named `knowledge_base` (underscore) because Milvus collection names allow only letters, digits and `_`.

## Prerequisites (in the workshop environment)

- Module 2 completed: `servicenow_incidents` populated
- Module 3 completed: the event-driven PDF flow works (upload to `<user>-pdf-inbox` starts a `simple-pdf-processing-pipeline` run). Step 2a uploads the sample PDFs.
- Your LiteLLM API key (shown on the lab instructions page)
- The instructor has run the [pre-session checklist](#pre-session-checklist-instructor)

## Participant steps

### 1. Clone this repo into your workbench

In JupyterLab: **Terminal**, then run:

```bash
cd /opt/app-root/src
git clone https://github.com/rajiv-ranjan/hello-chris-rag-pipeline.git rag-extended
```

Open `rag-extended/lab-content/extended/` in the file browser. This is a separate folder from the lab's own `hello-chris-rag-pipeline` clone, so nothing in the original lab changes.

### 2. Load the sample PDFs into the knowledge base

#### 2a. Upload the sample PDFs (module 3 event flow)

In JupyterLab, right-click `git-cheat-sheet-1.pdf` and `rhacs-reference-5-0-pdf.pdf`, then **Download**. Upload both to your `<user>-pdf-inbox` bucket in the MinIO console, exactly as in module 3.2. Each upload starts one `simple-pdf-processing-pipeline` run (experiment *S3 Triggered PDF Runs*). Wait until both have **Succeeded**: about 2 minutes for the cheat sheet and about 4 minutes for the 76-page RHACS reference.

You can also upload both from a workbench Terminal:
```bash
cd /opt/app-root/src/rag-extended/lab-content/extended
python3 -c "
import boto3
ns = open('/var/run/secrets/kubernetes.io/serviceaccount/namespace').read().strip()
s3 = boto3.client('s3', endpoint_url='http://minio.minio.svc.cluster.local:9000', aws_access_key_id='minio', aws_secret_access_key='minio123')
for f in ['git-cheat-sheet-1.pdf', 'rhacs-reference-5-0-pdf.pdf']:
    s3.upload_file(f, f'{ns}-pdf-inbox', f); print('uploaded', f)"
```

#### 2b. Run the ingestion pipeline

**Option A (dashboard):** right-click `docling_json_to_milvus_pipeline.yaml`, then **Download**. In the OpenShift AI dashboard go to **Pipelines → Import pipeline**, name it `docling-json-to-milvus`, and upload the file. Then use **Create run** and keep all defaults. If you imported an earlier copy of this pipeline, upload the current file as a **new version** (pipeline → *Upload new version*); runs use the version you select.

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

The notebook uses these sample questions (verified answers from `granite-4-0-h-tiny`):

| Question | Answered from | Expected answer |
|---|---|---|
| *Can you tell me how to clone a git repo, as I'm getting errors from Git repo?* | `git-cheat-sheet-1.pdf` (top chunk: "Clone an existing repo: `git clone <url>`") | `git clone <url>` with an example |
| *How to scan a image using roxctl command?* | `rhacs-reference-5-0-pdf.pdf`, pages 24–26 (*Image scanning by using the roxctl CLI*) | `roxctl image scan --image=<registry>/<image>` with options such as `--cluster`, `--output`, `--retries` |

More questions are listed in a comment in the notebook. For these questions the incident history returns only distant, unrelated tickets (L2 distance ≈ 1.9). That is expected, and the model is told not to invent a connection.

### 4. (Optional) Remove documents from the knowledge base

Open `04-02-manage-knowledge-base.ipynb`. The first cell lists every document in `knowledge_base` with its chunk count and its versions (`s3_key`). Then choose an option:

| Option | Use it to | Set |
|---|---|---|
| **A. Delete one document** | Remove every chunk of one PDF | `DOCUMENT = "<file name>"` |
| **B. Delete one version** | Remove an outdated upload of a file name that was uploaded more than once (see P6) | `VERSION_S3_KEY = "<s3_key from the list>"` |
| **C. Empty the collection** | Remove all chunks but keep the collection, schema and index | |
| **D. Drop the collection** | Remove the collection entirely; the next pipeline run recreates it | |
| **E. Forget the sources** (optional, after A–D) | Delete the Docling JSON artifacts, and optionally the PDFs (`ALSO_DELETE_PDFS = True`), for what you just deleted | |
| **F. Reset everything** | Return the project to "no PDFs uploaded yet" in one step: empty `knowledge_base` (or drop it with `DROP_COLLECTION = True`), and delete everything under `s3://<user>/pdf-to-docling-debug-pipeline/` and `s3://<user>/docling-json-to-milvus/`, plus all PDFs in `<user>-pdf-inbox`. Optionally (`ALSO_DELETE_RUNS = True`) also delete the runs in the experiments *S3 Triggered PDF Runs* and *Knowledge Base Ingestion*. `servicenow_incidents` and the module 2 pipeline files are not touched. | |

Every option runs in **preview** first (`DRY_RUN = True`). Set `DRY_RUN = False` and run the cell again to delete. The last two cells verify the result: what is left in `knowledge_base`, and which Docling artifacts the next sweep would ingest.

Option F prints a reset plan (chunk count, object counts per S3 location, PDF names, and run count if enabled), then a final check:
```
🧹 Reset done. knowledge_base: 0 | PDF-related S3 objects left: 0 | runs deleted: N
✅ Clean
```
To start again afterwards, upload PDFs (step 2a) and re-run the ingestion pipeline (step 2b).

> **Important:** deleting chunks from Milvus does not delete the pipeline's input. The `docling-json-to-milvus` sweep re-ingests every Docling JSON still in your pipelines bucket, so a document deleted with A–D **comes back on the next run** unless you also run option E. Option E works on what you deleted in the same notebook session. Deleting from S3 cannot be undone.

---

## Pre-session checklist (instructor)

Run from a laptop with `oc` logged in as cluster-admin. Repeat for every attendee namespace (`user1` … `userN`).

```bash
cd lab-content/extended/ops
for NS in $(oc get ns -o name | grep -oE 'user[0-9]+$'); do
  oc apply -n "$NS" -f milvus-etcd-compactor.yaml   # P2: prevent etcd from filling up
  ./healthcheck.sh "$NS" || echo ">>> $NS needs attention"
done
```

What a healthy namespace looks like:

```
== user1: Milvus etcd (P2)
OK   no etcd alarm
OK   etcd dbSize=355 MiB, inUse=18 MiB (quota 2048 MiB)
OK   compactor CronJob present (last run: ...)
== user1: pods
OK   app.kubernetes.io/name=etcd ready
OK   app.kubernetes.io/name=milvus ready
OK   app=my-workbench ready
== user1: Milvus collections (P3)
OK   servicenow_incidents: rows=4 state=Loaded
OK   knowledge_base: rows=5 state=Loaded
== shared event chain (module 3)
OK   Knative trigger ready
OK   kfp-s3-trigger ready
OK   minio-event-bridge ready
```

Before attendees reach module 2, `servicenow_incidents` and `knowledge_base` show as `WARN ... missing`; that is expected. For any `FAIL`, use the matching problem below.

---

## Known problems: diagnose → fix → verify

All of these were observed on a live workshop cluster (RHDP, OpenShift AI, Milvus 2.3.10) on 2026-12-26.

| # | Problem | Impact | Severity |
|---|---|---|---|
| P1 | Module 3 PDF pipeline never writes to Milvus | PDFs are not searchable by RAG | Design gap (fixed by this folder) |
| P2 | Milvus etcd fills its 2 GB quota after about 4 h | **All Milvus writes fail**; Milvus may restart | High |
| P3 | A collection is stuck at "Loading" after a cluster stop/start | RAG notebook queries fail | High |
| P4 | Re-running a pipeline from the dashboard is a cache hit | "Succeeded" but nothing was rebuilt | Medium (misleading) |
| P5 | Lab text and deployed setup differ | Confusing explanations | Low |
| P6 | Re-uploading a changed PDF with the same name keeps old chunks | Stale answers | Low |
| P7 | The same PDF content uploaded under two names was stored twice (fixed in the pipeline) | Duplicate search hits; deleted names reappear in results | Medium |

### P1: Module 3 PDF pipeline never writes to Milvus

**Symptom.** After uploading a PDF in module 3, only `servicenow_incidents` exists in Milvus. The RAG notebook knows nothing about the PDF.

**Cause.** `lab-content/2.1/simple-pdf-processing-pipeline.yaml` (internal name `pdf-to-docling-debug-pipeline`) has only two steps: `download-pdf-from-s3` and `process-pdf-with-docling`. The Docling output is saved as a KFP artifact in `s3://<user>/pdf-to-docling-debug-pipeline/<run>/process-pdf-with-docling/<id>/docling_output_json`, and no step chunks, embeds or inserts it. The image (`quay.io/cnuland/docling-pipeline`) already contains `pymilvus` and `sentence-transformers`; the code simply never uses them.

**Fix.** Run the `docling-json-to-milvus` pipeline from this folder (participant step 2).

**Verify.**
```bash
oc exec -n <user> my-workbench-0 -c my-workbench -- python3 -c "
from pymilvus import MilvusClient
c = MilvusClient(uri='http://vectordb-milvus:19530')
print(c.get_collection_stats('knowledge_base'), c.get_load_state('knowledge_base'))
print(c.query('knowledge_base', filter='chunk_id != \"\"', output_fields=['source_file','pages'], limit=10))"
```
Expected: `row_count` > 0, state `Loaded`, and `source_file` values matching the PDF names you uploaded.

### P2: Milvus etcd fills its quota (`mvcc: database space exceeded`)

**Symptom.** Pipeline steps or notebooks that write to Milvus fail with:
```
MilvusException: (code=65535, message=etcdserver: mvcc: database space exceeded)
```
`./ops/healthcheck.sh <user>` shows `etcd alarm active: ... alarm:NOSPACE` or `dbSize` near 2048 MiB.

**Cause.** The lab's etcd StatefulSet (`services/milvus/deployment.yaml`, image `milvusdb/etcd:3.5.5-r4`) runs **without auto-compaction**. Milvus writes about 200 etcd revisions per second (time ticks, sessions, checkpoints), adding roughly **500 MB of history per hour**. At the 2 GB default quota etcd raises a `NOSPACE` alarm and becomes read-only, so a clean etcd fills in about **4 hours**. The upstream Milvus Helm chart avoids this by enabling auto-compaction.

**Prevent (recommended, before every session).** Install the compactor CronJob in each user namespace. Every 15 minutes it compacts etcd history; it never defragments, so Milvus is not disturbed. The file size stops growing because new writes reuse the freed space.
```bash
oc apply -n <user> -f ops/milvus-etcd-compactor.yaml
oc create job -n <user> --from=cronjob/milvus-etcd-compactor etcd-compact-now   # optional: run once now
oc logs -n <user> job/etcd-compact-now
```
ArgoCD does not prune this CronJob, because it is not part of any ArgoCD application.

**Recover (alarm already raised).** Compaction alone does not clear the alarm, because the database file is still over the quota. A defragment is needed as well:
```bash
NS=<user>
oc exec -n $NS vectordb-etcd-0 -- sh -c '
  R=$(etcdctl endpoint status -w json | sed -E "s/.*\"revision\":([0-9]+).*/\1/")
  etcdctl compact $R --physical --command-timeout=300s
  etcdctl defrag --command-timeout=300s
  etcdctl alarm disarm
  etcdctl alarm list; etcdctl endpoint status -w table'
```
- If `compact` prints `context deadline exceeded`, the compaction is still running on the server. Wait 30 seconds and run `etcdctl defrag` again.
- Defragmenting a 2 GB database blocks etcd for a while. **Milvus may lose its etcd lease and restart once**, which is expected. Wait until it is ready again: `oc get pods -n $NS -l app.kubernetes.io/name=milvus -w`.
- Then install the CronJob (above) so the problem does not come back.

**Verify.**
- `./ops/healthcheck.sh <user>` shows `no etcd alarm`, `dbSize` well below 2048 MiB, and `compactor CronJob present`.
- Measure twice, about 10 minutes apart: `dbSize` should stay flat while `dbSizeInUse` stays small.
  ```bash
  oc exec -n <user> vectordb-etcd-0 -- etcdctl endpoint status -w json | grep -oE '"dbSize(InUse)?":[0-9]+'
  ```
- If Milvus restarted, check P3.

**Permanent fix (upstream, untested here).** Add `ETCD_AUTO_COMPACTION_MODE=revision`, `ETCD_AUTO_COMPACTION_RETENTION=1000` and `ETCD_QUOTA_BACKEND_BYTES=4294967296` to the etcd container in `services/milvus/deployment.yaml`. On RHDP clusters the per-user Milvus is deployed by the ArgoCD app `<user>-milvus` with self-heal enabled, pointing at the upstream `cnuland/hello-chris-rag-pipeline` repo. The change therefore has to land in that repo, or in a fork that the automation points to. A manual patch on the cluster may be reverted.

### P3: A collection is stuck at "Loading" after a cluster stop/start

**Symptom.** `get_load_state('servicenow_incidents')` returns `Loading` with `progress: 50` and never finishes. Queries fail with `collection not loaded`. The Milvus log repeats:
```
failed to read files/stats_log/<collection>/<partition>/<segment>/100/1: NoSuchKey
```

**Cause (observed, root cause not confirmed).** Milvus keeps segment files in the shared MinIO bucket `milvus` (path `files/`). After the cluster was stopped and resumed, that bucket was empty, although the etcd metadata still referenced the files. While Milvus keeps running it serves the data from memory. After any Milvus restart (cluster resume, P2 recovery) it cannot reload the collection. The other MinIO buckets kept their data.

**Fix.** Rebuild the affected collection.
- **`servicenow_incidents`:** run the module 2 pipeline **with the cache bypassed** (see P4):
  ```bash
  oc exec -i -n <user> my-workbench-0 -c my-workbench -- python3 - < ops/rebuild_servicenow_incidents.py
  ```
  You can also run it from a workbench Terminal with `python3 ops/rebuild_servicenow_incidents.py`. It drops and recreates the collection from the mock API (4 incidents).
- **`knowledge_base`:** drop the collection, then re-run `docling-json-to-milvus` (participant step 2). The Docling JSON artifacts are still in the DSPA bucket, so nothing is lost.
  ```bash
  oc exec -n <user> my-workbench-0 -c my-workbench -- python3 -c "from pymilvus import MilvusClient; MilvusClient(uri='http://vectordb-milvus:19530').drop_collection('knowledge_base')"
  ```

**Verify.** `./ops/healthcheck.sh <user>` shows `OK servicenow_incidents: rows=4 state=Loaded` (and the same for `knowledge_base`). The collection ID changes, which confirms it really was recreated:
```bash
oc exec -n <user> my-workbench-0 -c my-workbench -- python3 -c "
from pymilvus import MilvusClient; c = MilvusClient(uri='http://vectordb-milvus:19530')
print(c.describe_collection('servicenow_incidents')['collection_id'])"
```
To confirm data is being persisted now, check that MinIO bucket `milvus` contains objects:
```bash
oc exec -n <user> my-workbench-0 -c my-workbench -- python3 -c "
import boto3; s3 = boto3.client('s3', endpoint_url='http://minio.minio.svc.cluster.local:9000', aws_access_key_id='minio', aws_secret_access_key='minio123')
print(s3.list_objects_v2(Bucket='milvus').get('KeyCount'))"
```

### P4: Re-running a pipeline from the dashboard is a cache hit

**Symptom.** A re-run of `servicenow-ticket-ingestion` (module 2) shows **Succeeded** within seconds, but Milvus is unchanged. Only `...-system-dag-driver-*` and `...-system-container-driver-*` pods appear; there are **no `...-system-container-impl-*` pods**.

**Cause.** The lab's compiled pipelines leave KFP step caching on (`cachingOptions: {}`). With the same inputs, KFP reuses the previous outputs and skips execution. Passing `enable_caching=False` to `kfp.Client().run_pipeline(pipeline_id=...)` has **no effect** on an already-uploaded pipeline. It only works when you submit the YAML file itself.

**Fix.** Submit the pipeline file with caching disabled, as `ops/rebuild_servicenow_incidents.py` does:
```python
client.create_run_from_pipeline_package("<path>/api_to_milvus_pipeline.yaml", arguments={...}, enable_caching=False)
```
The `docling-json-to-milvus` pipeline in this folder disables caching on its own tasks, so its dashboard re-runs always execute.

**Verify.** `impl` pods exist for the new run, and the collection ID changed (see P3):
```bash
oc get pods -n <user> --sort-by=.metadata.creationTimestamp | grep api-to-milvus | grep impl | tail -2
```

### P5: Lab text and deployed setup differ

These are not errors in the environment, but worth knowing when you explain the architecture:

| Lab text says | What is deployed |
|---|---|
| Solution overview (1.3): a new PDF triggers a pipeline to "process **and index**" it | The pipeline only parses (P1) |
| 3.2 step 3: a Knative **KafkaSource** consumes the event | No KafkaSource. `minio-event-bridge` POSTs the CloudEvent directly to the Kafka-backed Knative Broker (`kafka-broker` in `rag-pipeline-workshop`), and the Trigger `minio-pdf-event-trigger` delivers it to `kfp-s3-trigger`. |
| Pipeline imported as `simple-pdf-processing-pipeline` | Runs appear as `pdf-to-docling-debug-pipeline` (the internal name in the YAML) |

The actual event flow, verified: MinIO webhook → `minio-event-bridge` (CloudEvent `type=s3:ObjectCreated:Put`, `source=urn:minio:s3:::webhook`, extension `bucketname`) → Kafka Broker → Trigger → `kfp-s3-trigger`. That service maps `<user>-pdf-inbox` to `https://ds-pipeline-dspa.<user>.svc.cluster.local:8443`, then looks up the pipeline by display name and starts a run in the experiment "S3 Triggered PDF Runs".

To see this live:
```bash
oc logs -n rag-pipeline-workshop -l app=minio-event-bridge --tail=20
oc logs -n rag-pipeline-workshop -l serving.knative.dev/service=kfp-s3-trigger -c user-container --tail=30
```

### P6: Re-uploading a changed PDF with the same name keeps old chunks

**Cause.** Chunk IDs come from the PDF's content hash. A changed file is a new document, so the old version's chunks stay in `knowledge_base`.

**Fix.** Use `04-02-manage-knowledge-base.ipynb`, **option B**: delete the outdated version by its `s3_key`, then run **option E** so the next sweep does not re-add it. The first cell lists every version with its `s3_key`. The newest version is the one whose `docling_output_json` has the latest `LastModified` in the pipelines bucket. Without the notebook:
```python
MilvusClient(uri="http://vectordb-milvus:19530").delete("knowledge_base", filter='s3_key == "<outdated s3_key>"')
```

**Verify.** The notebook's first cell shows the document with `1 version(s)`. The last cell no longer lists the outdated `s3_key` among the artifacts the next sweep would ingest.

### P7: The same PDF content uploaded under two names was stored twice

**Symptom.** Search (notebook 04-01) returns chunks labelled with a file name that a normal query, or the 04-02 listing, does not show. `count(*)` is higher than the number of chunks listed, and the 04-02 first cell prints `⚠️ N duplicate row(s)`. Seen when `git-cheat-sheet.pdf` and `git-cheat-sheet-1.pdf` (identical bytes) were both uploaded.

**Cause.** Chunk IDs come from the PDF's content hash, so identical files produce identical chunk IDs. The first version of the pipeline sent both documents in **one upsert batch**, and Milvus 2.3 does not de-duplicate primary keys inside a single batch. It stored both rows. `query()` shows one row per ID, but search and `count(*)` see both. Milvus itself works correctly: delete followed by upsert of the same IDs, in separate calls, leaves no duplicates (verified).

**Fix (in the pipeline, already applied).** `docling-json-to-milvus` now ingests identical content **once, under the newest upload's name**. It logs `Skipping <file> ... identical content to the newer upload <file>`, and it de-duplicates chunk IDs before every upsert. To clean up a collection written by the old version: in 04-02, run **option D** (drop), then re-run the current pipeline. If you imported the pipeline in the dashboard earlier, upload the current YAML as a new version first.

**Verify.**
- 04-02 first cell: no duplicate warning.
- `count(*)` equals the number of unique chunk IDs:
  ```bash
  oc exec -n <user> my-workbench-0 -c my-workbench -- python3 -c "
  from pymilvus import MilvusClient; m = MilvusClient(uri='http://vectordb-milvus:19530')
  total = m.query('knowledge_base', filter='', output_fields=['count(*)'], consistency_level='Strong')[0]['count(*)']
  unique = len(m.query('knowledge_base', filter='chunk_id != \"\"', output_fields=['chunk_id'], limit=16384, consistency_level='Strong'))
  print('count(*)', total, 'unique', unique, 'OK' if total == unique else 'DUPLICATES')"
  ```
- The ingestion log of the run lists the skipped duplicate, if there was one.

Note: if you delete the newest name (04-02 option A + E) while the other name's Docling output still exists, the next sweep ingests the content again under the other name.

---

## Background: how the lab code reaches the workbench

The workbench image (`ic-workbench:1.2`) does not contain the lab code. RHDP provisions the lab from `rhpds/lb1768-intelligent-apps-rag-automation` through ArgoCD:

1. The ArgoCD app `bootstrap-tenant-<user>` creates `workspace-<user>` from the Helm chart `tenant/workspace`.
2. That chart creates the Notebook `my-workbench` (StatefulSet, PVC mounted at `/opt/app-root/src`), the DSPA, the PDF-inbox bucket, and a Job **`clone-repo`**.
3. `clone-repo` waits for the workbench pod, then runs `oc exec` into it:
   `git clone https://github.com/cnuland/hello-chris-rag-pipeline.git && git checkout -B main 4427cc1`.

The upstream repo is pinned to a commit, so changes in this fork reach participants only through the separate clone in participant step 1.

## Other notes

- The pipeline reuses the image `quay.io/cnuland/docling-pipeline:latest` (pre-pulled on all nodes). It already contains docling, pymilvus and sentence-transformers. The first run downloads the embedding model from Hugging Face, so the cluster needs internet access, as the rest of the lab already does.
- `docling-json-to-milvus` derives the artifact bucket from the pod's namespace. This works because the lab's DSPA bucket is named after the user (`DataSciencePipelinesApplication.spec.objectStorage.externalStorage.bucket`).
