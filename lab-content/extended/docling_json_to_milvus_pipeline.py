"""
Docling JSON -> Milvus `knowledge_base` ingestion pipeline (lab extension).

Module 3 of the workshop ("Event-Driven PDF Ingestion") stops after Docling has
parsed the uploaded PDF: the result is saved only as a KFP artifact
(`docling_output_json`) in the Data Science Pipelines bucket on MinIO.

This pipeline adds the missing step. It:
  1. collects one or all `docling_output_json` artifacts produced by the
     `pdf-to-docling-debug-pipeline` runs in the user's namespace, and
  2. chunks them with Docling's HybridChunker, embeds every chunk with
     all-MiniLM-L6-v2 (the same 384-dim model used for `servicenow_incidents`),
     and upserts the chunks into the Milvus collection `knowledge_base`.

Nothing in the original lab is modified; this is a separate pipeline.

Compile (from this folder):
    uv run --no-project --python 3.11 --with kfp==2.13.0 docling_json_to_milvus_pipeline.py
"""

from kfp import compiler, dsl
from kfp.dsl import Artifact, Input, Output

# Same image as the module 3 PDF pipeline. It is pre-pulled on every node and
# already contains docling, docling-core (HybridChunker), pymilvus,
# sentence-transformers and boto3, so no extra image needs to be built.
BASE_IMAGE = "quay.io/cnuland/docling-pipeline:latest"


@dsl.component(base_image=BASE_IMAGE)
def collect_docling_json(
    s3_endpoint_url: str,
    s3_access_key: str,
    s3_secret_key: str,
    artifact_bucket: str,
    source_prefix: str,
    docling_json_key: str,
    docling_bundle: Output[Artifact],
) -> int:
    """Gather Docling JSON artifacts from the DSPA bucket into one JSONL bundle.

    - docling_json_key empty  -> sweep: every `docling_output_json` under source_prefix
    - docling_json_key set    -> only that object
    - artifact_bucket empty   -> use the pod's namespace (the DSPA bucket is named after the user)
    """
    import json
    import logging
    import re

    import boto3

    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

    if not artifact_bucket:
        with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace") as f:
            artifact_bucket = f.read().strip()
    logging.info(f"Artifact bucket: {artifact_bucket}")

    s3 = boto3.client(
        "s3",
        endpoint_url=s3_endpoint_url,
        aws_access_key_id=s3_access_key,
        aws_secret_access_key=s3_secret_key,
    )

    if docling_json_key:
        keys = [docling_json_key]
    else:
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=artifact_bucket, Prefix=source_prefix):
            keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith("/docling_output_json")]
    logging.info(f"Found {len(keys)} Docling JSON artifact(s)")

    def original_filename(key: str) -> str:
        """Docling names every document 'downloaded_pdf'. Recover the real file name
        from the sibling download step's executor log in the same run
        (it logs 'Attempting to download s3://<bucket>/<key>')."""
        parts = key.split("/")
        run_prefix = "/".join(parts[:2]) + "/download-pdf-from-s3/"
        try:
            for obj in s3.list_objects_v2(Bucket=artifact_bucket, Prefix=run_prefix).get("Contents", []):
                if obj["Key"].endswith("/executor-logs"):
                    log = s3.get_object(Bucket=artifact_bucket, Key=obj["Key"])["Body"].read().decode("utf-8", "ignore")
                    m = re.search(r"Attempting to download s3://([^/\s]+)/(\S+)", log)
                    if m:
                        return m.group(2)
        except Exception as e:  # best effort only
            logging.warning(f"Could not resolve original file name for {key}: {e}")
        return f"run-{parts[1] if len(parts) > 1 else 'unknown'}"

    count = 0
    with open(docling_bundle.path, "w", encoding="utf-8") as out:
        for key in keys:
            try:
                obj = s3.get_object(Bucket=artifact_bucket, Key=key)
                doc = json.loads(obj["Body"].read())
            except Exception as e:
                logging.error(f"Skipping {key}: {e}")
                continue
            source_file = original_filename(key)
            logging.info(f"Collected {key} (source file: {source_file})")
            out.write(json.dumps({
                "s3_key": key,
                "source_file": source_file,
                "last_modified": obj["LastModified"].isoformat(),  # used to keep the newest of identical uploads
                "document": doc,
            }, ensure_ascii=False) + "\n")
            count += 1

    logging.info(f"Bundled {count} document(s)")
    return count


@dsl.component(base_image=BASE_IMAGE)
def ingest_to_knowledge_base(
    docling_bundle: Input[Artifact],
    milvus_host: str,
    milvus_port: str,
    collection_name: str,
    embedding_model: str,
    max_tokens: int,
) -> int:
    """Chunk Docling documents, embed the chunks and upsert them into Milvus.

    The collection is created if missing and never dropped. Chunk IDs are derived
    from the PDF's binary hash + chunk index, so re-ingesting the same PDF updates
    its rows instead of duplicating them.

    Identical content uploaded more than once (e.g. under two file names) is
    ingested once: the newest upload wins. This matters because Milvus does not
    de-duplicate primary keys inside a single upsert batch - duplicates in one
    batch would be stored twice (visible to search and count(*), hidden from query).
    """
    import os

    # OpenShift runs with a random UID and a read-only HOME: send model caches to /tmp.
    os.environ["HOME"] = "/tmp"
    os.environ["HF_HOME"] = "/tmp/huggingface"
    os.environ["SENTENCE_TRANSFORMERS_HOME"] = "/tmp/sentence-transformers"

    import hashlib
    import json
    import logging

    from docling_core.transforms.chunker.hybrid_chunker import HybridChunker
    from docling_core.types.doc import DoclingDocument
    from pymilvus import Collection, CollectionSchema, DataType, FieldSchema, connections, utility
    from sentence_transformers import SentenceTransformer

    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

    def clip(value: str, max_bytes: int) -> str:
        """Milvus VARCHAR max_length is counted in bytes; trim on a UTF-8 boundary."""
        return value.encode("utf-8")[:max_bytes].decode("utf-8", "ignore")

    # ---- Chunking + embedding -------------------------------------------------
    try:  # docling-core >= 2.29 tokenizer API
        from docling_core.transforms.chunker.tokenizer.huggingface import HuggingFaceTokenizer

        chunker = HybridChunker(
            tokenizer=HuggingFaceTokenizer.from_pretrained(model_name=embedding_model, max_tokens=max_tokens),
            merge_peers=True,
        )
    except ImportError:  # older docling-core
        chunker = HybridChunker(tokenizer=embedding_model, max_tokens=max_tokens, merge_peers=True)

    model = SentenceTransformer(embedding_model, device="cpu")
    embedding_dim = model.get_sentence_embedding_dimension()
    logging.info(f"Embedding model {embedding_model} loaded (dim={embedding_dim})")

    with open(docling_bundle.path, encoding="utf-8") as f:
        items = [json.loads(line) for line in f]
    items.sort(key=lambda it: it.get("last_modified", ""), reverse=True)  # newest first

    rows = {}  # chunk_id -> (chunk_id, source_file, s3_key, headings, pages, text); dict = no duplicate IDs
    seen_hashes = {}  # doc_hash -> source_file already ingested in this run
    for item in items:
        doc = DoclingDocument.model_validate(item["document"])
        doc_hash = str(doc.origin.binary_hash) if doc.origin else hashlib.sha1(item["s3_key"].encode()).hexdigest()
        if doc_hash in seen_hashes:
            logging.warning(f"Skipping {item['source_file']} ({item['s3_key']}): identical content to the "
                            f"newer upload {seen_hashes[doc_hash]} - ingested once under that name")
            continue
        seen_hashes[doc_hash] = item["source_file"]
        n = 0
        for i, chunk in enumerate(chunker.chunk(dl_doc=doc)):
            text = chunker.contextualize(chunk=chunk)  # headings + chunk text
            if not text.strip():
                continue
            pages = sorted({p.page_no for it in chunk.meta.doc_items for p in (it.prov or [])})
            chunk_id = hashlib.sha1(f"{doc_hash}:{i}".encode()).hexdigest()
            rows[chunk_id] = (
                chunk_id,
                clip(item["source_file"], 512),
                clip(item["s3_key"], 1024),
                clip(" > ".join(chunk.meta.headings or []), 1024),
                clip(",".join(map(str, pages)), 256),
                clip(text, 8192),
            )
            n += 1
        logging.info(f"{item['source_file']}: {n} chunk(s)")

    rows = list(rows.values())
    if not rows:
        logging.warning("Nothing to ingest.")
        return 0

    embeddings = model.encode([r[5] for r in rows], show_progress_bar=False).tolist()

    # ---- Milvus ---------------------------------------------------------------
    connections.connect("default", host=milvus_host, port=milvus_port)
    logging.info(f"Connected to Milvus at {milvus_host}:{milvus_port}")

    if not utility.has_collection(collection_name):
        schema = CollectionSchema(
            [
                FieldSchema(name="chunk_id", dtype=DataType.VARCHAR, is_primary=True, auto_id=False, max_length=64),
                FieldSchema(name="source_file", dtype=DataType.VARCHAR, max_length=512),
                FieldSchema(name="s3_key", dtype=DataType.VARCHAR, max_length=1024),
                FieldSchema(name="headings", dtype=DataType.VARCHAR, max_length=1024),
                FieldSchema(name="pages", dtype=DataType.VARCHAR, max_length=256),
                FieldSchema(name="text", dtype=DataType.VARCHAR, max_length=8192),
                FieldSchema(name="embedding", dtype=DataType.FLOAT_VECTOR, dim=embedding_dim),
            ],
            "Knowledge base: Docling-parsed PDF chunks for RAG",
        )
        collection = Collection(collection_name, schema)
        # Same index as servicenow_incidents (lab module 2).
        collection.create_index("embedding", {"metric_type": "L2", "index_type": "IVF_FLAT", "params": {"nlist": 128}})
        logging.info(f"Created collection '{collection_name}'")
    else:
        collection = Collection(collection_name)
        logging.info(f"Using existing collection '{collection_name}'")

    ids, sources, keys, headings, pages, texts = map(list, zip(*rows))
    collection.upsert([ids, sources, keys, headings, pages, texts, embeddings])
    collection.flush()
    collection.load()
    logging.info(f"Upserted {len(ids)} chunk(s); collection now has {collection.num_entities} entities")
    return len(ids)


@dsl.pipeline(
    name="docling-json-to-milvus",
    description="Chunk + embed Docling JSON outputs of the PDF pipeline and upsert them into the Milvus 'knowledge_base' collection.",
)
def docling_json_to_milvus_pipeline(
    s3_endpoint_url: str = "http://minio.minio.svc.cluster.local:9000",
    s3_access_key: str = "minio",
    s3_secret_key: str = "minio123",
    artifact_bucket: str = "",
    source_prefix: str = "pdf-to-docling-debug-pipeline/",
    docling_json_key: str = "",
    milvus_host: str = "vectordb-milvus",
    milvus_port: str = "19530",
    collection_name: str = "knowledge_base",
    embedding_model: str = "sentence-transformers/all-MiniLM-L6-v2",
    max_tokens: int = 256,
):
    collect = collect_docling_json(
        s3_endpoint_url=s3_endpoint_url,
        s3_access_key=s3_access_key,
        s3_secret_key=s3_secret_key,
        artifact_bucket=artifact_bucket,
        source_prefix=source_prefix,
        docling_json_key=docling_json_key,
    )
    collect.set_display_name("Collect Docling JSON from S3")
    collect.set_caching_options(False)  # always re-scan the bucket for new PDFs

    ingest = ingest_to_knowledge_base(
        docling_bundle=collect.outputs["docling_bundle"],
        milvus_host=milvus_host,
        milvus_port=milvus_port,
        collection_name=collection_name,
        embedding_model=embedding_model,
        max_tokens=max_tokens,
    )
    ingest.set_display_name("Chunk, embed and upsert into knowledge_base")
    ingest.set_caching_options(False)
    ingest.set_memory_limit("4Gi")
    ingest.set_cpu_limit("2")


if __name__ == "__main__":
    compiler.Compiler().compile(
        pipeline_func=docling_json_to_milvus_pipeline,
        package_path="docling_json_to_milvus_pipeline.yaml",
    )
    print("Pipeline compiled to docling_json_to_milvus_pipeline.yaml")
