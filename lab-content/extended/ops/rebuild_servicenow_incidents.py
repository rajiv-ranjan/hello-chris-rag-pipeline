"""Rebuild the module 2 Milvus collection `servicenow_incidents`, bypassing the KFP cache.

See ../README.md, problems P3 and P4. Run it inside the user's workbench:

  - in a workbench Terminal:   python3 rebuild_servicenow_incidents.py
  - or from your laptop:       oc exec -i -n <user> my-workbench-0 -c my-workbench -- python3 - < rebuild_servicenow_incidents.py

It submits the lab's own pipeline file (lab-content/3.5/api_to_milvus_pipeline.yaml from the
lab clone) with caching disabled, so both steps really run. The pipeline drops and recreates
the collection, then re-inserts the incidents from the mock ServiceNow API.
"""
import os

import kfp

SA = "/var/run/secrets/kubernetes.io/serviceaccount"
PIPELINE_FILE = "/opt/app-root/src/hello-chris-rag-pipeline/lab-content/3.5/api_to_milvus_pipeline.yaml"

ns = open(f"{SA}/namespace").read().strip()
client = kfp.Client(
    host=f"https://ds-pipeline-dspa.{ns}.svc.cluster.local:8443",
    existing_token=open(f"{SA}/token").read(),
    ssl_ca_cert=os.environ.get("KF_PIPELINES_SSL_SA_CERTS"),
)
run = client.create_run_from_pipeline_package(
    PIPELINE_FILE,
    enable_caching=False,  # the whole point: a dashboard re-run is a cache hit and does nothing
    experiment_name="Default",
    run_name="rebuild-servicenow-incidents",
    arguments={
        "api_endpoint": f"http://mock-servicenow-api-svc.{ns}.svc.cluster.local:8080/api/v1/incidents?state=closed",
        "collection_name": "servicenow_incidents",
        "milvus_host": f"vectordb-milvus.{ns}.svc.cluster.local",
        "milvus_port": "19530",
    },
)
print(f"Started run {run.run_id} in {ns}; waiting...")
state = client.wait_for_run_completion(run.run_id, timeout=900).state
print(f"Run finished: {state}")

from pymilvus import MilvusClient  # noqa: E402

m = MilvusClient(uri="http://vectordb-milvus:19530")
print("servicenow_incidents:", m.get_collection_stats("servicenow_incidents"), m.get_load_state("servicenow_incidents"))
