#!/usr/bin/env bash
# Read-only health check for one workshop user namespace (see ../README.md, "Known problems").
# Usage:  ./healthcheck.sh <user-namespace>        e.g. ./healthcheck.sh user1
# Needs:  oc logged in with access to <user-namespace> and read access to rag-pipeline-workshop.
set -u
NS="${1:?usage: $0 <user-namespace>}"
QUOTA=2147483648            # etcd default backend quota (2 GiB)
WARN=$((QUOTA * 70 / 100))  # warn at 70 %
FAIL=0

say()  { printf '%-4s %s\n' "$1" "$2"; }
ok()   { say "OK" "$1"; }
bad()  { say "FAIL" "$1"; FAIL=1; }
warn() { say "WARN" "$1"; }

echo "== $NS: Milvus etcd (P2)"
STATUS=$(oc exec -n "$NS" vectordb-etcd-0 -- etcdctl endpoint status -w json 2>/dev/null)
ALARMS=$(oc exec -n "$NS" vectordb-etcd-0 -- etcdctl alarm list 2>/dev/null)
DBSIZE=$(echo "$STATUS" | grep -o '"dbSize":[0-9]*' | cut -d: -f2)
INUSE=$(echo "$STATUS" | grep -o '"dbSizeInUse":[0-9]*' | cut -d: -f2)
if [ -z "$DBSIZE" ]; then bad "cannot read etcd status"
else
  [ -n "$ALARMS" ] && bad "etcd alarm active: $ALARMS" || ok "no etcd alarm"
  MSG="etcd dbSize=$((DBSIZE / 1048576)) MiB, inUse=$((INUSE / 1048576)) MiB (quota 2048 MiB)"
  if [ "$DBSIZE" -ge "$QUOTA" ]; then bad "$MSG"; elif [ "$DBSIZE" -ge "$WARN" ]; then warn "$MSG - compact soon"; else ok "$MSG"; fi
fi
oc get cronjob milvus-etcd-compactor -n "$NS" >/dev/null 2>&1 \
  && ok "compactor CronJob present (last run: $(oc get cronjob milvus-etcd-compactor -n "$NS" -o jsonpath='{.status.lastSuccessfulTime}'))" \
  || warn "compactor CronJob not installed - etcd will fill up in ~4 h (ops/milvus-etcd-compactor.yaml)"

echo "== $NS: pods"
for sel in app.kubernetes.io/name=etcd app.kubernetes.io/name=milvus app=my-workbench; do
  READY=$(oc get pods -n "$NS" -l "$sel" -o jsonpath='{.items[0].status.containerStatuses[*].ready}' 2>/dev/null)
  case "$READY" in *false*|"") bad "$sel not ready" ;; *) ok "$sel ready" ;; esac
done

echo "== $NS: Milvus collections (P3)"
oc exec -n "$NS" my-workbench-0 -c my-workbench -- python3 -c "
from pymilvus import MilvusClient
c = MilvusClient(uri='http://vectordb-milvus:19530', timeout=10)
for n in ('servicenow_incidents', 'knowledge_base'):
    if not c.has_collection(n):
        print(f'WARN {n}: missing'); continue
    rows = c.get_collection_stats(n)['row_count']
    state = c.get_load_state(n)
    tag = 'OK  ' if state['state'].name == 'Loaded' and rows > 0 else 'FAIL'
    print(f\"{tag} {n}: rows={rows} state={state['state'].name} {state.get('progress', '')}\")
" 2>&1 | grep -E '^(OK|WARN|FAIL)' || bad "cannot query Milvus"

echo "== shared event chain (module 3)"
[ "$(oc get trigger minio-pdf-event-trigger -n rag-pipeline-workshop -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = "True" ] && ok "Knative trigger ready" || bad "Knative trigger not ready"
[ "$(oc get ksvc kfp-s3-trigger -n rag-pipeline-workshop -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = "True" ] && ok "kfp-s3-trigger ready" || bad "kfp-s3-trigger not ready"
[ "$(oc get deploy minio-event-bridge -n rag-pipeline-workshop -o jsonpath='{.status.readyReplicas}' 2>/dev/null)" = "1" ] && ok "minio-event-bridge ready" || bad "minio-event-bridge not ready"

exit $FAIL
