#!/usr/bin/env bash

set -euo pipefail

PROJECT=${PROJECT:-kontaindotme}
REGION=${REGION:-us-east4}
TIMEOUT=${TIMEOUT:-5m}
MEMORY=${MEMORY:-4Gi}
CPU=${CPU:2000m}
BUCKET=${BUCKET:-crush-workspaces-${PROJECT}}

# Create workspace bucket if it doesn't exist.
if ! gcloud storage buckets describe "gs://${BUCKET}" --project="${PROJECT}" &>/dev/null; then
  gcloud storage buckets create "gs://${BUCKET}" \
    --project="${PROJECT}" --location="${REGION}" --uniform-bucket-level-access
fi

# Create a dedicated service account for crush with minimal permissions.
SA="crush@${PROJECT}.iam.gserviceaccount.com"
if ! gcloud iam service-accounts describe "${SA}" --project="${PROJECT}" &>/dev/null; then
  gcloud iam service-accounts create crush \
    --project="${PROJECT}" --display-name="crush Cloud Run service"
fi

# Grant the SA access to the workspace bucket.
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${SA}" --role="roles/storage.objectAdmin" --quiet

gcloud run deploy crush \
  --image=$(KO_DOCKER_REPO=gcr.io/${PROJECT} KO_DEFAULTBASEIMAGE=$(apko publish base.yaml gcr.io/${PROJECT}/base) ko build ./cmd/server -P --sbom=none) \
  --timeout=${TIMEOUT} --cpu=${CPU} --memory=${MEMORY} \
  --no-allow-unauthenticated \
  --execution-environment=gen2 \
  --service-account="${SA}" \
  --set-env-vars=CRUSH_BUCKET=${BUCKET} \
  --region=${REGION} --project=${PROJECT}
