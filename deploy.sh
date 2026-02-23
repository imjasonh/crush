#!/usr/bin/env bash

set -euo pipefail

PROJECT=${PROJECT:-kontaindotme}
REGION=${REGION:-us-east4}
TIMEOUT=${TIMEOUT:-5m}
MEMORY=${MEMORY:-512Mi}
CPU=${CPU:1000m}

gcloud run deploy crush \
  --image=$(KO_DOCKER_REPO=gcr.io/${PROJECT} KO_DEFAULTBASEIMAGE=$(apko publish base.yaml gcr.io/${PROJECT}/base) ko build ./cmd/server -P --sbom=none) \
  --timeout=${TIMEOUT} --cpu=${CPU} --memory=${MEMORY} \
  --no-allow-unauthenticated \
  --execution-environment=gen2 \
  --region=${REGION} --project=${PROJECT}
