#!/usr/bin/env bash

set -euo pipefail

PROJECT=${PROJECT:-kontaindotme}
REGION=${REGION:-us-east4}

BASE=$(apko publish base.yaml gcr.io/${PROJECT}/base)

gcloud run deploy crush \
  --image=$(KO_DOCKER_REPO=gcr.io/${PROJECT} KO_DEFAULTBASEIMAGE=${BASE} ko build ./cmd/server -P --sbom=none) \
  --region=${REGION} --project=${PROJECT}
