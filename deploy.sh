#!/usr/bin/env bash

PROJECT=${PROJECT:-kontaindotme}
REGION=${REGION:-us-east4}

gcloud run deploy crush --image=$(KO_DOCKER_REPO=gcr.io/kontaindotme ko build ./cmd/server -P --sbom=none) --region=us-east4 --project=kontaindotme
