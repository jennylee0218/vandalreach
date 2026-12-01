# Shared settings for the infra/ scripts. Source it: `source infra/config.sh`.
# Nothing secret lives here; the project comes from your active gcloud config.
PROJECT="${PROJECT:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-us-central1}"
ZONE="${ZONE:-us-central1-a}"
BUCKET="${BUCKET:-wikiwatch-${PROJECT}}"
MONTHS="${MONTHS:-2026-08 2026-09 2026-10}"
FETCH_VM="${FETCH_VM:-wikiwatch-fetch}"
