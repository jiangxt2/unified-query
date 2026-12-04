#!/usr/bin/env bash
set -euo pipefail

export GRAVITINO_URI=http://127.0.0.1:8090
export GRAVITINO_METALAKE=uq_demo
export GRAVITINO_CATALOG=lakehouse
export GRAVITINO_SCHEMA=sales
export GRAVITINO_TABLE=events

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes" \
  -H 'Content-Type: application/json' \
  -d '{"name":"uq_demo","comment":"SDK example"}'

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes/uq_demo/catalogs" \
  -H 'Content-Type: application/json' \
  -d '{"name":"lakehouse","type":"RELATIONAL","provider":"lakehouse-generic","properties":{"location":"/tmp/uq_demo_lance"}}'

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes/uq_demo/catalogs/lakehouse/schemas" \
  -H 'Content-Type: application/json' \
  -d '{"name":"sales","properties":{}}'

curl -fsS -X POST "$GRAVITINO_URI/api/metalakes/uq_demo/catalogs/lakehouse/schemas/sales/tables" \
  -H 'Content-Type: application/json' \
  -d '{"name":"events","columns":[{"name":"id","type":"integer","nullable":false},{"name":"event_type","type":"string","nullable":true}],"properties":{"format":"lance"}}'
