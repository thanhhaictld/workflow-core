# Preview Compose bundle

Run from a checkout at the matching release tag. Docker Compose, Python 3 and
OpenSSL are required. The migration job mounts `../../migrations`; keep the
bundle and migrations together. Choose an alphanumeric PostgreSQL password
(the migration connection URL is not URL-encoded) and three distinct random
tokens of at least 24 characters. The following is a local-only example:

```sh
python deploy/observability/benchmark/connectivity_certs.py "$PWD/artifacts/preview-certs"
export WFC_CONNECTIVITY_CERT_DIR="$PWD/artifacts/preview-certs"
export PG_PASSWORD='choosealphanumericpassword'
export WFC_HUB_AUTH_TOKEN='choose-a-long-unique-admin-token'
export WFC_HUB_WORKER_TOKEN='choose-a-long-unique-worker-token'
export WFC_HUB_PEER_TOKEN='choose-a-long-unique-peer-token'
export OUTPOST_VERSION="$(cat VERSION)"
docker compose -f deploy/preview/compose.yaml up -d
```

Monitor listens on localhost:3002, the Hub management API on localhost:5100,
and worker mTLS on localhost:5102. The disposable Go client PEM files are in
`artifacts/preview-certs/go-client`; connect as `localhost` with the worker
token. Certificates and example configuration are for local use only. The
bundle keeps PostgreSQL data in a named volume; `docker compose down` preserves
it. Do not remove that volume unless the data is intentionally discarded.
