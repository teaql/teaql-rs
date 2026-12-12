#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
if [ -z "${TEAQL_SECURE_DOC_REF_KEY+x}" ]; then
    TEAQL_SECURE_DOC_REF_KEY=$(openssl rand -base64 32)
    export TEAQL_SECURE_DOC_REF_KEY
fi
exec cargo run --quiet --locked -p order-line-editor -- "$@"
