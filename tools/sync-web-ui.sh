#!/usr/bin/env bash

set -euo pipefail

STATIC_DIR=${STATIC_DIR:-"./static"}
OPENAPI_FILE=${OPENAPI_DIR:-"./docs/redoc/master/openapi.json"}

# Download `dist.zip` from the latest release of https://github.com/qdrant/qdrant-web-ui and unzip given folder

# Get latest dist.zip
DOWNLOAD_LINK="https://github.com/qdrant/qdrant-web-ui/releases/latest/download/dist-qdrant.zip"

# GitHub's release asset CDN sometimes rejects a freshly signed redirect
# (`618 jwt:expired`), and neither wget nor curl retries that status on its own.
# Retry the whole download, which requests a new signed URL each time.
MAX_ATTEMPTS=5

download() {
    if command -v wget &> /dev/null
    then
        wget -O dist-qdrant.zip "$DOWNLOAD_LINK"
    else
        curl --fail -L -o dist-qdrant.zip "$DOWNLOAD_LINK"
    fi
}

for attempt in $(seq 1 "$MAX_ATTEMPTS"); do
    if download; then
        break
    fi
    if [ "$attempt" -eq "$MAX_ATTEMPTS" ]; then
        echo "Failed to download $DOWNLOAD_LINK after $MAX_ATTEMPTS attempts" >&2
        exit 1
    fi
    echo "Download failed (attempt $attempt/$MAX_ATTEMPTS), retrying..." >&2
    sleep $((attempt * 5))
done

rm -rf "${STATIC_DIR}/"*
unzip -o dist-qdrant.zip -d "${STATIC_DIR}"
rm dist-qdrant.zip
cp -r "${STATIC_DIR}/dist/"* "${STATIC_DIR}"
rm -rf "${STATIC_DIR}/dist"

cp "${OPENAPI_FILE}" "${STATIC_DIR}/openapi.json"
