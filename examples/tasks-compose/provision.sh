#!/usr/bin/env bash
# Runs privately inside the Flower image. Caddy never mounts the server volume.
set -euo pipefail
umask 077
export FLOWER_ADMIN_TOKEN
FLOWER_ADMIN_TOKEN=$(cat /server/.demo-token)
export FLOWER_ENDPOINT=http://flower:8080
for module in tasks routes; do
  flower deploy --db demo --module "$module" --wasm "/demo/$module.wasm"
done

# The image contains Bash and coreutils. Send each bootstrap call to the
# private node and fail the init service if Flower rejects it.
post() {
  local body=$1 status
  exec 3<>/dev/tcp/flower/8080
  printf 'POST /v1/mutate HTTP/1.1\r\nHost: flower\r\nContent-Type: application/json\r\nAuthorization: Bearer %s\r\nContent-Length: %s\r\nConnection: close\r\n\r\n%s' \
    "$FLOWER_ADMIN_TOKEN" "${#body}" "$body" >&3
  read -rt 15 status <&3
  exec 3>&-
  if [[ "$status" != "HTTP/1.1 200 "* ]]; then
    printf 'Routes bootstrap failed (%s)\n' "$status" >&2
    return 1
  fi
}

# Keep role credentials stable when containers restart. None has operator privileges.
if [[ ! -s /data/dispatcher ]]; then
  cat /proc/sys/kernel/random/uuid > /data/dispatcher.tmp
  mv /data/dispatcher.tmp /data/dispatcher
fi
for role in Alice Karim dispatcher; do
  token="demo-driver:$role"
  if [[ "$role" == dispatcher ]]; then token=$(cat /data/dispatcher); fi
  digest=$(printf %s "$token" | sha256sum)
  post "{\"db\":\"demo\",\"module\":\"routes\",\"name\":\"grant\",\"principal\":{\"subject\":\"dispatcher\"},\"args\":{\"digest\":\"${digest%% *}\",\"driver\":\"$role\"}}"
done
if [[ ! -e /data/.seeded ]]; then
  post '{"db":"demo","module":"routes","name":"assign","principal":{"subject":"dispatcher"},"args":{"parcel":"COLIS-001","driver":"Alice"},"idempotency_key":"demo-routes-seed-1"}'
  touch /data/.seeded
fi
