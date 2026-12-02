#!/usr/bin/env bash
# The mandatory Bash provider fixture (docs/PROVIDER_CONTRACT.md, "A provider
# in Bash"): one operation, files in, files out, an exit. Its "provider" is
# the with: block: secrets keyed by the token's subject, and credentials it
# makes up. A credential writes the session's namespace into the state mount
# and a renew reads it back, which is how a test sees one session's state
# reach its next operation and no other's. with.mode makes it misbehave, for
# the Orker's failure paths.
set -euo pipefail
ask=/orkstack/service/ask/lanes/0 ans=/orkstack/service/answer state=/orkstack/service/state
config=/orkstack/input/config.json service=/orkstack/input/service.json
mkdir -p "$ans/tmp" "$ans/lanes/0"
op=$(jq -r .op "$ask/request.json")
mode=$(jq -r '.mode // ""' "$config")
answer() { printf '%s' "$1" > "$ans/tmp/r"; mv "$ans/tmp/r" "$ans/lanes/0/result.json"; }
file() { printf '%s' "$2" > "$ans/tmp/f"; mv "$ans/tmp/f" "$ans/lanes/0/$1"; }
case "$mode" in
  hang) sleep 3600 ;;
  no-answer) exit 0 ;;
  fail) echo "the fixture fails as asked" >&2; exit 3 ;;
  bad-seq) answer '{"schemaVersion":1,"seq":2,"ok":true}'; exit 0 ;;
  reach)
    # What it can open from where it runs, answered as a secret's value: one
    # line a target, "open" or "closed". Any other operation is answered as
    # it would be (a close, at the end of the session).
    [ "$op" = secret ] || { [ "$op" = close ] && answer '{"schemaVersion":1,"seq":1,"ok":true}'; exit 0; }
    out=""
    for target in $(jq -r '.reach[]' "$config"); do
      if nc -z -w 3 "${target%:*}" "${target##*:}" 2>/dev/null; then out+="$target open"$'\n'; else out+="$target closed"$'\n'; fi
    done
    file file-01 "$out"
    answer '{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"value"}]}'
    exit 0 ;;
esac
payload=$(cut -d. -f2 "$ask/token" | tr '_-' '/+')
case $(( ${#payload} % 4 )) in 2) payload="$payload==" ;; 3) payload="$payload=" ;; esac
sub=$(printf '%s' "$payload" | base64 -d | jq -r .sub)
lifetime=$(jq -r '.lifetimeSeconds // 3600' "$config")
case "$op" in
  secret)
    locator=$(jq -r .locator "$ask/request.json")
    if value=$(jq -er --arg s "$sub" --arg l "$locator" '.secrets[$s][$l]' "$config"); then
      file file-01 "$value"
      answer '{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"value"}]}'
    else
      answer '{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"not_found","code":"NO_SUCH_SECRET"}}'
    fi ;;
  credential)
    jq -r .namespace "$service" > "$state/namespace"
    count=$(( $(cat "$state/issued" 2>/dev/null || echo 0) + 1 ))
    echo "$count" > "$state/issued"
    file file-01 "$(head -c 24 /dev/urandom | base64 | tr -d '/+=')"
    file file-02 "$(cat "$state/namespace")"
    answer "{\"schemaVersion\":1,\"seq\":1,\"ok\":true,\"lifetimeSeconds\":$lifetime,\"handle\":\"fixture/$count\",\"files\":[{\"name\":\"password\",\"secret\":true},{\"name\":\"namespace\",\"plain\":true}]}" ;;
  renew)
    if [ ! -s "$state/namespace" ]; then
      answer '{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"invalid","code":"NO_SESSION_STATE"}}'
    else
      file file-01 "$(head -c 24 /dev/urandom | base64 | tr -d '/+=')"
      file file-02 "$(cat "$state/namespace")"
      answer "{\"schemaVersion\":1,\"seq\":1,\"ok\":true,\"lifetimeSeconds\":$lifetime,\"files\":[{\"name\":\"password\",\"secret\":true},{\"name\":\"namespace\",\"plain\":true}]}"
    fi ;;
  close)
    answer '{"schemaVersion":1,"seq":1,"ok":true}' ;;
  *)
    answer '{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"invalid","code":"UNKNOWN_OPERATION"}}' ;;
esac
