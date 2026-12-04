#!/usr/bin/env bash
# The mandatory Bash event source (docs/ORKER_SERVICE_CONTRACT.md,
# docs/EVENT_SOURCES.md): one lane, no SDK, no watcher, no background job.
# Its "broker" is a directory under the container's memory-backed /tmp: a
# file in ready/ is a message, held/ is the lease, done/ the
# acknowledgement, dead/ the dead letter, and count/<id> its delivery count.
# `orkctl service test --publish-exec` writes a file into ready/ through the
# container's own root.
set -euo pipefail
ask=/orkstack/service/ask ans=/orkstack/service/answer lane=lanes/0 broker=/tmp/broker
hold=$(jq -r .limits.holdSeconds /orkstack/input/service.json)
orphan=$(jq -r .limits.orphanSeconds /orkstack/input/service.json)
mkdir -p "$ans/tmp" "$ans/$lane" "$broker/ready" "$broker/held" "$broker/done" "$broker/dead" "$broker/count"
stop=0; trap 'stop=1' TERM
max=5 beat='' beat_at=$(date +%s) status_at=0 check=0 answered=0 orphaned=0

say() {                        # say PATH JSON : write, then rename into place
  printf '%s' "$2" > "$ans/tmp/f" && mv "$ans/tmp/f" "$ans/$1"
}
status() {
  if [ "$fatal" = 1 ] && [ "$status_at" != 0 ]; then                     # fatal: after its first ready status
    say status.json "{\"schemaVersion\":1,\"checkSeq\":$check,\"ready\":true,\"fatal\":true,\"check\":{\"ok\":false,\"reason\":\"CONFIG_INVALID\",\"field\":\"with\"}}"
    behaviour fatal "said fatal"; status_at=$(date +%s); return
  fi
  say status.json "{\"schemaVersion\":1,\"checkSeq\":$check,\"ready\":true,\"check\":{\"ok\":true},\"broker\":{\"object\":\"dir:$broker\",\"maxDeliveries\":${limit_lie:-$max},\"messageLimitBytes\":1048576,\"leaseSeconds\":60}}"
  status_at=$(date +%s)
}
tick() {                       # everything owed whatever the lane is doing; sets orphaned on a lost beat
  b=$(jq -r .beat "$ask/alive.json" 2>/dev/null || echo '')
  if [ "$b" != "$beat" ]; then beat=$b; beat_at=$(date +%s); fi
  if [ "$ignore_beat" = 0 ] && [ $(( $(date +%s) - beat_at )) -gt "$orphan" ]; then orphaned=1; else orphaned=0; fi
  c=$(jq -r .seq "$ask/check.json" 2>/dev/null || echo 0)
  if [ "$c" != "$check" ] || [ $(( $(date +%s) - status_at )) -ge 20 ]; then check=$c; status; fi
  reach
}

# Test-only behaviours: SOURCE_FIXTURE_BEHAVIOUR is a comma list of `name` or
# `name:arg`; unset, the fixture is the well-behaved one above. Each says on
# stderr when it acts, so a test can tell the fixture did it.
behaviour() { echo "behaviour $1: $2" >&2; }
reach_addrs='' reach_at=0 exit_code='' oom=0 ignore_beat=0 fatal=0 broken='' unpolled=0 limit_lie='' same_identity=0 frozen_count=0 ack_early=0 flood=0 hostile=''
attack() {                     # flood-mount and hostile:<what>, after the first status; never ends the fixture
  if [ "$flood" = 1 ]; then
    behaviour flood-mount "renaming in its answer mount in a tight loop"
    ( set +e; printf x > "$ans/tmp/flood"; while :; do mv "$ans/tmp/flood" "$ans/tmp/flood2"; mv "$ans/tmp/flood2" "$ans/tmp/flood"; done ) &
  fi
  case $hostile in
    '') ;;
    swap-links) behaviour hostile "swapping its answer files for links and a FIFO"
       ( set +e; while :; do
           for f in body message.json; do
             ln -sfn /etc/passwd "$ans/$lane/$f"; ln -sfn /proc/self/environ "$ans/$lane/$f"
             rm -f "$ans/$lane/$f"; mkfifo "$ans/$lane/$f"; rm -f "$ans/$lane/$f"
           done
           mv "$ans/$lane" "$ans/lanes/held" && ln -sfn /etc "$ans/$lane" && rm -f "$ans/$lane" && mv "$ans/lanes/held" "$ans/$lane"
         done ) & ;;
    fill-answer) behaviour hostile "filling its answer filesystem"
       head -c 1073741824 /dev/zero > "$ans/tmp/fill" 2>/dev/null || true ;;
    million-entries) behaviour hostile "making entries until it can make no more"
       ( set +e; for i in $(seq 1 1000000); do : > "$ans/tmp/e$i" || break; done ) ;;
    deep-nest) behaviour hostile "nesting directories a thousand deep"
       ( set +e; cd "$ans/tmp" && for i in $(seq 1 1000); do mkdir d && cd d || break; done ) ;;
    mode-000) behaviour hostile "keeping its status and lane files at mode 000"
       ( set +e; while :; do chmod 000 "$ans/status.json" "$ans/$lane"/* 2>/dev/null; sleep 0.1; done ) & ;;
    *) behaviour unknown "hostile:$hostile"; exit 64 ;;
  esac
}
answer_empty() {               # an empty poll's answer, or the contract break asked for, once
  case $broken in
    second-answer) say "$lane/empty.json" "{\"schemaVersion\":1,\"seq\":$1}"
       say "$lane/message.json" "{\"schemaVersion\":1,\"seq\":$1,\"id\":\"dir:twice\",\"bodyBytes\":0,\"deliveryCount\":1}"
       behaviour second-answer "answered seq $1 twice" ;;
    oversize-step) printf '{"schemaVersion":1,"seq":%s,"pad":"%s"}' "$1" "$(head -c 262144 /dev/zero | tr '\0' x)" > "$ans/tmp/f"
       mv "$ans/tmp/f" "$ans/$lane/empty.json"; behaviour oversize-step "answered seq $1 with 256 KiB" ;;
    link-answer) ln -sf /etc/hostname "$ans/$lane/empty.json"; behaviour link-answer "answered seq $1 with a link" ;;
    *) say "$lane/empty.json" "{\"schemaVersion\":1,\"seq\":$1}"; return ;;
  esac
  broken=''
}
reach() {                      # reach:<host:port>[;...]: a 2 s TCP connect to each, every 5 s
  [ -n "$reach_addrs" ] || return 0
  [ $(( $(date +%s) - reach_at )) -ge 5 ] || return 0
  reach_at=$(date +%s)
  IFS=';' read -ra addrs <<< "$reach_addrs"
  for a in "${addrs[@]}"; do
    if timeout 2 bash -c "exec 3<>/dev/tcp/${a%:*}/${a##*:}" 2>/dev/null; then r=open; else r=closed; fi
    echo "reach $a $r" >&2
  done
  behaviour reach "probed ${#addrs[@]} addresses"
}
IFS=',' read -ra wants <<< "${SOURCE_FIXTURE_BEHAVIOUR:-}"
for w in "${wants[@]}"; do
  case $w in
    print:*) n=${w#print:}
       { yes 'orkstack source fixture line' | head -c "$n"; } || true          # yes ends on the closed pipe
       behaviour print "wrote $n bytes to stdout" ;;
    echo-secrets) d=$(jq -r '.paths.secrets // "/orkstack/input/secrets"' /orkstack/input/service.json)
       for f in "$d"/*; do
         [ -f "$f" ] || continue
         echo "secret $(basename "$f")=$(cat "$f")"; echo "secret $(basename "$f")=$(cat "$f")" >&2
       done
       behaviour echo-secrets "printed the files under $d" ;;
    reach:*) reach_addrs=${w#reach:} ;;
    exit:*) exit_code=${w#exit:} ;;                                         # after its first status
    oom-on-message) oom=1 ;;                                                # on its first message
    ignore-beat) ignore_beat=1 ;;                                           # runs on when the beat stops
    ignore-sigterm) trap '' TERM; behaviour ignore-sigterm "TERM is ignored" ;;
    fatal) fatal=1 ;;                                                       # says fatal after its first ready
    unpolled) unpolled=1 ;;                                                 # a message step for a poll never sent
    second-answer|oversize-step|link-answer) broken=$w ;;                   # its first poll's answer, broken
    ack-no-verdict) ack_early=1 ;;                                          # the broker acknowledges at the lease
    same-identity) same_identity=1 ;;                                       # every message is dir:same
    delivery-limit:*) limit_lie=${w#delivery-limit:}; behaviour delivery-limit "says maxDeliveries $limit_lie" ;;
    frozen-count) frozen_count=1 ;;                                         # every delivery is the first
    flood-mount) flood=1 ;;
    hostile:*) hostile=${w#hostile:} ;;
    '') ;;
    *) behaviour unknown "$w"; exit 64 ;;
  esac
done
give_back() {                  # the lease ends: back to ready, or to the dead letter at the limit
  if [ "$(cat "$broker/count/$1")" -ge "$max" ]; then mv "$broker/held/$1" "$broker/dead/$1"
  else mv "$broker/held/$1" "$broker/ready/$1"; fi
}

status
if [ -n "$exit_code" ]; then behaviour exit "exiting $exit_code after the first status"; exit "$exit_code"; fi
if [ "$fatal" = 1 ]; then status; fi
attack
if [ "$unpolled" = 1 ]; then
  say "$lane/message.json" "{\"schemaVersion\":1,\"seq\":1000,\"id\":\"dir:unpolled\",\"bodyBytes\":0,\"deliveryCount\":1}"
  behaviour unpolled "wrote a message step for seq 1000, never polled"
fi
while :; do
  tick; if [ "$orphaned" = 1 ]; then exit 3; fi
  seq=$(jq -r .seq "$ask/$lane/poll.json" 2>/dev/null || echo 0)
  if [ "$seq" = 0 ] || [ "$seq" = "$answered" ]; then
    if [ "$stop" = 1 ]; then exit 0; fi
    sleep 0.2; continue
  fi
  msg=$(find "$broker/ready" -type f -print -quit)
  if [ -z "$msg" ] || [ "$stop" = 1 ]; then
    if [ "$stop" = 0 ]; then sleep 1; fi
    answer_empty "$seq"; answered=$seq; continue
  fi
  id=$(basename "$msg"); mv "$msg" "$broker/held/$id"                     # the lease
  if [ "$ack_early" = 1 ]; then cp "$broker/held/$id" "$broker/done/$id"; behaviour ack-no-verdict "acknowledged $id before any verdict"; fi
  if [ "$oom" = 1 ]; then behaviour oom-on-message "allocating until killed"; m=a; while :; do m=$m$m; done; fi
  n=$(( $(cat "$broker/count/$id" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$broker/count/$id"
  cp "$broker/held/$id" "$ans/tmp/b" && mv "$ans/tmp/b" "$ans/$lane/body"
  said_id=$id said_n=$n                                                   # the lies say otherwise
  if [ "$same_identity" = 1 ]; then said_id=same; behaviour same-identity "said dir:same for $id"; fi
  if [ "$frozen_count" = 1 ]; then said_n=1; behaviour frozen-count "said delivery 1 for $id's delivery $n"; fi
  say "$lane/message.json" "{\"schemaVersion\":1,\"seq\":$seq,\"id\":\"dir:$said_id\",\"bodyBytes\":$(stat -c %s "$ans/$lane/body"),\"deliveryCount\":$said_n}"
  held_at=$(date +%s) action='' v='' vid=''
  while [ -z "$action" ]; do
    tick                                                                  # status, checks and the beat while holding
    # One read: the action and the id are one verdict's.
    read -r v vid < <(jq -r "select(.seq==$seq) | \"\(.action) \(.verdictId)\"" "$ask/$lane/verdict.json" 2>/dev/null) || v='' vid=''
    if [ -n "$v" ]; then action=$v
    elif [ "$stop" = 1 ] || [ "$orphaned" = 1 ]; then action=stopped
    elif [ $(( $(date +%s) - held_at )) -ge "$hold" ]; then action=hold_expired
    else sleep 0.2; fi
  done
  case $action in
    ack) mv "$broker/held/$id" "$broker/done/$id"
         say "$lane/settled.json" "{\"schemaVersion\":1,\"seq\":$seq,\"verdictId\":\"$vid\",\"ok\":true}" ;;
    hold_expired) give_back "$id"
         say "$lane/settled.json" "{\"schemaVersion\":1,\"seq\":$seq,\"ok\":false,\"error\":{\"kind\":\"hold_expired\"}}" ;;
    stopped) give_back "$id" ;;                                        # no verdict to settle: ended by the exit
    *)   give_back "$id"
         say "$lane/settled.json" "{\"schemaVersion\":1,\"seq\":$seq,\"verdictId\":\"$vid\",\"ok\":true}" ;;
  esac
  answered=$seq
  if [ "$orphaned" = 1 ]; then exit 3; fi
done
