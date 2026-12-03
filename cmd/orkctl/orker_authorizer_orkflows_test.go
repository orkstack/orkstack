package main

import (
	"fmt"
	"testing"

	"github.com/orkstack/orkstack/internal/dsl"
)

// authzOrkflow drives the Orker paths below in one run: a plain task, a task
// that fails once and is retried and a fan-out over an artifact's lines (its
// line index is built by the Orker) on the default pool, and a pin of two
// tasks on the pin hosts' pool (%[2]s).
const authzOrkflow = `apiVersion: orkstack/v1
kind: Orkflow
name: %[1]s
version: "0.1.0"
pins:
  workspace:
    timeout_seconds: 600
tasks:
  - id: rows
    uses: shell
    network: none
    with:
      op: script
      interpreter: sh
      script: |
        printf '{"n": 1}\n{"n": 2}\n{"n": 3}\n' > /orkstack/output/artifacts/rows.jsonl
  - id: per-row
    uses: shell
    network: none
    needs: [rows]
    each:
      over_artifact: rows/rows.jsonl
      format: jsonl
      as: row
      max_items: 10
    with:
      op: script
      interpreter: sh
      script: echo {{ .each.row.n }}
  - id: flaky
    uses: shell
    network: none
    retry:
      maximum_attempts: 2
    with:
      op: script
      interpreter: sh
      script: |
        if grep -q '"attempt": *1[,}]' /orkstack/input/task.json; then exit 1; fi
  - id: warm
    uses: shell
    pool: %[2]s
    pin: workspace
    network: none
    with:
      op: script
      interpreter: sh
      script: echo warm > /orkstack/shared/warm.txt
  - id: use
    uses: shell
    pool: %[2]s
    pin: workspace
    network: none
    needs: [warm]
    with:
      op: script
      interpreter: sh
      script: cat /orkstack/shared/warm.txt
`

// sleeperOrkflow is a task that runs until it is cancelled.
const sleeperOrkflow = `apiVersion: orkstack/v1
kind: Orkflow
name: %[1]s
version: "0.1.0"
tasks:
  - id: sleep
    uses: shell
    network: none
    with:
      op: exec
      command: ["sleep", "600"]
`

// TestAuthzOrkflows_Compile: the Orkflows TestIntegration_AnOrkerCallsOnlyItsList
// submits compile, so a mistake in them is found here and not under the
// host lock.
func TestAuthzOrkflows_Compile(t *testing.T) {
	for name, doc := range map[string]string{"authz-paths": authzOrkflow, "authz-sleeper": sleeperOrkflow} {
		if _, err := dsl.Compile([]byte(fmt.Sprintf(doc, name, "pins"))); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
