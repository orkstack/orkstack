// Command proofrun is the engine behind scripts/proof.sh, scripts/integration.sh
// and the CI proof graph (AGENTS.md §11.2). It is test tooling, standard
// library only:
//
//	proofrun unit         run the unit suites and write their ledger
//	proofrun fuzz         run every Fuzz target for a bounded time and write its ledger
//	proofrun integration  plan a run once, or run one shard of that plan
//	proofrun compile      compile and list the integration test binaries ahead
//	proofrun gpu          the GPU-host gate: run the GPU-host list, or record it host-deferred
//	proofrun gpu-specs    the GPU gate's Playwright half: judge the GPU spec files' reports
//	proofrun ui-ledger    check the Playwright report against its listing
//	proofrun ui-plan      split Playwright spec files by measured wall
//	proofrun record       write a part.json
//	proofrun merge        merge a proof's parts into one proof.json
//	proofrun verify       refuse a merge or tag whose proof does not cover it
//	proofrun temporal-args  the temporal service's image and arguments
//	proofrun temporal-log   keep a proof's own Temporal server's log, bounded and compressed
//	proofrun costs        regenerate the cost ledgers and the slow list
//	proofrun push-layout  push OCI layouts byte for byte and check the digests
//	proofrun layout-digests  the images.tsv a layout push would produce
//	proofrun touches      the gate files a change edits, and the list rows it adds or removes
//	proofrun clean        list, or remove, what test processes that are gone left
//	proofrun job-log      bound a GitHub job log to what the merger reads
//	proofrun pr-title     refuse a pull request title that is not a Conventional Commit
//	proofrun base-ref     the base a run's proof diffs against: develop, or a picked release's base tag
//	proofrun task-limits  record the limits that can refuse a thread, never failing
//	proofrun read-audit   report which repository files a proof part reads (a report, never a gate)
//	proofrun task-sample  sample the host's, the user's and the cgroup's tasks, and their peaks
//
// Exit status: 0 pass, 1 a gate failed, 2 an invalid invocation.
package main

import (
	"fmt"
	"os"
)

// subcommand is one entry of the dispatch table. The table is the list the
// usage and the documentation drift test enumerate.
type subcommand struct {
	name    string
	summary string
	run     func([]string) int
}

var subcommands = []subcommand{
	{"unit", "run the unit suites and write their ledger", cmdUnit},
	{"fuzz", "run every Fuzz target for a bounded time and write its ledger", cmdFuzz},
	{"integration", "plan a run once, or run one shard of that plan", cmdIntegration},
	{"compile", "compile and list the integration test binaries a later integration adopts", cmdCompile},
	{"gpu", "the GPU-host gate: run the GPU-host list, or record it host-deferred", cmdGPU},
	{"gpu-specs", "the GPU gate's Playwright half: judge the GPU spec files' reports", cmdGPUSpecs},
	{"ui-ledger", "check the Playwright report against its listing", cmdUILedger},
	{"ui-plan", "split the Playwright spec files by measured wall", cmdUIPlan},
	{"record", "write a part.json", cmdRecord},
	{"merge", "merge a proof's parts into one proof.json", cmdMerge},
	{"verify", "refuse a merge or a tag whose proof does not cover it", cmdVerify},
	{"temporal-args", "the temporal service's image and arguments", cmdTemporalArgs},
	{"temporal-log", "keep a proof's own Temporal server's log, its end bounded and compressed", cmdTemporalLog},
	{"read-audit", "report which repository files a proof part reads (a report, never a gate)", cmdReadAudit},
	{"costs", "regenerate the cost ledgers and the slow list", cmdCosts},
	{"push-layout", "push OCI layouts byte for byte and check their digests", cmdPushLayout},
	{"layout-digests", "the images.tsv a layout push would produce", cmdLayoutDigests},
	{"touches", "the gate files a change edits, and the list rows it adds or removes", cmdTouches},
	{"clean", "list, or remove, what test processes that are gone left behind", cmdClean},
	{"job-log", "bound a GitHub job log to what the merger reads from it", cmdJobLog},
	{"pr-title", "refuse a pull request title that is not a Conventional Commit", cmdPRTitle},
	{"base-ref", "the base a run's proof diffs against: develop, or a picked release's base tag", cmdBaseRef},
	{"proto-bases", "compute the release tags the proto contract is checked against, and write them", cmdProtoBases},
	{"proto-check", "check the proto contract against the recorded bases, removals and changelog", cmdProtoCheck},
	{"task-limits", "record the limits that can refuse a thread, never failing", cmdTaskLimits},
	{"task-sample", "sample the host's, the user's and the cgroup's tasks, and their peaks", cmdTaskSample},
	{"release-check", "release.yml's validate: refuse a release the release model does not allow, and write its outputs", cmdReleaseCheck},
	{"release-candidate", "build a release candidate locally, detached, and run the checks that need no workflow", cmdReleaseCandidate},
	{"bundle-message", "write a pick's commit message with its Cherry-picked-from trailer", cmdBundleMessage},
	{"release-main", "move main to a published highest release, forward only", cmdReleaseMain},
}

func main() {
	os.Exit(runCommand(os.Args[1:]))
}

// runCommand runs the subcommand args name, with its flags, and returns its
// exit status.
func runCommand(args []string) int {
	if len(args) < 1 {
		usage()
		return 2
	}
	for _, c := range subcommands {
		if c.name == args[0] {
			return c.run(args[1:])
		}
	}
	usage()
	return 2
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: proofrun <subcommand> [flags]")
	for _, c := range subcommands {
		fmt.Fprintf(os.Stderr, "  %-16s %s\n", c.name, c.summary)
	}
}
