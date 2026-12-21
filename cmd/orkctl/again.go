package main

import (
	"fmt"
	"strings"

	"connectrpc.com/connect"
	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/types/known/structpb"
)

// newRunAgainCommand reuses the source's pinned coordinates and inputs, but
// deliberately never its idempotency key: this is a new external execution.
func newRunAgainCommand(g *globalFlags) *cobra.Command {
	var version, key, inputJSON, originRef string
	var inputs []string
	var dryRun, allowEmptyPool, noCache bool
	cmd := &cobra.Command{Use: "again <run-id>", Short: "Submit a new run from a prior run's pinned definition and inputs", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		ctx, cancel := g.unaryContext(cmd)
		defer cancel()
		source, err := g.runClient().GetRun(ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: args[0], Namespace: g.namespace}))
		var request *orkstackv1.SubmitRunRequest
		switch {
		case err != nil && connect.CodeOf(err) == connect.CodeNotFound &&
			key != "" && version == "" && len(inputs) == 0 && inputJSON == "":
			// The source has left the cluster and the archive: with a key and
			// no input to build, the key alone names the run again to answer
			// (E140-D4 sends {source_run_id, key} for a gone source).
			request = &orkstackv1.SubmitRunRequest{SourceRunId: args[0], IdempotencyKey: key, Namespace: g.namespace,
				AllowEmptyPool: allowEmptyPool, OriginReference: originRef, NoCache: noCache}
		case err != nil:
			return rpcError("get source run", err)
		default:
			if source.Msg.GetRun() == nil || source.Msg.GetRun().GetOrkflowName() == "" || source.Msg.GetRun().GetOrkflowVersion() == "" {
				return fmt.Errorf("source run %q has no pinned orkflow coordinates and cannot be run again", args[0])
			}
			chosen := source.Msg.GetRun().GetOrkflowVersion()
			if version != "" {
				chosen = version
			}
			input, err := againInput(source.Msg.GetRun().GetInput(), inputs, inputJSON)
			if err != nil {
				return err
			}
			// SourceRunId is what makes the new run's origin run-again <source>: a
			// claim the server checks exists in this namespace. It is set before
			// --dry-run so the printed submission is exactly what would be sent.
			// A source whose input is no longer kept sends no input: the server
			// answers the key's run again by source and key alone.
			request = &orkstackv1.SubmitRunRequest{OrkflowName: source.Msg.GetRun().GetOrkflowName(), OrkflowVersion: chosen,
				Input: input, IdempotencyKey: key, Namespace: g.namespace, AllowEmptyPool: allowEmptyPool,
				SourceRunId: args[0], OriginReference: originRef, NoCache: noCache}
		}
		if dryRun {
			return writeJSON(cmd.OutOrStdout(), request)
		}
		if !g.json {
			fmt.Fprintln(cmd.OutOrStdout(), "This starts a new execution and may repeat external side effects.")
		}
		response, err := g.runClient().SubmitRun(ctx, connect.NewRequest(request))
		if err != nil {
			return rpcError("run again", err)
		}
		if g.json {
			return writeJSON(cmd.OutOrStdout(), response.Msg)
		}
		return renderSubmitted(cmd.OutOrStdout(), g.baseURL(), response.Msg)
	}}
	cmd.Flags().StringVar(&version, "version", "", "override the source run's pinned orkflow version")
	cmd.Flags().StringArrayVarP(&inputs, "input", "i", nil, "override source input as key=value (repeatable)")
	cmd.Flags().StringVar(&inputJSON, "input-json", "", "JSON object merged into source inputs before --input")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "dedupe key for the new run; with no input, finds the run after the source lost its input or was removed")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print the exact new submission without starting it")
	cmd.Flags().BoolVar(&allowEmptyPool, "allow-empty-pool", false, "submit even when the selected pool has no live Orkers")
	cmd.Flags().BoolVar(&noCache, "no-cache", false, noCacheHelp)
	cmd.Flags().StringVar(&originRef, "origin-ref", "", originRefHelp)
	return cmd
}

func againInput(source *orkstackv1.Payload, pairs []string, rawJSON string) (*orkstackv1.Payload, error) {
	values := map[string]any{}
	if source.GetData() != nil {
		for key, value := range source.GetData().AsMap() {
			values[key] = value
		}
	}
	overrides, err := decodeInputObject(rawJSON)
	if err != nil {
		return nil, err
	}
	for key, value := range overrides {
		values[key] = value
	}
	for _, pair := range pairs {
		key, raw, ok := strings.Cut(pair, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("invalid --input %q: expected key=value", pair)
		}
		value, err := parseInputValue(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid --input %q: %w", pair, err)
		}
		values[key] = value
	}
	if len(values) == 0 {
		return nil, nil
	}
	data, err := structpb.NewStruct(values)
	if err != nil {
		return nil, fmt.Errorf("build run input: %w", err)
	}
	return &orkstackv1.Payload{Data: data}, nil
}
