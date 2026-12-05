package main

import (
	"fmt"
	"io"
	"strconv"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// newAdminPayloadKeysCommand groups the administration of a namespace's
// payload keys (docs/PAYLOAD_ENCRYPTION.md, "Administering a namespace's
// payload keys"). Each needs payload.keys.manage on the namespace.
func newAdminPayloadKeysCommand(g *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "payload-keys",
		Short: "List, rotate and re-wrap a namespace's payload data keys",
		Long: "payload-keys administers the data keys a namespace's runs are sealed under.\n" +
			"Each command names the namespace and needs payload.keys.manage on it.",
	}
	cmd.AddCommand(newAdminPayloadKeysListCommand(g), newAdminPayloadKeysRotateCommand(g),
		newAdminPayloadKeysRewrapCommand(g), newAdminPayloadKeysRewrapSchedulesCommand(g))
	return cmd
}

func newAdminPayloadKeysListCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "list NAMESPACE",
		Short: "List a namespace's stored data keys and the runs sealed under each engine key",
		Long: "list shows each data key stored for the namespace: when it was made, the\n" +
			"provider key that wraps it, whether that is the key the namespace selects now,\n" +
			"and when it was last re-wrapped. It never shows a key's bytes. It then counts,\n" +
			"for each key of the engines, the open runs sealed under it, and says when the\n" +
			"namespace was last rotated. A count the cluster cannot give says why.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.identityClient().ListPayloadKeys(ctx, connect.NewRequest(&orkstackv1.ListPayloadKeysRequest{Namespace: args[0]}))
			if err != nil {
				return rpcError("admin payload-keys list", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			renderPayloadKeys(cmd.OutOrStdout(), resp.Msg)
			return nil
		},
	}
}

func newAdminPayloadKeysRotateCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "rotate NAMESPACE",
		Short: "Make the namespace's next run use a new data key",
		Long: "rotate records that every data key made for the namespace before now is\n" +
			"dropped: each engine stops serving the one it holds within 10 seconds, and the\n" +
			"next run it admits makes and stores a new one. A run already sealed keeps its\n" +
			"key. It changes no key at the provider: select another key in the namespace's\n" +
			"identity policy for that, then rewrap.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.identityClient().RotatePayloadKey(ctx, connect.NewRequest(&orkstackv1.RotatePayloadKeyRequest{Namespace: args[0]}))
			if err != nil {
				return rpcError("admin payload-keys rotate", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Rotated: data keys made before %s are dropped; every engine follows within 10 seconds.\n",
				formatTime(resp.Msg.GetRotateAfter()))
			return nil
		},
	}
}

func newAdminPayloadKeysRewrapCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "rewrap NAMESPACE",
		Short: "Wrap the namespace's data keys under the key it selects now",
		Long: "rewrap wraps every data key stored for the namespace under the key the\n" +
			"namespace selects now, so that the key it used before can leave\n" +
			"payload_encryption.allowed_keys. Repeat it until nothing remains, and only then\n" +
			"remove the old key from allowed_keys: a data key under a key that is no longer\n" +
			"allowed stays where it is (KeyNotAllowed). A data key already under the selected\n" +
			"key is left alone, so a rewrap is safe to repeat. It exits non-zero while any\n" +
			"key remains under another key.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.identityClient().RewrapPayloadKeys(ctx, connect.NewRequest(&orkstackv1.RewrapPayloadKeysRequest{Namespace: args[0]}))
			if err != nil {
				return rpcError("admin payload-keys rewrap", err)
			}
			if g.json {
				if err := writeJSON(cmd.OutOrStdout(), resp.Msg); err != nil {
					return err
				}
				return remainingError(remainingTotal(resp.Msg.GetRemainingTotal(), len(resp.Msg.GetRemaining())))
			}
			rows := make([]rewrapRow, len(resp.Msg.GetRemaining()))
			for i, r := range resp.Msg.GetRemaining() {
				rows[i] = rewrapRow{ID: r.GetId(), Reason: r.GetReason(), Detail: r.GetDetail()}
			}
			total := remainingTotal(resp.Msg.GetRemainingTotal(), len(rows))
			renderRewrap(cmd.OutOrStdout(), resp.Msg.GetRewrapped(), resp.Msg.GetCurrent(), total, rows)
			return remainingError(total)
		},
	}
}

func newAdminPayloadKeysRewrapSchedulesCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "rewrap-schedules NAMESPACE",
		Short: "Wrap the keys the namespace's schedules hold under the key it selects now",
		Long: "rewrap-schedules is for the key each schedule of the namespace holds. No\n" +
			"schedule holds a key yet, so for now the engine refuses it.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.identityClient().RewrapScheduleKeys(ctx, connect.NewRequest(&orkstackv1.RewrapScheduleKeysRequest{Namespace: args[0]}))
			if err != nil {
				return rpcError("admin payload-keys rewrap-schedules", err)
			}
			if g.json {
				if err := writeJSON(cmd.OutOrStdout(), resp.Msg); err != nil {
					return err
				}
				return remainingError(remainingTotal(resp.Msg.GetRemainingTotal(), len(resp.Msg.GetRemaining())))
			}
			rows := make([]rewrapRow, len(resp.Msg.GetRemaining()))
			for i, r := range resp.Msg.GetRemaining() {
				rows[i] = rewrapRow{ID: r.GetScheduleId(), Reason: r.GetReason(), Detail: r.GetDetail()}
			}
			total := remainingTotal(resp.Msg.GetRemainingTotal(), len(rows))
			renderRewrap(cmd.OutOrStdout(), resp.Msg.GetRewrapped(), resp.Msg.GetCurrent(), total, rows)
			return remainingError(total)
		},
	}
}

// renderPayloadKeys is the stored data keys, the engine keys' counts and when
// the namespace was rotated. Every word a provider or an engine wrote is
// written so that a terminal obeys none of it.
func renderPayloadKeys(out io.Writer, r *orkstackv1.ListPayloadKeysResponse) {
	if len(r.GetKeys()) == 0 {
		fmt.Fprintln(out, "No data key is stored for this namespace.")
	} else {
		table := newTable(out)
		fmt.Fprintln(table, "ID\tCREATED\tPROVIDER\tPRINCIPAL\tKEY\tSELECTED\tBY\tREWRAPPED")
		for _, k := range r.GetKeys() {
			selected := "-"
			if k.GetCurrent() {
				selected = "yes"
			}
			fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", terminalSafe(k.GetId()), formatTime(k.GetCreatedAt()),
				terminalSafe(k.GetProvider()), terminalSafe(k.GetPrincipal()), terminalSafe(k.GetKey()), selected,
				orDash(terminalSafe(k.GetBy())), formatTime(k.GetRewrappedAt()))
		}
		_ = table.Flush()
	}
	if len(r.GetEngineKeys()) > 0 {
		fmt.Fprintln(out)
		table := newTable(out)
		fmt.Fprintln(table, "ENGINE KEY\tRUNS\tSCHEDULES")
		for _, c := range r.GetEngineKeys() {
			runs := strconv.FormatInt(c.GetRuns(), 10)
			if c.GetRunsUnavailableReason() != "" {
				runs = "? (" + terminalSafe(c.GetRunsUnavailableReason()) + ")"
			}
			schedules := strconv.FormatInt(c.GetSchedules(), 10)
			if c.GetSchedulesUnavailableReason() != "" {
				schedules = "? (" + terminalSafe(c.GetSchedulesUnavailableReason()) + ")"
			}
			fmt.Fprintf(table, "%s\t%s\t%s\n", terminalSafe(c.GetEngineKeyId()), runs, schedules)
		}
		_ = table.Flush()
	}
	fmt.Fprintln(out)
	if r.GetRotateAfter() == nil {
		fmt.Fprintln(out, "Rotated: never rotated")
		return
	}
	fmt.Fprintf(out, "Rotated: %s\n", formatTime(r.GetRotateAfter()))
}

// rewrapRow is one key a rewrap left where it was.
type rewrapRow struct{ ID, Reason, Detail string }

// remainingTotal is how many keys a rewrap left: the answer's count, or the
// keys it lists where it gives no count.
func remainingTotal(total int64, listed int) int64 {
	return max(total, int64(listed))
}

// renderRewrap is what a rewrap did and what it left: total keys in all, of
// which remaining are the ones the answer lists.
func renderRewrap(out io.Writer, rewrapped, current, total int64, remaining []rewrapRow) {
	fmt.Fprintf(out, "Re-wrapped: %d\nAlready current: %d\n", rewrapped, current)
	if total == 0 {
		fmt.Fprintln(out, "Remaining: none")
		return
	}
	fmt.Fprintf(out, "Remaining: %d\n", total)
	table := newTable(out)
	fmt.Fprintln(table, "ID\tREASON\tDETAIL")
	for _, r := range remaining {
		fmt.Fprintf(table, "%s\t%s\t%s\n", terminalSafe(r.ID), terminalSafe(r.Reason), terminalSafe(r.Detail))
	}
	_ = table.Flush()
	if more := total - int64(len(remaining)); more > 0 {
		fmt.Fprintf(out, "and %d more\n", more)
	}
}

// remainingError fails a rewrap that left keys where they were, after its
// report is printed: whatever runs next must not remove the old key from
// payload_encryption.allowed_keys.
func remainingError(n int64) error {
	if n == 0 {
		return nil
	}
	return fmt.Errorf("%d keys remain under another key; repeat the rewrap before removing the old key", n)
}
