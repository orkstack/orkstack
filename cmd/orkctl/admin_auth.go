package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
)

func (g *globalFlags) accessClient() orkstackv1connect.AccessServiceClient {
	return orkstackv1connect.NewAccessServiceClient(g.httpClient(), g.baseURL(), g.clientOptions()...)
}

// newAdminAuthCommand groups the deployment's authentication mode
// (docs/AUTHENTICATION.md, "The mode record").
func newAdminAuthCommand(g *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "auth",
		Short: "Read or lower the deployment's authentication mode, and raise its Orker attestation",
		Long: "auth reads the deployment's authentication mode and lowers it. The mode record\n" +
			"holds the highest mode the deployment runs; an engine does not start beneath\n" +
			"it, so a mode comes down by a command and a restart, never by one replica's\n" +
			"configuration.",
	}
	cmd.AddCommand(newAdminAuthStatusCommand(g), newAdminAuthLowerCommand(g), newAdminAuthRaiseCommand(g))
	return cmd
}

func newAdminAuthStatusCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show the authentication mode, the mode record and the engines that do not enforce",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.accessClient().GetAccess(ctx, connect.NewRequest(&orkstackv1.GetAccessRequest{}))
			if err != nil {
				return rpcError("admin auth status", err)
			}
			st := resp.Msg.GetStatus()
			if g.json {
				return writeJSON(cmd.OutOrStdout(), st)
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "engine mode:    %s\n", st.GetEngineMode())
			recorded := st.GetRecordedMode()
			if recorded == "" {
				recorded = "(none)"
			}
			fmt.Fprintf(out, "recorded mode:  %s\n", recorded)
			if st.GetModeRecordMissing() {
				fmt.Fprintln(out, "                the record this engine saw went missing; it wrote it again")
			}
			if p := st.GetModeRecordProblem(); p != "" {
				fmt.Fprintf(out, "record problem: %s\n", assertedName(p))
			}
			if lag := st.GetOrkerAttestationLag(); len(lag) > 0 {
				fmt.Fprintf(out, "attestation lag: %s (this engine's Orker attestation differs from the record's; it grants at most what both grant)\n",
					strings.Join(lag, ", "))
			}
			if st.GetDocumentAge() != nil {
				stale := ""
				if st.GetDocumentStale() {
					stale = " (stale: the store did not answer)"
				}
				fmt.Fprintf(out, "access document: read %s ago%s\n", st.GetDocumentAge().AsDuration().Round(1e9), stale)
			}
			if t := st.GetAssertedSafeFrom(); t != nil {
				fmt.Fprintf(out, "asserted safe:  from %s\n", t.AsTime().Format("2006-01-02T15:04:05Z07:00"))
			}
			if t := st.GetFleetCheckedAt(); t != nil {
				fmt.Fprintf(out, "fleet checked:  %s\n", t.AsTime().Format("2006-01-02T15:04:05Z07:00"))
			}
			for _, e := range st.GetEngines() {
				if e.GetMode() != "enforce" {
					fmt.Fprintf(out, "not enforcing:  %s (%s)\n", assertedName(e.GetId()), assertedName(e.GetMode()))
				}
				if differ := e.GetSettingsDiffer(); len(differ) > 0 {
					fmt.Fprintf(out, "differs:        %s holds another %s\n", assertedName(e.GetId()), assertedName(strings.Join(differ, " and ")))
				}
				if e.GetBelowRecord() {
					fmt.Fprintf(out, "below record:   %s (restart it on the Orker attestation the record holds)\n", assertedName(e.GetId()))
				}
			}
			return nil
		},
	}
}

func newAdminAuthLowerCommand(g *globalFlags) *cobra.Command {
	var (
		acceptDuplicates bool
		attestation      string
		drop             []string
	)
	cmd := &cobra.Command{
		Use:   "lower (MODE | --orker-attestation RUNG [--drop-pool POOL]...)",
		Short: "Lower the deployment's authentication mode to observe or asserted",
		Long: "lower rewrites the mode record to MODE (observe or asserted), below the mode it\n" +
			"names; then restart the engines in MODE. It never raises one: an engine raises\n" +
			"the record when it starts in a higher mode.\n\n" +
			"enforce to observe is never refused. To asserted is refused until the\n" +
			"deployment has been out of enforce for one idempotency key's life (the\n" +
			"longest engine.idempotency_ttl any engine advertises, and five minutes): a\n" +
			"retried submission under a key claimed by a principal would otherwise start a\n" +
			"second run. Lower to observe first; --accept-duplicate-retries skips the wait\n" +
			"and is recorded in the audit trail. It needs access.write at the deployment.\n\n" +
			"--orker-attestation RUNG lowers the mode record's Orker attestation instead:\n" +
			"enforce only to observe, then observe to off a minute later, so every running\n" +
			"engine reads observe first; --drop-pool POOL stops attesting a pool. The mode is\n" +
			"not lowered below enforce while the attestation is enforce.",
		Args: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("orker-attestation") {
				if len(args) != 0 {
					return fmt.Errorf("--orker-attestation lowers the Orker attestation alone: give no MODE")
				}
				return nil
			}
			if len(drop) > 0 {
				return fmt.Errorf("--drop-pool needs --orker-attestation")
			}
			return cobra.ExactArgs(1)(cmd, args)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("orker-attestation") {
				return lowerOrkerAttestation(cmd, g, attestation, drop)
			}
			mode := args[0]
			if mode != "observe" && mode != "asserted" {
				return fmt.Errorf("MODE is observe or asserted, not %q", mode)
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			client := g.accessClient()
			status, err := client.GetAccess(ctx, connect.NewRequest(&orkstackv1.GetAccessRequest{}))
			if err != nil {
				return rpcError("admin auth lower", err)
			}
			resp, err := client.LowerAuthMode(ctx, connect.NewRequest(&orkstackv1.LowerAuthModeRequest{
				Mode: mode, RecordEtag: status.Msg.GetStatus().GetModeRecordEtag(), AcceptDuplicateRetries: acceptDuplicates,
			}))
			if err != nil {
				return rpcError("admin auth lower", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "mode record lowered from %s to %s; restart the engines with auth.mode: %s\n",
				resp.Msg.GetPreviousMode(), resp.Msg.GetMode(), resp.Msg.GetMode())
			return nil
		},
	}
	cmd.Flags().BoolVar(&acceptDuplicates, "accept-duplicate-retries", false,
		"lower to asserted now, accepting that a retried submission may start a second run")
	cmd.Flags().StringVar(&attestation, "orker-attestation", "",
		"lower the mode record's Orker attestation to RUNG (observe, or off from observe) instead of the mode")
	cmd.Flags().StringArrayVar(&drop, "drop-pool", nil, "with --orker-attestation, stop attesting this pool (repeatable)")
	return cmd
}

// lowerOrkerAttestation is lower --orker-attestation RUNG: the record's
// Orker attestation one step down, or pools dropped from it.
func lowerOrkerAttestation(cmd *cobra.Command, g *globalFlags, rung string, drop []string) error {
	ctx, cancel := g.unaryContext(cmd)
	defer cancel()
	client := g.accessClient()
	status, err := client.GetAccess(ctx, connect.NewRequest(&orkstackv1.GetAccessRequest{}))
	if err != nil {
		return rpcError("admin auth lower", err)
	}
	resp, err := client.LowerOrkerAttestation(ctx, connect.NewRequest(&orkstackv1.LowerOrkerAttestationRequest{
		Rung: rung, DropPools: drop, RecordEtag: status.Msg.GetStatus().GetModeRecordEtag()}))
	if err != nil {
		return rpcError("admin auth lower", err)
	}
	if g.json {
		return writeJSON(cmd.OutOrStdout(), resp.Msg)
	}
	pools := "none"
	if len(resp.Msg.GetPools()) > 0 {
		pools = strings.Join(resp.Msg.GetPools(), ", ")
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Orker attestation lowered from %s to %s; attested pools: %s; set auth.orker_attestation: %s in each engine's configuration and restart\n",
		resp.Msg.GetPreviousRung(), resp.Msg.GetRung(), pools, resp.Msg.GetRung())
	return nil
}

// raiseTimeout bounds a raise when --timeout is not given: it reads the
// fleet a third time one minute after it writes.
const raiseTimeout = 3 * time.Minute

func newAdminAuthRaiseCommand(g *globalFlags) *cobra.Command {
	var (
		attestation bool
		replace     []string
	)
	cmd := &cobra.Command{
		Use:   "raise --orker-attestation [--replace-pool POOL]...",
		Short: "Record the answering engine's Orker attestation in the mode record",
		Long: "raise --orker-attestation writes the answering engine's auth.orker_attestation,\n" +
			"and the subjects of each pool its auth.orkers attests, into the mode record, after\n" +
			"checking that every engine of the deployment holds the same configuration and\n" +
			"build capability. It reads the fleet again at once and once more a minute later,\n" +
			"and puts the record back if an engine that does not hold it appears; so it takes\n" +
			"a little over a minute. It never lowers: the rung only rises and every recorded\n" +
			"pool stays. --replace-pool POOL records new subjects for a pool already recorded.\n" +
			"auth.mode is raised by an engine that starts higher, never by this command.\n" +
			"It needs access.write at the deployment.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !attestation {
				return fmt.Errorf("raise raises only the Orker attestation: give --orker-attestation")
			}
			ctx, cancel := g.unaryContext(cmd)
			if !g.timeoutChanged {
				cancel()
				ctx, cancel = context.WithTimeout(cmd.Context(), raiseTimeout)
			}
			defer cancel()
			client := g.accessClient()
			status, err := client.GetAccess(ctx, connect.NewRequest(&orkstackv1.GetAccessRequest{}))
			if err != nil {
				return rpcError("admin auth raise", err)
			}
			resp, err := client.RaiseOrkerAttestation(ctx, connect.NewRequest(&orkstackv1.RaiseOrkerAttestationRequest{
				RecordEtag: status.Msg.GetStatus().GetModeRecordEtag(), ReplacePools: replace,
			}))
			if err != nil {
				return rpcError("admin auth raise", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Orker attestation raised from %s to %s; attested pools: %s\n",
				resp.Msg.GetPreviousRung(), resp.Msg.GetRung(), strings.Join(resp.Msg.GetPools(), ", "))
			return nil
		},
	}
	cmd.Flags().BoolVar(&attestation, "orker-attestation", false, "raise the Orker attestation to the answering engine's")
	cmd.Flags().StringArrayVar(&replace, "replace-pool", nil, "record new subjects for this recorded pool (repeatable)")
	return cmd
}
