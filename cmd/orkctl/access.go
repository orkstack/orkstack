package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/accessdoc"
)

func newAccessCommand(g *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "access",
		Short: "Apply and export the access document",
		Long: "The access document (kind: Access) declares the deployment's custom roles,\n" +
			"bindings, service accounts and disabled principals, authored as YAML and\n" +
			"kept in Git (docs/ACCESS.md). apply plans it against the stored document\n" +
			"and sends each planned write in order; export prints the stored document\n" +
			"as one. orkctl admin binding, role and service-account change one thing at\n" +
			"a time.",
	}
	cmd.AddCommand(newAccessApplyCommand(g), newAccessExportCommand(g))
	return cmd
}

type accessApplyOptions struct {
	dryRun, check, prune bool
	expectPlan           string
	repin                []string
}

func newAccessApplyCommand(g *globalFlags) *cobra.Command {
	var opts accessApplyOptions
	cmd := &cobra.Command{
		Use:   "apply <file>",
		Short: "Apply an access document",
		Long: "apply plans the access document (kind: Access) against the stored one, then\n" +
			"sends each planned write to the existing RPC it names, in order, each with\n" +
			"the etag the write before it answered. Nothing is written when the plan has\n" +
			"an error.\n\n" +
			"--dry-run prints the plan and writes nothing. --check is a dry run that\n" +
			"exits 4 when anything would change. Only --prune deletes roles, bindings\n" +
			"and service accounts the document does not declare, and enables principals\n" +
			"it no longer lists as disabled. --expect-plan refuses a plan whose digest\n" +
			"differs from the one reviewed.\n\n" +
			"A binding at a namespace or an Orkflow is pinned to the one it names when\n" +
			"it is saved; one made again under its name since is matched by no stale\n" +
			"binding, which the plan warns of. --repin NAME pins it again.",
		Example: "  orkctl access apply access.ork.yaml --dry-run\n" +
			"  orkctl access apply access.ork.yaml --check\n" +
			"  orkctl access apply access.ork.yaml --prune --expect-plan sha256:3f9a…\n" +
			"  orkctl access apply access.ork.yaml --repin payments-developers",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.dryRun && opts.check {
				return fmt.Errorf("--check is a dry run already; give one of --dry-run and --check")
			}
			return runAccessApply(cmd, g, args[0], opts)
		},
	}
	cmd.Flags().BoolVar(&opts.dryRun, "dry-run", false, "print the plan and write nothing")
	cmd.Flags().BoolVar(&opts.check, "check", false, "a dry run that exits 4 when anything would change")
	cmd.Flags().BoolVar(&opts.prune, "prune", false, "also delete what the document no longer declares")
	cmd.Flags().StringVar(&opts.expectPlan, "expect-plan", "", "refuse unless the plan digest equals this one (sha256:HEX)")
	cmd.Flags().StringArrayVar(&opts.repin, "repin", nil, "NAME: pin this binding again to what its scope names now (repeatable)")
	return cmd
}

func runAccessApply(cmd *cobra.Command, g *globalFlags, path string, opts accessApplyOptions) error {
	source, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("access apply: %w", err)
	}
	client := g.accessClient()
	ctx, cancel := g.unaryContext(cmd)
	defer cancel()
	resp, err := client.PlanAccess(ctx, connect.NewRequest(&orkstackv1.PlanAccessRequest{
		Yaml: string(source), Prune: opts.prune, Repin: opts.repin}))
	if connect.CodeOf(err) == connect.CodeUnimplemented || connect.CodeOf(err) == connect.CodeNotFound {
		return fmt.Errorf("access apply: this engine does not plan access documents; upgrade the engine")
	}
	if err != nil {
		return rpcError("access apply", err)
	}
	plan := resp.Msg
	out := cmd.OutOrStdout()
	var changes int
	if g.json && (opts.dryRun || opts.check) {
		// The plan as JSON; then the same refusals and exit codes as the
		// text form, so a gate reading JSON is held to them too.
		if err := writeJSON(out, plan); err != nil {
			return err
		}
		changes = accessChanges(plan)
	} else {
		changes = printAccessPlan(out, path, plan)
	}
	if errs := accessPlanErrors(plan); errs > 0 {
		return &exitCodeError{code: exitError, err: fmt.Errorf("access apply refused: the plan has %d error(s); nothing was written", errs)}
	}
	if opts.expectPlan != "" && opts.expectPlan != plan.GetPlanDigest() {
		return &exitCodeError{code: exitError, err: fmt.Errorf("access apply: the plan digest %s differs from --expect-plan %s: "+
			"the document or the stored one changed since it was reviewed; nothing was written", plan.GetPlanDigest(), opts.expectPlan)}
	}
	switch {
	case opts.check && changes > 0:
		return &exitCodeError{code: exitApplyCheckChanges, err: fmt.Errorf("access apply --check: the document differs from what is stored")}
	case opts.dryRun || opts.check || changes == 0:
		return nil
	}
	applied, err := sendAccessPlan(ctx, client, plan)
	if err != nil {
		return &exitCodeError{code: exitError, err: fmt.Errorf("access apply failed after %d of %d change(s); run it again: it plans from what is now stored: %w",
			applied, changes, err)}
	}
	fmt.Fprintf(out, "applied %d changes\n", applied)
	return nil
}

// accessMark is a step's mark, as automation apply's plan prints it.
func accessMark(a orkstackv1.AutomationAction) string {
	switch a {
	case orkstackv1.AutomationAction_AUTOMATION_ACTION_CREATE:
		return "+"
	case orkstackv1.AutomationAction_AUTOMATION_ACTION_UPDATE:
		return "~"
	case orkstackv1.AutomationAction_AUTOMATION_ACTION_DELETE:
		return "-"
	case orkstackv1.AutomationAction_AUTOMATION_ACTION_UNDECLARED:
		return "?"
	}
	return " "
}

// printAccessPlan prints the plan's changes, its undeclared objects, its
// issues and warnings, and its digest; it answers how many changes there are.
func printAccessPlan(w io.Writer, path string, plan *orkstackv1.PlanAccessResponse) int {
	fmt.Fprintf(w, "%s:\n", path)
	changes := 0
	for _, s := range plan.GetSteps() {
		a := s.GetAction()
		if a == orkstackv1.AutomationAction_AUTOMATION_ACTION_UNCHANGED {
			continue
		}
		if accessdoc.Actionable(a) {
			changes++
		}
		fmt.Fprintf(w, "  %s %s\n", accessMark(a), terminalSafe(s.GetSummary()))
		for _, c := range s.GetChanges() {
			fmt.Fprintf(w, "      %s: %s -> %s\n", terminalSafe(c.GetField()), orDash(terminalSafe(c.GetBefore())), orDash(terminalSafe(c.GetAfter())))
		}
	}
	for _, issue := range plan.GetIssues() {
		at := ""
		if issue.GetField() != "" {
			at = issue.GetField() + ": "
		}
		fmt.Fprintf(w, "  error: %s%s\n", terminalSafe(at), terminalSafe(issue.GetMessage()))
	}
	for _, warning := range plan.GetWarnings() {
		fmt.Fprintf(w, "  warning: %s\n", terminalSafe(warning))
	}
	if changes == 0 && accessPlanErrors(plan) == 0 {
		fmt.Fprintln(w, "  no changes")
	}
	if d := plan.GetPlanDigest(); d != "" {
		fmt.Fprintf(w, "plan: %s\n", d)
	}
	return changes
}

// accessChanges counts the plan's actionable steps.
func accessChanges(plan *orkstackv1.PlanAccessResponse) int {
	n := 0
	for _, s := range plan.GetSteps() {
		if accessdoc.Actionable(s.GetAction()) {
			n++
		}
	}
	return n
}

func accessPlanErrors(plan *orkstackv1.PlanAccessResponse) int {
	n := 0
	for _, issue := range plan.GetIssues() {
		if issue.GetSeverity() == orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_ERROR {
			n++
		}
	}
	return n
}

// sendAccessPlan sends each step's request in order, each with the etag the
// one before it answered, and answers how many it sent.
func sendAccessPlan(ctx context.Context, client orkstackv1connect.AccessServiceClient, plan *orkstackv1.PlanAccessResponse) (int, error) {
	etag, sent := plan.GetEtag(), 0
	for _, s := range plan.GetSteps() {
		if !accessdoc.Actionable(s.GetAction()) {
			continue
		}
		next, err := sendAccessStep(ctx, client, s, etag)
		if err != nil {
			return sent, fmt.Errorf("%s: %w", s.GetSummary(), rpcError("access apply", err))
		}
		sent++
		if next == "" {
			// Without an etag the next change would not be checked against
			// the document this one left; stop rather than send it unchecked.
			return sent, fmt.Errorf("%s: the engine answered no etag, so the changes after it were not sent", s.GetSummary())
		}
		etag = next
	}
	return sent, nil
}

func sendAccessStep(ctx context.Context, c orkstackv1connect.AccessServiceClient, s *orkstackv1.AccessStep, etag string) (string, error) {
	switch r := s.GetRequest().(type) {
	case *orkstackv1.AccessStep_CreateRole:
		r.CreateRole.Etag = etag
		resp, err := c.CreateRole(ctx, connect.NewRequest(r.CreateRole))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_UpdateRole:
		r.UpdateRole.Etag = etag
		resp, err := c.UpdateRole(ctx, connect.NewRequest(r.UpdateRole))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_DeleteRole:
		r.DeleteRole.Etag = etag
		resp, err := c.DeleteRole(ctx, connect.NewRequest(r.DeleteRole))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_CreateBinding:
		r.CreateBinding.Etag = etag
		resp, err := c.CreateBinding(ctx, connect.NewRequest(r.CreateBinding))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_UpdateBinding:
		r.UpdateBinding.Etag = etag
		resp, err := c.UpdateBinding(ctx, connect.NewRequest(r.UpdateBinding))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_DeleteBinding:
		r.DeleteBinding.Etag = etag
		resp, err := c.DeleteBinding(ctx, connect.NewRequest(r.DeleteBinding))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_CreateServiceAccount:
		r.CreateServiceAccount.Etag = etag
		resp, err := c.CreateServiceAccount(ctx, connect.NewRequest(r.CreateServiceAccount))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_UpdateServiceAccount:
		r.UpdateServiceAccount.Etag = etag
		resp, err := c.UpdateServiceAccount(ctx, connect.NewRequest(r.UpdateServiceAccount))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_DeleteServiceAccount:
		r.DeleteServiceAccount.Etag = etag
		resp, err := c.DeleteServiceAccount(ctx, connect.NewRequest(r.DeleteServiceAccount))
		return answeredEtag(resp, err)
	case *orkstackv1.AccessStep_SetPrincipalDisabled:
		r.SetPrincipalDisabled.Etag = etag
		resp, err := c.SetPrincipalDisabled(ctx, connect.NewRequest(r.SetPrincipalDisabled))
		return answeredEtag(resp, err)
	}
	return "", errors.New("the step carries no request this release can send")
}

// answeredEtag is the etag a write answered.
func answeredEtag[T any, P interface {
	*T
	GetEtag() string
}](resp *connect.Response[T], err error) (string, error) {
	if err != nil {
		return "", err
	}
	return P(resp.Msg).GetEtag(), nil
}

func newAccessExportCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "export",
		Short: "Print the stored access document as kind: Access",
		Long: "export prints the stored access document as the kind: Access document an\n" +
			"apply would make no change from, so access managed by hand can start\n" +
			"being reviewed in Git (docs/ACCESS.md):\n\n" +
			"  orkctl access export > access.ork.yaml\n\n" +
			"It holds no pin, key id or revision: those are the store's.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.accessClient().ExportAccess(ctx, connect.NewRequest(&orkstackv1.ExportAccessRequest{}))
			if connect.CodeOf(err) == connect.CodeUnimplemented || connect.CodeOf(err) == connect.CodeNotFound {
				return fmt.Errorf("access export: this engine does not export access documents; upgrade the engine")
			}
			if err != nil {
				return rpcError("access export", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			if _, err := fmt.Fprint(cmd.OutOrStdout(), resp.Msg.GetYaml()); err != nil {
				return fmt.Errorf("write output: %w", err)
			}
			return nil
		},
	}
}
