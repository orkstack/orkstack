package main

import (
	"fmt"
	"io"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// newAdminIdentityProvidersCommand lists what each pool's Orkers declare
// (IdentityService.ListProviders; docs/PROVIDERS.md).
func newAdminIdentityProvidersCommand(g *globalFlags) *cobra.Command {
	var pool string
	cmd := &cobra.Command{
		Use:   "providers [--pool P]",
		Short: "List the providers each pool's Orkers declare",
		Long: "providers shows, for each pool, every provider any of its live Orkers\n" +
			"declares: its type, the Orkers that declare it, and whether an Orker that\n" +
			"answered lacks it or declares it otherwise. Orkers that did not answer are\n" +
			"listed apart. -j shows each Orker's own declaration.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.identityClient().ListProviders(ctx, connect.NewRequest(&orkstackv1.ListProvidersRequest{Pool: pool}))
			if err != nil {
				return rpcError("admin identity providers", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			renderProviders(cmd.OutOrStdout(), resp.Msg.GetPools())
			return nil
		},
	}
	cmd.Flags().StringVar(&pool, "pool", "", "show this pool alone")
	return cmd
}

func renderProviders(out io.Writer, pools []*orkstackv1.PoolProviders) {
	if len(pools) == 0 {
		fmt.Fprintln(out, "No live Orker answered for any pool.")
		return
	}
	table := newTable(out)
	fmt.Fprintln(table, "POOL\tPROVIDER\tTYPE\tORKERS\tDIFFERS")
	for _, p := range pools {
		if len(p.GetProviders()) == 0 {
			fmt.Fprintf(table, "%s\t-\t-\t-\t-\n", terminalSafe(p.GetPool()))
		}
		for _, d := range p.GetProviders() {
			ids := make([]string, 0, len(d.GetOrkers()))
			for _, o := range d.GetOrkers() {
				ids = append(ids, o.GetOrkerId())
			}
			differs := "-"
			if d.GetDiffers() {
				differs = "yes"
			}
			fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n", terminalSafe(p.GetPool()), terminalSafe(d.GetName()),
				terminalSafe(orDash(d.GetType())), terminalSafe(strings.Join(ids, ", ")), differs)
		}
	}
	_ = table.Flush()
	for _, p := range pools {
		if len(p.GetUnansweredOrkers()) > 0 {
			fmt.Fprintf(out, "%s: did not answer: %s\n", terminalSafe(p.GetPool()), terminalSafe(strings.Join(p.GetUnansweredOrkers(), ", ")))
		}
	}
}

// newNamespaceIdentityCommand reads a namespace's identity policy history
// (docs/TASK_IDENTITY.md, "A namespace's identity policy"). The policy
// itself is shown by namespace get and changed by namespace update.
func newNamespaceIdentityCommand(g *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "identity",
		Short: "Read a namespace's identity policy history",
	}
	cmd.AddCommand(newNamespaceIdentityHistoryCommand(g), newNamespaceIdentityRevisionCommand(g))
	return cmd
}

func newNamespaceIdentityHistoryCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "history [name]",
		Short: "List the identity policy's revisions, newest first",
		Long: "history lists every revision of the namespace's identity policy, newest\n" +
			"first: who wrote it, verified or asserted, and when. A write that lost its\n" +
			"race and an earlier namespace of the same name are never in it. With no\n" +
			"argument it reads the namespace this command would act in.",
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := g.namespace
			if len(args) == 1 {
				name = args[0]
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			all := &orkstackv1.ListNamespaceIdentityRevisionsResponse{}
			seen := map[string]bool{}
			for token := ""; ; {
				resp, err := g.namespaceClient().ListNamespaceIdentityRevisions(ctx, connect.NewRequest(
					&orkstackv1.ListNamespaceIdentityRevisionsRequest{Namespace: name, PageToken: token}))
				if err != nil {
					return rpcError("namespace identity history", err)
				}
				all.Revisions = append(all.Revisions, resp.Msg.GetRevisions()...)
				if token = resp.Msg.GetNextPageToken(); token == "" {
					break
				}
				if seen[token] {
					return fmt.Errorf("namespace identity history: the engine answered page token %q twice", token)
				}
				seen[token] = true
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), all)
			}
			renderIdentityHistory(cmd.OutOrStdout(), all.GetRevisions())
			return nil
		},
	}
}

func newNamespaceIdentityRevisionCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "revision [name] N",
		Short: "Show one revision of the identity policy, with the policy it held",
		Long: "revision shows revision N of the namespace's identity policy: who wrote it,\n" +
			"when, and the policy it held. With one argument, N, it reads the namespace\n" +
			"this command would act in.",
		Args: cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := g.namespace
			if len(args) == 2 {
				name = args[0]
			}
			n, err := strconv.ParseInt(args[len(args)-1], 10, 64)
			if err != nil || n < 1 {
				return fmt.Errorf("namespace identity revision: %q is not a revision; the first is 1", args[len(args)-1])
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			resp, err := g.namespaceClient().GetNamespaceIdentityRevision(ctx, connect.NewRequest(
				&orkstackv1.GetNamespaceIdentityRevisionRequest{Namespace: name, Revision: n}))
			if err != nil {
				return rpcError("namespace identity revision", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			renderIdentityRevision(cmd.OutOrStdout(), resp.Msg.GetRevision())
			return nil
		},
	}
}

func renderIdentityHistory(out io.Writer, revisions []*orkstackv1.NamespaceIdentityRevision) {
	if len(revisions) == 0 {
		fmt.Fprintln(out, "The namespace has no identity policy history.")
		return
	}
	table := newTable(out)
	fmt.Fprintln(table, "REVISION\tWRITTEN AT\tWRITTEN BY\tSHA256")
	for _, r := range revisions {
		fmt.Fprintf(table, "%d\t%s\t%s\t%s\n", r.GetRevision(), formatTime(r.GetWrittenAt()),
			binderLabel(r.GetWrittenBy(), r.GetWrittenByVerified()), terminalSafe(shortSHA(r.GetSha256())))
	}
	_ = table.Flush()
	oldest := revisions[0].GetRevision()
	for _, r := range revisions {
		oldest = min(oldest, r.GetRevision())
	}
	if oldest > 1 {
		fmt.Fprintf(out, "The history ends at revision %d: an earlier revision is no longer stored.\n", oldest)
	}
}

func renderIdentityRevision(out io.Writer, r *orkstackv1.NamespaceIdentityRevision) {
	table := newTable(out)
	fmt.Fprintf(table, "Revision:\t%d\n", r.GetRevision())
	fmt.Fprintf(table, "Written at:\t%s\n", formatTime(r.GetWrittenAt()))
	fmt.Fprintf(table, "Written by:\t%s\n", binderLabel(r.GetWrittenBy(), r.GetWrittenByVerified()))
	fmt.Fprintf(table, "SHA-256:\t%s\n", terminalSafe(orDash(r.GetSha256())))
	id := r.GetIdentity()
	if len(id.GetAudiences())+len(id.GetGrants()) == 0 && id.AttemptsExtra == nil && !id.GetIdentitiesCurrentOnly() {
		fmt.Fprintf(table, "Identity policy:\tnone (cleared)\n")
	} else {
		renderIdentityPolicy(table, id)
	}
	_ = table.Flush()
}

// shortSHA is a digest's first twelve hexadecimal digits.
func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return orDash(sha)
}
