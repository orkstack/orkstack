package main

import (
	"fmt"
	"io"
	"text/tabwriter"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// sourceTokensPage is how many records one page of event-source tokens
// lists: a source that refreshes hourly writes thousands a year.
const sourceTokensPage = 50

// newEventSourceTokensCommand lists what a source's instances were issued:
// each token's claims, never a token (docs/TASK_IDENTITY.md, "An event
// source's instance").
func newEventSourceTokensCommand(g *globalFlags) *cobra.Command {
	var instance int32
	var pageToken string
	cmd := &cobra.Command{
		Use:   "tokens <name>",
		Short: "List the identity tokens an event source's instances were issued",
		Long: "tokens lists one line a token each mint of the source's instances issued, fifty\n" +
			"records a page, by instance, epoch and attempt and then in the order they were\n" +
			"issued: the instance, its epoch and attempt, the identity, its audience and\n" +
			"subject, the token's id and when it expires. No token is ever shown or kept.\n" +
			"--page-token continues a listing.",
		Example: "  orkctl event-source tokens orders --instance 1",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			req := &orkstackv1.ListIssuedTokensRequest{Namespace: g.namespace, EventSource: args[0], PageSize: sourceTokensPage, PageToken: pageToken}
			if cmd.Flags().Changed("instance") {
				req.Instance = &instance
			}
			resp, err := g.identityClient().ListIssuedTokens(ctx, connect.NewRequest(req))
			if err != nil {
				return rpcError("event-source tokens", err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), resp.Msg)
			}
			if err := renderSourceTokens(cmd.OutOrStdout(), resp.Msg.GetRecords()); err != nil {
				return err
			}
			if next := resp.Msg.GetNextPageToken(); next != "" {
				fmt.Fprintf(cmd.ErrOrStderr(), "More: orkctl event-source tokens %s --page-token %s\n", args[0], next)
			}
			return nil
		},
	}
	cmd.Flags().Int32Var(&instance, "instance", 0, "only this instance's, every epoch of it")
	cmd.Flags().StringVar(&pageToken, "page-token", "", "continue a listing where its last page ended")
	return cmd
}

func renderSourceTokens(out io.Writer, records []*orkstackv1.IssuedTokenRecord) error {
	if len(records) == 0 {
		_, err := fmt.Fprintln(out, "No token was issued to this source's instances.")
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "INSTANCE\tEPOCH\tATTEMPT\tIDENTITY\tAUDIENCE\tSUBJECT\tJTI\tORKER\tEXPIRES")
	for _, r := range records {
		for _, t := range r.GetTokens() {
			fmt.Fprintf(w, "%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\n", r.GetInstance(), r.GetEpoch(), r.GetAttempt(), t.GetName(), t.GetAudience(),
				t.GetSubject(), t.GetJti(), r.GetOrkerId(), formatTime(t.GetExpiresAt()))
		}
	}
	return w.Flush()
}
