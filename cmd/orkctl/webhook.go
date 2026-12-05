package main

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// webhookEnvelope and webhookListEnvelope preserve the established CLI JSON
// shape while the wire protocol uses the generated WebhookService.
type webhookEnvelope struct {
	Webhook webhooks.Webhook `json:"webhook"`
}

type webhookListEnvelope struct {
	Webhooks []webhooks.Webhook `json:"webhooks"`
}

// optInRunEvents are the run events an empty subscription does not select.
func optInRunEvents() []webhooks.Event {
	return slices.DeleteFunc(webhooks.KnownEvents(), func(e webhooks.Event) bool {
		return slices.Contains(webhooks.RunEvents(), e) || slices.Contains(webhooks.TaskEvents(), e)
	})
}

// eventLines lists events for help text, two spaces in, within 78 columns.
func eventLines(events []webhooks.Event) string {
	var out strings.Builder
	line := " "
	for i, e := range events {
		word := " " + string(e)
		if i < len(events)-1 {
			word += ","
		}
		if len(line)+len(word) > 78 {
			out.WriteString(line + "\n")
			line = " "
		}
		line += word
	}
	return out.String() + line + "\n"
}

func newWebhookCommand(g *globalFlags) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "webhook",
		Short: "Create and inspect run-event callbacks",
		Long: "A webhook receives a signed POST when a run or one of its tasks changes\n" +
			"state.\n\n" +
			"The run's lifecycle, what omitting --event means:\n" + eventLines(webhooks.RunEvents()) +
			"Run events opt-in by name:\n" + eventLines(optInRunEvents()) +
			"Task events, opt-in by name:\n" + eventLines(webhooks.TaskEvents()) + "\n" +
			"Task events are best-effort hints with a short retry budget: a\n" +
			"subscriber that must not miss one reconciles with GetRun.\n\n" +
			"A subscription is deployment-wide unless it names a scope: a namespace\n" +
			"(-n), an orkflow (--orkflow) and a task (--task), each an exact match. An\n" +
			"orkflow is the run's own namespace's: another namespace's shared orkflow of\n" +
			"that name is never one.\n\n" +
			"What each delivery did is recorded; `deliveries` lists the records, `delivery`\n" +
			"shows one, `redeliver` sends one again by hand.",
	}
	cmd.AddCommand(
		newWebhookCreateCommand(g),
		newWebhookListCommand(g),
		newWebhookUpdateCommand(g),
		newWebhookDeleteCommand(g),
		newWebhookDeliveriesCommand(g),
		newWebhookDeliveryCommand(g),
		newWebhookRedeliverCommand(g),
	)
	return cmd
}

func newWebhookCreateCommand(g *globalFlags) *cobra.Command {
	var (
		events      []string
		secret      string
		orkflowName string
		taskID      string
		name        string
		plaintext   bool
	)
	cmd := &cobra.Command{
		Use:   "create <url>",
		Short: "Create a webhook: a callback URL for run events",
		Long: "Create a webhook that calls a URL. Repeat --event to select transitions;\n" +
			"omitting it subscribes to a run's start, its endings and RUN_RESUMED. Every\n" +
			"other event is opt-in; task events are best-effort hints: reconcile with\n" +
			"GetRun if one must not be missed.\n\n" +
			"Scope defaults to every namespace; only an explicit -n narrows it.\n" +
			"ORK_NAMESPACE and the saved default do not apply here. --orkflow (the\n" +
			"run's own namespace's, never another's shared one) and --task narrow\n" +
			"further; each is an exact match, empty means every, and\n" +
			"--task needs at least one TASK_* event.\n\n" +
			"--name gives the subscription a handle, unique in its namespace scope,\n" +
			"by which an automation document addresses it; it needs an explicit -n.\n\n" +
			"A run whose data is encrypted is sent to this URL, in plaintext, only with\n" +
			"--acknowledge-plaintext-runs: without it no delivery is made of such a\n" +
			"run. The acknowledgment is for this URL and scope.\n\n" +
			"The signing secret is printed once, here. Deliveries carry it as\n" +
			"an HMAC-SHA256 of the request body in the " + webhooks.SignatureHeader + " header.",
		Example: "  orkctl webhook create https://example.test/hooks --event RUN_SUCCEEDED --event RUN_FAILED\n" +
			"  orkctl webhook create https://example.test/load -n analytics --orkflow nightly-etl \\\n" +
			"      --task extract --event TASK_SUCCEEDED",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			// Reject an unknown event before a round trip, and normalize the
			// spelling so the server sees canonical names.
			selected := make([]orkstackv1.EventType, 0, len(events))
			parsed := make([]webhooks.Event, 0, len(events))
			for _, raw := range events {
				for _, part := range strings.Split(raw, ",") {
					if strings.TrimSpace(part) == "" {
						continue
					}
					event, err := webhooks.ParseEvent(part)
					if err != nil {
						return err
					}
					selected = append(selected, eventType(event))
					parsed = append(parsed, event)
				}
			}
			if _, err := webhooks.ValidateURL(args[0]); err != nil {
				return err
			}
			// A subscription's default scope is every namespace, so only an
			// explicit -n narrows it: a saved or environment namespace
			// silently narrowing an audit sink would invert its meaning.
			namespace := ""
			if cmd.Flags().Changed("namespace") {
				namespace = g.namespace
			}
			if err := webhooks.ValidateScope(namespace, orkflowName, taskID, parsed); err != nil {
				return err
			}
			if err := webhooks.ValidateName(name, namespace); err != nil {
				return err
			}

			ctx, cancel := g.unaryContext(cmd)
			defer cancel()

			response, err := g.webhookClient().RegisterWebhook(ctx, connect.NewRequest(&orkstackv1.RegisterWebhookRequest{
				Url: args[0], Events: selected, Secret: secret,
				Namespace: namespace, OrkflowName: orkflowName, TaskId: taskID, Name: name,
				AcknowledgePlaintextRuns: plaintext,
			}))
			if err != nil {
				return err
			}
			hook := webhookFromProto(response.Msg.GetWebhook())
			hook.Secret = response.Msg.GetSecret()
			if g.json {
				return writeGoJSON(cmd.OutOrStdout(), webhookEnvelope{Webhook: hook})
			}
			return renderWebhookCreated(cmd.OutOrStdout(), hook)
		},
	}
	cmd.Flags().StringArrayVar(&events, "event", nil,
		"event to subscribe to (repeatable): "+strings.Join(eventNames(), " | "))
	cmd.Flags().StringVar(&secret, "secret", "",
		"signing secret to use instead of a generated one")
	cmd.Flags().StringVar(&orkflowName, "orkflow", "",
		"narrow to runs of this orkflow of the run's own namespace (exact name; empty means every orkflow)")
	cmd.Flags().StringVarP(&taskID, "task", "t", "",
		"narrow task events to this task (exact id; needs a TASK_* --event)")
	cmd.Flags().StringVar(&name, "name", "",
		"handle an automation document addresses this subscription by (needs -n)")
	cmd.Flags().BoolVar(&plaintext, "acknowledge-plaintext-runs", false,
		"send runs whose data is encrypted to this URL, in plaintext (without it none is sent)")
	return cmd
}

func newWebhookUpdateCommand(g *globalFlags) *cobra.Command {
	var (
		name           string
		target         string
		events         []string
		clearEvents    bool
		deploymentWide bool
		orkflowName    string
		taskID         string
		plaintext      bool
	)
	cmd := &cobra.Command{
		Use:   "update <id>",
		Short: "Rename, re-point or re-scope a webhook in place, keeping its secret",
		Long: "update changes a subscription's name, URL, events and scope in place. Its\n" +
			"id and signing secret never change, so a receiver keeps verifying and the\n" +
			"subscription's delivery history stays continuous.\n\n" +
			"Only the flags given change anything: --event replaces the event list,\n" +
			"--clear-events empties it (the run's lifecycle), an explicit -n sets the\n" +
			"namespace scope and --deployment-wide clears it, --orkflow \"\" and\n" +
			"--task \"\" clear those, --name \"\" makes the subscription unnamed. A\n" +
			"name needs a namespace scope. Rotating a secret is delete then create.\n\n" +
			"--acknowledge-plaintext-runs (or =false to withdraw it) says whether runs\n" +
			"whose data is encrypted are sent to the subscription in plaintext. It is\n" +
			"given for one URL and one scope: moving a subscription that has it to\n" +
			"another URL or scope must say it again, or the update is refused.",
		Example: "  orkctl webhook update wh-9f2e07c1a4b3d58e --name etl-loader\n" +
			"  orkctl webhook update wh-9f2e07c1a4b3d58e --url https://hooks.example.test/v2",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id := args[0]
			if clearEvents && cmd.Flags().Changed("event") {
				return fmt.Errorf("--event and --clear-events are mutually exclusive")
			}
			if deploymentWide && cmd.Flags().Changed("namespace") {
				return fmt.Errorf("-n and --deployment-wide are mutually exclusive")
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()

			listed, err := g.webhookClient().ListWebhooks(ctx, connect.NewRequest(&orkstackv1.ListWebhooksRequest{
				Filters: []*orkstackv1.FieldFilter{equalsFilter("id", id)},
			}))
			if err != nil {
				return rpcError("update webhook", err)
			}
			var current *orkstackv1.Webhook
			for _, hook := range listed.Msg.GetWebhooks() {
				if hook.GetId() == id {
					current = hook
				}
			}
			if current == nil {
				return fmt.Errorf("update webhook: not_found: webhook %q not found", id)
			}
			req := &orkstackv1.UpdateWebhookRequest{
				Id: id, Name: current.GetName(), Url: current.GetUrl(), Events: current.GetEvents(),
				Namespace: current.GetNamespace(), OrkflowName: current.GetOrkflowName(), TaskId: current.GetTaskId(),
			}
			if cmd.Flags().Changed("name") {
				req.Name = name
			}
			if cmd.Flags().Changed("url") {
				req.Url = target
			}
			if cmd.Flags().Changed("event") {
				req.Events = nil
				for _, raw := range events {
					for _, part := range strings.Split(raw, ",") {
						if strings.TrimSpace(part) == "" {
							continue
						}
						event, err := webhooks.ParseEvent(part)
						if err != nil {
							return err
						}
						req.Events = append(req.Events, eventType(event))
					}
				}
			}
			if clearEvents {
				req.Events = nil
			}
			// Only an explicit -n sets the scope, as on create: a saved or
			// environment namespace must never re-scope a subscription.
			if cmd.Flags().Changed("namespace") {
				req.Namespace = g.namespace
			}
			if deploymentWide {
				req.Namespace = ""
			}
			if cmd.Flags().Changed("orkflow") {
				req.OrkflowName = orkflowName
			}
			if cmd.Flags().Changed("task") {
				req.TaskId = taskID
			}
			if cmd.Flags().Changed("acknowledge-plaintext-runs") {
				req.AcknowledgePlaintextRuns = &plaintext
			}
			if _, err := webhooks.ValidateURL(req.Url); err != nil {
				return err
			}
			parsed := make([]webhooks.Event, 0, len(req.Events))
			for _, event := range req.Events {
				if p, err := webhooks.ParseEvent(event.String()); err == nil {
					parsed = append(parsed, p)
				}
			}
			if err := webhooks.ValidateScope(req.Namespace, req.OrkflowName, req.TaskId, parsed); err != nil {
				return err
			}
			if err := webhooks.ValidateName(req.Name, req.Namespace); err != nil {
				if deploymentWide {
					return fmt.Errorf("--deployment-wide would leave subscription %s named %q: %w (clear it with --name \"\")", id, req.Name, err)
				}
				return err
			}
			response, err := g.webhookClient().UpdateWebhook(ctx, connect.NewRequest(req))
			if err != nil {
				return rpcError("update webhook", err)
			}
			hook := webhookFromProto(response.Msg.GetWebhook())
			if g.json {
				return writeGoJSON(cmd.OutOrStdout(), webhookEnvelope{Webhook: hook})
			}
			return renderWebhookUpdated(cmd.OutOrStdout(), hook)
		},
	}
	cmd.Flags().StringVar(&name, "name", "", "new handle (\"\" makes the subscription unnamed; needs a namespace scope)")
	cmd.Flags().StringVar(&target, "url", "", "new callback URL")
	cmd.Flags().StringArrayVar(&events, "event", nil, "replace the event list (repeatable): "+strings.Join(eventNames(), " | "))
	cmd.Flags().BoolVar(&clearEvents, "clear-events", false, "empty the event list: the run's lifecycle")
	cmd.Flags().BoolVar(&deploymentWide, "deployment-wide", false, "clear the namespace scope")
	cmd.Flags().StringVar(&orkflowName, "orkflow", "", "narrow to runs of this orkflow of the run's own namespace (\"\" clears it)")
	cmd.Flags().StringVarP(&taskID, "task", "t", "", "narrow task events to this task (\"\" clears it)")
	cmd.Flags().BoolVar(&plaintext, "acknowledge-plaintext-runs", false,
		"send runs whose data is encrypted, in plaintext (=false withdraws it)")
	return cmd
}

// renderWebhookUpdated prints an updated subscription. The secret is never in
// an update's request or response, so there is no row for it.
func renderWebhookUpdated(out io.Writer, hook webhooks.Webhook) error {
	fmt.Fprintf(out, "Updated webhook %s\n", hook.ID)
	table := newTable(out)
	fmt.Fprintf(table, "NAME\t%s\n", orDash(hook.Name))
	fmt.Fprintf(table, "URL\t%s\n", hook.URL)
	fmt.Fprintf(table, "EVENTS\t%s\n", webhookEventCell(hook))
	fmt.Fprintf(table, "SCOPE\t%s\n", webhookScopeCell(hook))
	fmt.Fprintf(table, "ENCRYPTED RUNS\t%s\n", webhookPlaintextCell(hook))
	if err := table.Flush(); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	fmt.Fprintln(out, "\nThe signing secret is unchanged.")
	return nil
}

func newWebhookListCommand(g *globalFlags) *cobra.Command {
	var filterTexts *[]string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List webhooks",
		Long: "list shows the deployment's webhook subscriptions, narrowed by --filter\n" +
			"(--filter namespace= keeps the deployment-wide ones).",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			filters, err := parseFilterFlags(*filterTexts)
			if err != nil {
				return err
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()

			response, err := g.webhookClient().ListWebhooks(ctx, connect.NewRequest(&orkstackv1.ListWebhooksRequest{Filters: filters}))
			if err != nil {
				return rpcError("list webhooks", err)
			}
			hooks := make([]webhooks.Webhook, 0, len(response.Msg.GetWebhooks()))
			for _, hook := range response.Msg.GetWebhooks() {
				hooks = append(hooks, webhookFromProto(hook))
			}
			if g.json {
				return writeGoJSON(cmd.OutOrStdout(), webhookListEnvelope{Webhooks: hooks})
			}
			if len(filters) > 0 && len(hooks) == 0 {
				fmt.Fprint(cmd.OutOrStdout(), noMatchSentence("webhooks", filters))
				return nil
			}
			return renderWebhookList(cmd.OutOrStdout(), hooks)
		},
	}
	filterTexts = addFilterFlag(cmd, &orkstackv1.ListWebhooksRequest{})
	return cmd
}

func newWebhookDeleteCommand(g *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete a webhook",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()

			if _, err := g.webhookClient().DeleteWebhook(ctx, connect.NewRequest(&orkstackv1.DeleteWebhookRequest{Id: args[0]})); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Deleted webhook %s\n", args[0])
			return nil
		},
	}
}

func eventType(event webhooks.Event) orkstackv1.EventType {
	return orkstackv1.EventType(orkstackv1.EventType_value["EVENT_TYPE_"+string(event)])
}

func webhookFromProto(hook *orkstackv1.Webhook) webhooks.Webhook {
	if hook == nil {
		return webhooks.Webhook{}
	}
	events := make([]webhooks.Event, 0, len(hook.GetEvents()))
	for _, event := range hook.GetEvents() {
		if parsed, err := webhooks.ParseEvent(event.String()); err == nil {
			events = append(events, parsed)
		}
	}
	created := time.Time{}
	if hook.GetCreatedAt() != nil {
		created = hook.GetCreatedAt().AsTime().UTC()
	}
	out := webhooks.Webhook{
		ID: hook.GetId(), URL: hook.GetUrl(), Events: events, CreatedAt: created,
		Namespace: hook.GetNamespace(), OrkflowName: hook.GetOrkflowName(), TaskID: hook.GetTaskId(),
		Name: hook.GetName(),
	}
	if hook.GetPlaintextRunsAcknowledged() {
		// Display only: the server answers whether it holds for the URL and
		// scope as they are, so it is rebuilt from them to render the cell.
		// It is not the stored record and is never sent back.
		out.PlaintextAck = webhooks.AcknowledgmentOf(out)
	}
	return out
}

// webhookPlaintextCell says whether runs whose data is encrypted are sent to
// a subscription.
func webhookPlaintextCell(hook webhooks.Webhook) string {
	if hook.AcceptsPlaintextRuns() {
		return "sent in plaintext"
	}
	return "not sent"
}

func renderWebhookCreated(out io.Writer, hook webhooks.Webhook) error {
	fmt.Fprintf(out, "Created webhook %s\n", hook.ID)
	table := newTable(out)
	if hook.Name != "" {
		fmt.Fprintf(table, "NAME\t%s\n", hook.Name)
	}
	fmt.Fprintf(table, "URL\t%s\n", hook.URL)
	fmt.Fprintf(table, "EVENTS\t%s\n", webhookEventCell(hook))
	fmt.Fprintf(table, "SCOPE\t%s\n", webhookScopeCell(hook))
	fmt.Fprintf(table, "ENCRYPTED RUNS\t%s\n", webhookPlaintextCell(hook))
	fmt.Fprintf(table, "SECRET\t%s\n", orDash(hook.Secret))
	if err := table.Flush(); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	fmt.Fprintf(out, "\nThe secret is shown once. Deliveries sign the request body with it (%s).\n",
		webhooks.SignatureHeader)
	return nil
}

func renderWebhookList(out io.Writer, hooks []webhooks.Webhook) error {
	if len(hooks) == 0 {
		fmt.Fprintln(out, "No webhooks.")
		return nil
	}
	table := newTable(out)
	fmt.Fprintln(table, "ID\tNAME\tURL\tEVENTS\tSCOPE\tENCRYPTED RUNS\tCREATED")
	for _, hook := range hooks {
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			hook.ID, orDash(hook.Name), hook.URL, webhookEventCell(hook), webhookScopeCell(hook), webhookPlaintextCell(hook), hook.CreatedAt.UTC().Format(time.RFC3339))
	}
	if err := table.Flush(); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	return nil
}

// webhookEventCell renders a subscription's events; none means all of them.
func webhookEventCell(hook webhooks.Webhook) string {
	if len(hook.Events) == 0 {
		return "ALL"
	}
	names := make([]string, 0, len(hook.Events))
	for _, event := range hook.Events {
		names = append(names, string(event))
	}
	return strings.Join(names, ",")
}

// webhookScopeCell renders a subscription's scope positionally as
// namespace/orkflow/task with "*" for an unset component, or ALL when all three
// are unset. "/" and "*" cannot occur in a slug, so the cell is unambiguous.
func webhookScopeCell(hook webhooks.Webhook) string {
	if hook.Namespace == "" && hook.OrkflowName == "" && hook.TaskID == "" {
		return "ALL"
	}
	part := func(value string) string {
		if value == "" {
			return "*"
		}
		return value
	}
	return part(hook.Namespace) + "/" + part(hook.OrkflowName) + "/" + part(hook.TaskID)
}

// eventNames lists the subscribable transitions for flag help.
func eventNames() []string {
	names := make([]string, 0, len(webhooks.KnownEvents()))
	for _, event := range webhooks.KnownEvents() {
		names = append(names, string(event))
	}
	return names
}
