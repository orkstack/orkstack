package task

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
)

// ErrNamespaceMissing is a cluster that does not have the configured Temporal
// namespace, where temporal.manage_namespace is false: the binary may not
// create it, so it refuses to start.
var ErrNamespaceMissing = errors.New("temporal namespace does not exist")

// CheckNamespace is EnsureNamespace for a cluster OrkStack does not
// administer (temporal.manage_namespace false): it describes the namespace and
// refuses when the cluster does not have it, and registers nothing.
func CheckNamespace(ctx context.Context, temporalClient client.Client, namespace string) error {
	return checkNamespace(ctx, temporalClient.WorkflowService(), namespace)
}

func checkNamespace(ctx context.Context, svc namespaceRegistrar, namespace string) error {
	if namespace == "" || namespace == client.DefaultNamespace {
		return nil
	}
	_, err := svc.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
	switch {
	case err == nil:
		return nil
	case grpcCode(err) == codes.NotFound:
		return fmt.Errorf("%w: temporal namespace %q is not on the cluster, and temporal.manage_namespace is false, "+
			"so OrkStack may not create it; create it in the cluster's own control plane "+
			"(on a self-hosted cluster: temporal operator namespace create --namespace %s --retention <the retention docs/DEPLOY.md names>): %w",
			ErrNamespaceMissing, namespace, namespace, err)
	default:
		return fmt.Errorf("describe temporal namespace %q: %w", namespace, err)
	}
}

// runIndexGroup is one answer of IndexAnswers: the attributes it needs, all of
// them, and what a cluster without them costs.
type runIndexGroup struct {
	attrs       map[string]enumspb.IndexedValueType
	set         func(*IndexAnswers)
	consequence string
}

// runIndexGroups are the indexes a deployment uses, each the answer
// EnsureSearchAttributes gives for it, so a cluster that lacks one keeps the
// others in both modes.
var runIndexGroups = []runIndexGroup{
	{
		attrs:       map[string]enumspb.IndexedValueType{SearchAttrOrkflowNamespace: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		set:         func(a *IndexAnswers) { a.Namespace = true },
		consequence: "listing a namespace's live runs scans the whole index",
	},
	{
		attrs: map[string]enumspb.IndexedValueType{
			SearchAttrOrkflowOriginKind: enumspb.INDEXED_VALUE_TYPE_KEYWORD,
			SearchAttrOrkflowOriginId:   enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		},
		set:         func(a *IndexAnswers) { a.Origin = true },
		consequence: "filtering runs by origin walks the whole index",
	},
	{
		attrs:       map[string]enumspb.IndexedValueType{SearchAttrOrkflowOriginRootRunId: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		set:         func(a *IndexAnswers) { a.Root = true },
		consequence: "filtering runs by root run walks the whole index",
	},
	{
		attrs:       map[string]enumspb.IndexedValueType{SearchAttrOrkflowRunPaused: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		set:         func(a *IndexAnswers) { a.Paused = true },
		consequence: "a paused run is listed as running",
	},
	{
		attrs:       map[string]enumspb.IndexedValueType{SearchAttrOrkflowResultsRecorded: enumspb.INDEXED_VALUE_TYPE_KEYWORD},
		set:         func(a *IndexAnswers) { a.ResultsRecorded = true },
		consequence: "orkctl run records --not-applied and the results_recorded run filter are refused",
	},
	{
		attrs:       concurrencySearchAttributes,
		set:         func(a *IndexAnswers) { a.Concurrency = true },
		consequence: "concurrency limits cannot be held on this cluster",
	},
}

// CheckSearchAttributes is EnsureSearchAttributes for a cluster OrkStack does
// not administer: it reads which attributes the namespace has and registers
// none. Each attribute that is missing, or of another type, is warned about
// by name and type with the command that creates it, and only the index it
// serves is unusable, as a refused registration leaves it today. A list the
// cluster does not answer leaves every index unusable, warned about, and is
// not a reason to refuse the boot.
//
// A required attribute (IndexOptions) is the one exception: missing, of
// another type, or not readable, it refuses the boot.
func CheckSearchAttributes(ctx context.Context, temporalClient client.Client, namespace string, logger *slog.Logger, opts IndexOptions) (IndexAnswers, error) {
	if namespace == "" {
		namespace = DefaultNamespace
	}
	return checkSearchAttributesWith(ctx, temporalClient.OperatorService(), namespace, logger, opts)
}

func checkSearchAttributes(ctx context.Context, svc searchAttributeRegistrar, namespace string, logger *slog.Logger) (IndexAnswers, error) {
	return checkSearchAttributesWith(ctx, svc, namespace, logger, IndexOptions{})
}

func checkSearchAttributesWith(ctx context.Context, svc searchAttributeRegistrar, namespace string, logger *slog.Logger, opts IndexOptions) (IndexAnswers, error) {
	var answers IndexAnswers
	response, err := svc.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: namespace})
	if err != nil {
		if opts.PayloadEncryption {
			return answers, requiredAttributeError(namespace, SearchAttrOrkflowPayloadEngineKey, enumspb.INDEXED_VALUE_TYPE_KEYWORD,
				"the cluster's search attributes could not be read to confirm it: "+err.Error())
		}
		logger.Warn("the cluster's search attributes could not be read; every run index is treated as missing",
			"temporal_namespace", namespace, "error", err)
		return answers, nil
	}
	have := response.GetCustomAttributes()
	if opts.PayloadEncryption {
		want := enumspb.INDEXED_VALUE_TYPE_KEYWORD
		if got, ok := have[SearchAttrOrkflowPayloadEngineKey]; !ok {
			return answers, requiredAttributeError(namespace, SearchAttrOrkflowPayloadEngineKey, want, "the cluster does not have it")
		} else if got != want {
			return answers, requiredAttributeError(namespace, SearchAttrOrkflowPayloadEngineKey, want, "the cluster has it as "+got.String())
		}
		answers.PayloadEngineKey = true
	}
	for _, group := range runIndexGroups {
		usable := true
		for _, name := range sortedAttributeNames(group.attrs) {
			want := group.attrs[name]
			got, ok := have[name]
			if ok && got == want {
				continue
			}
			usable = false
			args := []any{
				"search_attribute", name, "type", want.String(),
				"consequence", group.consequence,
				"create_with", fmt.Sprintf("temporal operator search-attribute create --namespace %s --name %s --type %s", namespace, name, want.String()),
			}
			if ok {
				args = append(args, "found", got.String())
			}
			logger.Warn("visibility does not index this attribute, and temporal.manage_namespace is false, so OrkStack does not create it", args...)
		}
		if usable {
			group.set(&answers)
		}
	}
	return answers, nil
}

// The temporal.manage_namespace setting: whether OrkStack provisions the
// cluster's namespace, its search attributes and its retention.
const (
	ManageNamespaceSetting = "temporal.manage_namespace"
	ManageNamespaceVar     = "ORK_TEMPORAL_MANAGE_NAMESPACE"
	DefaultManageNamespace = true
)

// ManageNamespaceFromEnv reads temporal.manage_namespace, refusing anything
// strconv.ParseBool does not read, by name.
func ManageNamespaceFromEnv(getenv func(string) string) (bool, error) {
	raw := strings.TrimSpace(getenv(ManageNamespaceVar))
	if raw == "" {
		return DefaultManageNamespace, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s (%s) %q: want true or false", ManageNamespaceVar, ManageNamespaceSetting, raw)
	}
	return v, nil
}
