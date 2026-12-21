package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// activateClaimProtocolArgs is `ork --activate-idempotency-protocol
// --confirm-old-drained [--idempotency-protocol-path PATH]`, the internal
// admin activation command (design.md §7; docs/DEPLOY.md, "Idempotency
// keys"). --drained is accepted as an alias. It is taken out of the arguments
// before configuration flags are parsed.
type activateClaimProtocolArgs struct {
	requested bool
	path      string
	drained   bool
}

// splitActivateClaimProtocol separates the activation command's own arguments
// from the configuration's.
func splitActivateClaimProtocol(args []string) (activateClaimProtocolArgs, []string, error) {
	var out activateClaimProtocolArgs
	var rest []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		value := func(name string) (string, error) {
			if v, ok := strings.CutPrefix(arg, name+"="); ok {
				return v, nil
			}
			i++
			if i >= len(args) {
				return "", fmt.Errorf("%s requires a value", name)
			}
			return args[i], nil
		}
		var err error
		switch {
		case arg == "--activate-idempotency-protocol":
			out.requested = true
		case strings.HasPrefix(arg, "--activate-idempotency-protocol="):
			out.requested = true
			if v, _ := strings.CutPrefix(arg, "--activate-idempotency-protocol="); v != "" {
				out.path = v
			}
		case arg == "--idempotency-protocol-path" || strings.HasPrefix(arg, "--idempotency-protocol-path="):
			out.path, err = value("--idempotency-protocol-path")
		case arg == "--confirm-old-drained" || arg == "--drained":
			out.drained = true
		default:
			rest = append(rest, arg)
		}
		if err != nil {
			return out, nil, err
		}
	}
	if !out.requested && (out.path != "" || out.drained) {
		return out, nil, errors.New("--idempotency-protocol-path and --confirm-old-drained belong to --activate-idempotency-protocol")
	}
	if out.requested {
		if out.path == "" {
			out.path = string(engine.ClaimProtocolPathFresh)
		}
		switch engine.ClaimProtocolActivationPath(out.path) {
		case engine.ClaimProtocolPathFresh, engine.ClaimProtocolPathLegacyCensus, engine.ClaimProtocolPathNaturalDrain:
		default:
			return out, nil, fmt.Errorf("--idempotency-protocol-path %q is not fresh, legacy-census or natural-drain", out.path)
		}
		if !out.drained {
			return out, nil, errors.New("--activate-idempotency-protocol needs --confirm-old-drained: stop every old API endpoint, listener and worker first")
		}
	}
	return out, rest, nil
}

// ensureFreshClaimProtocol initializes the deployment's claim protocol record
// to `active` on a fresh deployment (make up, CI, a new deployment) before
// the API serves keyed submissions (design.md §7, AGENTS.md §7.2). It never
// bypasses the activation checks: an existing protocol record (any state), a
// legacy claim execution, a live old poller, missing fresh pollers, an
// unprovable routing baseline or a pending reservation all stop it, and the
// operator uses `ork --activate-idempotency-protocol` after draining.
//
// A protocol record that already exists, in any state, is left untouched.
func ensureFreshClaimProtocol(
	ctx context.Context,
	logger *slog.Logger,
	heads *artifacts.ClaimHeadStore,
	temporalClient client.Client,
	releases *engine.TemporalReleaseCluster,
	deploymentID, temporalNamespace string,
) error {
	if heads == nil || temporalClient == nil || releases == nil {
		return nil
	}
	store := engine.ClaimProtocolStore{Heads: heads, DeploymentID: deploymentID, TemporalNamespace: temporalNamespace}
	if _, _, exists, err := store.Get(ctx); err != nil {
		logger.Warn("the idempotency claim protocol record could not be read at boot", "error", err)
		return nil
	} else if exists {
		return nil
	}
	act := &engine.ClaimProtocolActivation{
		Store:           store,
		Client:          temporalClient,
		Cluster:         releases,
		Presence:        releases,
		Path:            engine.ClaimProtocolPathFresh,
		OperatorDrained: true,
		Logger:          logger,
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		protocol, err := act.Activate(ctx)
		if err == nil {
			logger.Info("fresh deployment: idempotency claim protocol initialized",
				"state", protocol.State, "routing_epoch", protocol.RoutingEpoch)
			return nil
		}
		if !errors.Is(err, engine.ErrClaimProtocolPollersPending) || time.Now().After(deadline) {
			logger.Warn("idempotency claim protocol is not active; keyed submissions are refused CLAIM_PROTOCOL_UNAVAILABLE until the activation tool runs",
				"error", err)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// runActivateClaimProtocol implements `ork --activate-idempotency-protocol`.
// It opens the engine's bucket, Temporal connection and stores and runs the
// chosen activation path (fresh, legacy-census or natural-drain). The
// operator must also pass --confirm-old-drained after stopping old API
// endpoints, listeners and workers.
func runActivateClaimProtocol(ctx context.Context, args activateClaimProtocolArgs, cfg config, sinks *telemetry.Sinks, logger *slog.Logger) error {
	if !args.drained {
		return fmt.Errorf("--activate-idempotency-protocol requires --confirm-old-drained: stop every old API endpoint, listener and worker before activating")
	}
	path := args.path
	if path == "" {
		path = string(engine.ClaimProtocolPathFresh)
	}
	switch engine.ClaimProtocolActivationPath(path) {
	case engine.ClaimProtocolPathFresh, engine.ClaimProtocolPathLegacyCensus, engine.ClaimProtocolPathNaturalDrain:
	default:
		return fmt.Errorf("--idempotency-protocol-path must be fresh, legacy-census or natural-drain, got %q", path)
	}
	metrics, err := telemetry.NewIdempotencyInstruments(sinks.Default())
	if err != nil {
		return fmt.Errorf("create claim head metrics: %w", err)
	}
	storeCfg := artifacts.ConfigFromEnv()
	heads, err := artifacts.NewS3ClaimHeadStore(ctx, storeCfg)
	if err != nil {
		return fmt.Errorf("open claim head store: %w", err)
	}
	temporalClient, _, _, err := connectTemporal(ctx, cfg, sinks, logger, nil)
	if err != nil {
		return err
	}
	defer temporalClient.Close()
	releases, err := engine.NewTemporalReleaseCluster(temporalClient, engine.NewTemporalRunReader(temporalClient),
		cfg.temporalNamespace, cfg.deployment.Name, queuesFor(cfg).run, queuesFor(cfg).orker)
	if err != nil {
		return err
	}
	namespaces, err := artifacts.NewS3NamespaceStore(ctx, storeCfg)
	if err != nil {
		return fmt.Errorf("open namespace registry: %w", err)
	}
	incarnations, err := artifacts.NewIncarnationStore(ctx, storeCfg)
	if err != nil {
		return fmt.Errorf("open incarnation store: %w", err)
	}
	retentionPolicies, err := artifacts.NewS3RetentionPolicyStore(ctx, storeCfg)
	if err != nil {
		return fmt.Errorf("open retention policy store: %w", err)
	}
	policy, err := retentionPolicies.Get(ctx)
	if err != nil {
		return fmt.Errorf("read retention policy: %w", err)
	}
	maxRetention := policy.GetMaxRunRetention().AsDuration()
	now := time.Now().UTC()
	act := &engine.ClaimProtocolActivation{
		Store: engine.ClaimProtocolStore{
			Heads:             heads,
			DeploymentID:      cfg.deployment.Name,
			TemporalNamespace: cfg.temporalNamespace,
		},
		Client:          temporalClient,
		Cluster:         releases,
		Presence:        releases,
		Path:            engine.ClaimProtocolActivationPath(path),
		OperatorDrained: args.drained,
		NamespaceID: func(ctx context.Context, namespace string) (string, error) {
			if namespace == artifacts.DefaultNamespace {
				return artifacts.DefaultNamespaceID, nil
			}
			ns, err := namespaces.Get(ctx, namespace)
			if err != nil {
				return "", err
			}
			if ns.GetCreatedAt() == nil {
				return "", fmt.Errorf("namespace %q has no creation time", namespace)
			}
			return incarnations.EnsureNamespaceID(ctx, namespace, ns.GetCreatedAt().AsTime())
		},
		Coverage: func(ctx context.Context, namespace string, startedAt time.Time) error {
			if maxRetention <= 0 {
				return errors.New("the deployment's maximum run retention is not configured")
			}
			ns, err := namespaces.Get(ctx, namespace)
			if errors.Is(err, artifacts.ErrNotFound) {
				return fmt.Errorf("namespace %q has no stored creation time, so retention coverage cannot be proven; use a fresh Temporal namespace", namespace)
			}
			if err != nil {
				return err
			}
			created := ns.GetCreatedAt().AsTime()
			if created.Add(maxRetention).Before(now) {
				return fmt.Errorf("namespace %q was created %s ago, past the %s retention window; expired legacy claims cannot be proven absent",
					namespace, now.Sub(created).Round(time.Second), maxRetention)
			}
			if !startedAt.IsZero() && startedAt.Add(maxRetention).Before(now) {
				return fmt.Errorf("a legacy claim in namespace %q started %s ago, before the %s retention window",
					namespace, now.Sub(startedAt).Round(time.Second), maxRetention)
			}
			return nil
		},
		Logger: logger,
		OnHeadCAS: func(ctx context.Context, result string) {
			metrics.CountHeadCAS(ctx, result)
		},
		OnHeadCreated: func(ctx context.Context, bytes int) {
			metrics.CountHeadCreated(ctx, bytes)
		},
		OnPoisonedSlot: func(ctx context.Context, cause string) {
			metrics.CountPoisonedSlot(ctx, cause)
		},
		OnRetiredHead: func(ctx context.Context, cause string) {
			metrics.CountRetiredHead(ctx, cause)
		},
	}
	protocol, err := act.Activate(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("claim protocol active: state=%s routing_epoch=%d path=%s\n",
		protocol.State, protocol.RoutingEpoch, path)
	return nil
}
