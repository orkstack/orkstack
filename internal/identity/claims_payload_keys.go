package identity

import (
	"errors"
	"fmt"
	"time"
)

// PayloadKeyTokenLife is how long the namespace's key user's token lasts:
// long enough for one login to a provider, and no longer
// (payload-encryption.md §4).
const PayloadKeyTokenLife = 10 * time.Minute

// PayloadKeyClaimsInput is what the namespace's key user's token says.
type PayloadKeyClaimsInput struct {
	Issuer, Deployment, Namespace, NamespaceID, Audience string
	SubjectFormat, TrustDomain                           string
	Now                                                  time.Time
	JTI                                                  string
}

// BuildPayloadKeyClaims is the token the engine signs itself to reach a
// namespace's payload key at its provider: the namespace's key user
// (Subject.PayloadKeys), the provider's audience and the namespace's id, and
// nothing of a run, a task or an Orkflow.
func BuildPayloadKeyClaims(in PayloadKeyClaimsInput) (map[string]any, error) {
	if in.NamespaceID == "" || in.Audience == "" || in.JTI == "" {
		return nil, errors.New("the key user's token needs the namespace's id, an audience and a jti")
	}
	format, err := ParseFormat(in.SubjectFormat)
	if err != nil {
		return nil, fmt.Errorf("the subject format: %w", err)
	}
	sub, otherClaim, otherValue, err := Subject{Namespace: in.Namespace, PayloadKeys: true}.Claims(format, in.TrustDomain)
	if err != nil {
		return nil, fmt.Errorf("the token's subject: %w", err)
	}
	c := map[string]any{
		"iss":              in.Issuer,
		"sub":              sub,
		"aud":              in.Audience,
		"iat":              in.Now.Unix(),
		"nbf":              in.Now.Add(-notBeforeSkew).Unix(),
		"exp":              in.Now.Add(PayloadKeyTokenLife).Unix(),
		"jti":              in.JTI,
		"ork_deployment":   in.Deployment,
		"ork_namespace":    in.Namespace,
		"ork_namespace_id": in.NamespaceID,
	}
	if otherClaim != "" {
		c[otherClaim] = otherValue
	}
	return c, nil
}
