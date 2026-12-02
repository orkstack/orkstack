package accessdoc

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/internal/stablejson"
)

// Options are a plan's choices, and what only the engine knows of the stored
// document.
type Options struct {
	// Prune turns every stored role, binding, service account and disabled
	// principal the document does not declare into a delete step (an enable,
	// for a principal).
	Prune bool
	// Repin names bindings to pin again (orkctl access apply --repin).
	Repin []string
	// Stale are the stored bindings pinned to an earlier incarnation of what
	// they name: each declared one the plan does not repin is a warning.
	Stale map[string]bool
}

// Plan is what PlanAccess answers.
type Plan struct {
	// Steps, in the order a client sends their requests: what a stored
	// document accepts at each step (a role before the bindings that use
	// it, a binding's delete before its role's).
	Steps []*orkstackv1.AccessStep
	// Warnings are not steps and not in the digest: each stale pin, with the
	// command that pins it again.
	Warnings []string
	// Target is the document the steps would store, for the engine to
	// validate whole before it answers.
	Target *orkstackv1.AccessDocument
}

var (
	actCreate     = orkstackv1.AutomationAction_AUTOMATION_ACTION_CREATE
	actUpdate     = orkstackv1.AutomationAction_AUTOMATION_ACTION_UPDATE
	actDelete     = orkstackv1.AutomationAction_AUTOMATION_ACTION_DELETE
	actUnchanged  = orkstackv1.AutomationAction_AUTOMATION_ACTION_UNCHANGED
	actUndeclared = orkstackv1.AutomationAction_AUTOMATION_ACTION_UNDECLARED

	kindRole      = orkstackv1.AccessObjectKind_ACCESS_OBJECT_KIND_ROLE
	kindBinding   = orkstackv1.AccessObjectKind_ACCESS_OBJECT_KIND_BINDING
	kindAccount   = orkstackv1.AccessObjectKind_ACCESS_OBJECT_KIND_SERVICE_ACCOUNT
	kindPrincipal = orkstackv1.AccessObjectKind_ACCESS_OBJECT_KIND_DISABLED_PRINCIPAL
)

// PlanAccess plans the writes that make stored, the access document as the
// store holds it, declare what authored declares. Each step's request
// carries no etag: the client sends the one the previous step answered. A
// binding the plan does not change keeps its pin; one whose scope changes
// is pinned anew by its write. A repin of a binding the document does not
// declare, or of one that is not pinned by incarnation, is an error.
func PlanAccess(stored, authored *orkstackv1.AccessDocument, opts Options) (Plan, error) {
	if stored == nil {
		stored = &orkstackv1.AccessDocument{}
	}
	repin := map[string]bool{}
	for _, name := range opts.Repin {
		i := slices.IndexFunc(authored.GetBindings(), func(b *orkstackv1.Binding) bool { return b.GetName() == name })
		if i < 0 {
			return Plan{}, fmt.Errorf("--repin %s: the document declares no binding %q", name, name)
		}
		if !pinsByIncarnation(authored.GetBindings()[i].GetScope()) {
			return Plan{}, fmt.Errorf("--repin %s: a binding at %s is not pinned: only one at a namespace or an Orkflow is", name, authored.GetBindings()[i].GetScope())
		}
		repin[name] = true
	}
	target := proto.Clone(stored).(*orkstackv1.AccessDocument)
	var p Plan
	var deletes []*orkstackv1.AccessStep

	// Roles.
	storedRoles := byName(stored.GetRoles())
	for _, r := range authored.GetRoles() {
		was, ok := storedRoles[r.GetName()]
		switch {
		case !ok:
			p.add(actCreate, kindRole, r.GetName(), "create role "+r.GetName()+permissionCount(r), roleChanges(nil, r),
				&orkstackv1.AccessStep_CreateRole{CreateRole: &orkstackv1.CreateRoleRequest{Role: clean(r)}})
			target.Roles = append(target.Roles, clean(r))
		case sameRole(was, r):
			p.add(actUnchanged, kindRole, r.GetName(), "role "+r.GetName(), nil, nil)
		default:
			p.add(actUpdate, kindRole, r.GetName(), "update role "+r.GetName()+permissionCount(r), roleChanges(was, r),
				&orkstackv1.AccessStep_UpdateRole{UpdateRole: &orkstackv1.UpdateRoleRequest{Role: clean(r)}})
			replace(target.Roles, clean(r))
		}
	}
	for _, r := range stored.GetRoles() {
		if declared(authored.GetRoles(), r.GetName()) {
			continue
		}
		if opts.Prune {
			deletes = append(deletes, step(actDelete, kindRole, r.GetName(), "delete role "+r.GetName(), nil,
				&orkstackv1.AccessStep_DeleteRole{DeleteRole: &orkstackv1.DeleteRoleRequest{Name: r.GetName()}}))
			target.Roles = remove(target.Roles, r.GetName())
			continue
		}
		p.add(actUndeclared, kindRole, r.GetName(), "role "+r.GetName()+", not declared: kept", nil, nil)
	}

	// Service accounts.
	storedAccounts := byName(stored.GetServiceAccounts())
	for _, sa := range authored.GetServiceAccounts() {
		was, ok := storedAccounts[sa.GetName()]
		switch {
		case !ok:
			p.add(actCreate, kindAccount, sa.GetName(), "create service account "+sa.GetName(), accountChanges(nil, sa),
				&orkstackv1.AccessStep_CreateServiceAccount{CreateServiceAccount: &orkstackv1.CreateServiceAccountRequest{ServiceAccount: clean(sa)}})
			target.ServiceAccounts = append(target.ServiceAccounts, clean(sa))
		case sameAccount(was, sa):
			p.add(actUnchanged, kindAccount, sa.GetName(), "service account "+sa.GetName(), nil, nil)
		default:
			p.add(actUpdate, kindAccount, sa.GetName(), "update service account "+sa.GetName(), accountChanges(was, sa),
				&orkstackv1.AccessStep_UpdateServiceAccount{UpdateServiceAccount: &orkstackv1.UpdateServiceAccountRequest{ServiceAccount: clean(sa)}})
			replace(target.ServiceAccounts, clean(sa))
		}
	}
	for _, sa := range stored.GetServiceAccounts() {
		if declared(authored.GetServiceAccounts(), sa.GetName()) {
			continue
		}
		if opts.Prune {
			deletes = append(deletes, step(actDelete, kindAccount, sa.GetName(), "delete service account "+sa.GetName(), nil,
				&orkstackv1.AccessStep_DeleteServiceAccount{DeleteServiceAccount: &orkstackv1.DeleteServiceAccountRequest{Name: sa.GetName()}}))
			target.ServiceAccounts = remove(target.ServiceAccounts, sa.GetName())
			continue
		}
		p.add(actUndeclared, kindAccount, sa.GetName(), "service account "+sa.GetName()+", not declared: kept", nil, nil)
	}

	// Bindings.
	storedBindings := byName(stored.GetBindings())
	var bindingDeletes []*orkstackv1.AccessStep
	for _, b := range authored.GetBindings() {
		was, ok := storedBindings[b.GetName()]
		switch {
		case !ok:
			p.add(actCreate, kindBinding, b.GetName(), "create binding "+b.GetName()+" ("+b.GetRole()+" at "+b.GetScope()+")", bindingChanges(nil, b),
				&orkstackv1.AccessStep_CreateBinding{CreateBinding: &orkstackv1.CreateBindingRequest{Binding: clean(b)}})
			target.Bindings = append(target.Bindings, clean(b))
		case sameBinding(was, b) && !repin[b.GetName()]:
			p.add(actUnchanged, kindBinding, b.GetName(), "binding "+b.GetName(), nil, nil)
			if opts.Stale[b.GetName()] {
				p.Warnings = append(p.Warnings, fmt.Sprintf("binding %s is pinned to an earlier incarnation of %s and matches nothing: "+
					"pin it again with orkctl access apply --repin %s", b.GetName(), b.GetScope(), b.GetName()))
			}
		default:
			changes := bindingChanges(was, b)
			summary := "update binding " + b.GetName() + " (" + b.GetRole() + " at " + b.GetScope() + ")"
			if repin[b.GetName()] {
				changes = append(changes, &orkstackv1.AutomationFieldChange{Field: "pin", Before: pinWord(opts.Stale[b.GetName()]), After: "pinned again"})
				if sameBinding(was, b) {
					summary = "pin binding " + b.GetName() + " again to " + b.GetScope()
				}
			} else if opts.Stale[b.GetName()] && was.GetScope() == b.GetScope() {
				p.Warnings = append(p.Warnings, fmt.Sprintf("binding %s is pinned to an earlier incarnation of %s and matches nothing: "+
					"pin it again with orkctl access apply --repin %s", b.GetName(), b.GetScope(), b.GetName()))
			}
			p.add(actUpdate, kindBinding, b.GetName(), summary, changes,
				&orkstackv1.AccessStep_UpdateBinding{UpdateBinding: &orkstackv1.UpdateBindingRequest{Binding: clean(b), Repin: repin[b.GetName()]}})
			next := clean(b)
			if was.GetScope() == b.GetScope() {
				next.ScopeId = was.GetScopeId()
			}
			replace(target.Bindings, next)
		}
	}
	for _, b := range stored.GetBindings() {
		if declared(authored.GetBindings(), b.GetName()) {
			continue
		}
		if opts.Prune {
			bindingDeletes = append(bindingDeletes, step(actDelete, kindBinding, b.GetName(), "delete binding "+b.GetName()+" ("+b.GetRole()+" at "+b.GetScope()+")", nil,
				&orkstackv1.AccessStep_DeleteBinding{DeleteBinding: &orkstackv1.DeleteBindingRequest{Name: b.GetName()}}))
			target.Bindings = remove(target.Bindings, b.GetName())
			continue
		}
		p.add(actUndeclared, kindBinding, b.GetName(), "binding "+b.GetName()+", not declared: kept", nil, nil)
	}

	// Disabled principals.
	var enables []*orkstackv1.AccessStep
	for _, id := range authored.GetDisabled() {
		if slices.Contains(stored.GetDisabled(), id) {
			p.add(actUnchanged, kindPrincipal, id, "principal "+id+" disabled", nil, nil)
			continue
		}
		p.add(actCreate, kindPrincipal, id, "disable principal "+id, nil,
			&orkstackv1.AccessStep_SetPrincipalDisabled{SetPrincipalDisabled: &orkstackv1.SetPrincipalDisabledRequest{PrincipalId: id, Disabled: true}})
		target.Disabled = append(target.Disabled, id)
	}
	for _, id := range stored.GetDisabled() {
		if slices.Contains(authored.GetDisabled(), id) {
			continue
		}
		if opts.Prune {
			enables = append(enables, step(actDelete, kindPrincipal, id, "enable principal "+id, nil,
				&orkstackv1.AccessStep_SetPrincipalDisabled{SetPrincipalDisabled: &orkstackv1.SetPrincipalDisabledRequest{PrincipalId: id}}))
			target.Disabled = slices.DeleteFunc(target.Disabled, func(x string) bool { return x == id })
			continue
		}
		p.add(actUndeclared, kindPrincipal, id, "principal "+id+" disabled, not declared: kept", nil, nil)
	}

	// Deletes last: a binding before the role it uses.
	p.Steps = append(p.Steps, bindingDeletes...)
	p.Steps = append(p.Steps, deletes...)
	p.Steps = append(p.Steps, enables...)
	p.Target = target
	return p, nil
}

func (p *Plan) add(action orkstackv1.AutomationAction, kind orkstackv1.AccessObjectKind, name, summary string,
	changes []*orkstackv1.AutomationFieldChange, request any) {
	p.Steps = append(p.Steps, step(action, kind, name, summary, changes, request))
}

func step(action orkstackv1.AutomationAction, kind orkstackv1.AccessObjectKind, name, summary string,
	changes []*orkstackv1.AutomationFieldChange, request any) *orkstackv1.AccessStep {
	s := &orkstackv1.AccessStep{Name: name, Action: action, Kind: kind, Summary: summary, Changes: changes}
	switch r := request.(type) {
	case *orkstackv1.AccessStep_CreateRole:
		s.Request = r
	case *orkstackv1.AccessStep_UpdateRole:
		s.Request = r
	case *orkstackv1.AccessStep_DeleteRole:
		s.Request = r
	case *orkstackv1.AccessStep_CreateBinding:
		s.Request = r
	case *orkstackv1.AccessStep_UpdateBinding:
		s.Request = r
	case *orkstackv1.AccessStep_DeleteBinding:
		s.Request = r
	case *orkstackv1.AccessStep_CreateServiceAccount:
		s.Request = r
	case *orkstackv1.AccessStep_UpdateServiceAccount:
		s.Request = r
	case *orkstackv1.AccessStep_DeleteServiceAccount:
		s.Request = r
	case *orkstackv1.AccessStep_SetPrincipalDisabled:
		s.Request = r
	}
	return s
}

// Actionable says a step's action is one an apply sends.
func Actionable(a orkstackv1.AutomationAction) bool {
	return a == actCreate || a == actUpdate || a == actDelete
}

type digestStep struct {
	Action  string      `json:"action"`
	Kind    string      `json:"kind"`
	Name    string      `json:"name"`
	Changes [][3]string `json:"changes"`
	Request string      `json:"request"`
}

// Digest is PlanAccessResponse.plan_digest for these steps, "sha256:<64
// lowercase hex>", over the actionable steps in order: what a reviewer read,
// and the write each would send (as the SHA-256 of its deterministic wire
// encoding, so nothing a printed plan shortens, such as a key, goes
// unpinned), and nothing else (no unchanged or undeclared step, no note, no
// warning). With no actionable step it is still defined, so "no changes" can
// be pinned too. It is compared between engines of one release.
func Digest(steps []*orkstackv1.AccessStep) string {
	in := struct {
		Steps []digestStep `json:"steps"`
	}{Steps: []digestStep{}}
	for _, s := range steps {
		if !Actionable(s.GetAction()) {
			continue
		}
		entry := digestStep{Action: enumname.Of(s.GetAction()), Kind: enumname.Of(s.GetKind()), Name: s.GetName(), Changes: [][3]string{}}
		for _, c := range s.GetChanges() {
			entry.Changes = append(entry.Changes, [3]string{c.GetField(), c.GetBefore(), c.GetAfter()})
		}
		entry.Request = requestDigest(s)
		in.Steps = append(in.Steps, entry)
	}
	var buf bytes.Buffer
	_ = stablejson.Encode(&buf, in, stablejson.Unescaped) // a struct of strings cannot fail to encode
	sum := sha256.Sum256(buf.Bytes())
	return "sha256:" + hex.EncodeToString(sum[:])
}

// requestDigest is the hex SHA-256 of the step's write request alone,
// deterministically encoded; "" for a step that carries none.
func requestDigest(s *orkstackv1.AccessStep) string {
	if s.GetRequest() == nil {
		return ""
	}
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(&orkstackv1.AccessStep{Request: s.GetRequest()})
	if err != nil {
		// A message built in this package always encodes; should one not,
		// the digest names that rather than pin the step without it.
		return "unencodable: " + err.Error()
	}
	sum := sha256.Sum256(wire)
	return hex.EncodeToString(sum[:])
}

// --- comparing -------------------------------------------------------------

func byName[T named](items []T) map[string]T {
	out := make(map[string]T, len(items))
	for _, it := range items {
		out[it.GetName()] = it
	}
	return out
}

func declared[T named](items []T, name string) bool {
	return slices.ContainsFunc(items, func(it T) bool { return it.GetName() == name })
}

func replace[T interface {
	named
	proto.Message
}](items []T, next T) {
	for i, it := range items {
		if it.GetName() == next.GetName() {
			items[i] = next
			return
		}
	}
}

func remove[T named](items []T, name string) []T {
	return slices.DeleteFunc(items, func(it T) bool { return it.GetName() == name })
}

// clean is a copy of what a person wrote, for a request.
func clean[T proto.Message](m T) T { return proto.Clone(m).(T) }

func sameRole(a, b *orkstackv1.Role) bool {
	return a.GetDescription() == b.GetDescription() && slices.Equal(a.GetPermissions(), b.GetPermissions())
}

// sameBinding compares what a person writes of a binding: never its pin.
func sameBinding(a, b *orkstackv1.Binding) bool {
	return a.GetRole() == b.GetRole() && a.GetScope() == b.GetScope() && slices.Equal(a.GetSubjects(), b.GetSubjects()) &&
		a.GetOrkerIdsAny() == b.GetOrkerIdsAny()
}

// sameAccount compares what a person writes of an account. A key is its PEM
// block, whatever space surrounds it: the engine names it by thumbprint and
// dates it itself.
func sameAccount(a, b *orkstackv1.ServiceAccount) bool {
	return a.GetDescription() == b.GetDescription() && a.GetOrkerId() == b.GetOrkerId() && slices.Equal(pems(a), pems(b))
}

func pems(sa *orkstackv1.ServiceAccount) []string {
	out := make([]string, 0, len(sa.GetKeys()))
	for _, k := range sa.GetKeys() {
		out = append(out, strings.TrimSpace(k.GetPublicKeyPem()))
	}
	slices.Sort(out)
	return out
}

func pinsByIncarnation(scope string) bool {
	return strings.HasPrefix(scope, "namespace:") || strings.HasPrefix(scope, "orkflow:")
}

func pinWord(stale bool) string {
	if stale {
		return "stale"
	}
	return "pinned"
}

func permissionCount(r *orkstackv1.Role) string {
	n := len(r.GetPermissions())
	if n == 1 {
		return " (1 permission)"
	}
	return " (" + strconv.Itoa(n) + " permissions)"
}

// change is one field's rendering, before and after, when they differ.
func change(field, before, after string) []*orkstackv1.AutomationFieldChange {
	if before == after {
		return nil
	}
	return []*orkstackv1.AutomationFieldChange{{Field: field, Before: before, After: after}}
}

func roleChanges(was, r *orkstackv1.Role) []*orkstackv1.AutomationFieldChange {
	var out []*orkstackv1.AutomationFieldChange
	out = append(out, change("description", was.GetDescription(), r.GetDescription())...)
	out = append(out, change("permissions", strings.Join(was.GetPermissions(), ", "), strings.Join(r.GetPermissions(), ", "))...)
	return out
}

func bindingChanges(was, b *orkstackv1.Binding) []*orkstackv1.AutomationFieldChange {
	var out []*orkstackv1.AutomationFieldChange
	out = append(out, change("role", was.GetRole(), b.GetRole())...)
	out = append(out, change("scope", was.GetScope(), b.GetScope())...)
	out = append(out, change("subjects", strings.Join(was.GetSubjects(), ", "), strings.Join(b.GetSubjects(), ", "))...)
	if was.GetOrkerIdsAny() != b.GetOrkerIdsAny() {
		out = append(out, &orkstackv1.AutomationFieldChange{Field: "orker_ids_any",
			Before: strconv.FormatBool(was.GetOrkerIdsAny()), After: strconv.FormatBool(b.GetOrkerIdsAny())})
	}
	return out
}

func accountChanges(was, sa *orkstackv1.ServiceAccount) []*orkstackv1.AutomationFieldChange {
	var out []*orkstackv1.AutomationFieldChange
	out = append(out, change("description", was.GetDescription(), sa.GetDescription())...)
	out = append(out, change("orker_id", was.GetOrkerId(), sa.GetOrkerId())...)
	if !slices.Equal(pems(was), pems(sa)) {
		out = append(out, &orkstackv1.AutomationFieldChange{Field: "keys",
			Before: keyList(was), After: keyList(sa)})
	}
	return out
}

// keyList names an account's keys by the first 12 hex digits of each
// trimmed PEM's SHA-256, sorted, so a key swapped for another shows in the
// plan and changes its digest.
func keyList(sa *orkstackv1.ServiceAccount) string {
	if len(sa.GetKeys()) == 0 {
		return "no keys"
	}
	names := make([]string, 0, len(sa.GetKeys()))
	for _, p := range pems(sa) {
		sum := sha256.Sum256([]byte(p))
		names = append(names, "sha256:"+hex.EncodeToString(sum[:6]))
	}
	return strings.Join(names, ", ")
}
