package eventsources

import (
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/names"
)

// The labels a service image carries (docs/ORKER_SERVICE_CONTRACT.md, "A
// service image").
const (
	ContractLabel  = "org.orkstack.service.contract"
	ProfileLabel   = "org.orkstack.service.profile"
	InterfaceLabel = "org.orkstack.service.interface"
	// ProfileEventSource is the profile a source image implements.
	ProfileEventSource = "event-source"
	// ProfileProvider is the profile a provider image implements
	// (docs/PROVIDER_CONTRACT.md). It is named here beside the event
	// source's because the labels are the family's, read by one reader.
	ProfileProvider = "provider"
	// MaxInterfaceLabelBytes bounds the packed interface.
	MaxInterfaceLabelBytes = 64 << 10
)

// The contract versions this release hosts, and each profile's versions.
var (
	supportedContracts = []int32{1}
	supportedProfiles  = []int32{1}
	// hostedProfiles is the closed set of profiles this release hosts.
	hostedProfiles = map[string][]int32{ProfileEventSource: supportedProfiles, ProfileProvider: {1}}
)

// BuiltinSourceTag is the tag every built-in source image carries: the
// release series that publishes them, held to the activity catalog's tag
// (internal/dist, CheckSourceCatalog).
const BuiltinSourceTag = "0.4"

// BuiltinSourceImages maps each first-party name `uses:` may give to the
// source image the release publishes under it. A deployment may point a name
// at another registry (ORK_SOURCE_CATALOG), never add one: a
// name outside this set is read as a registry reference.
func BuiltinSourceImages() map[string]string {
	return map[string]string{
		"nats":           "ghcr.io/orkstack/source-nats:" + BuiltinSourceTag,
		"nats_jetstream": "ghcr.io/orkstack/source-nats:" + BuiltinSourceTag,
		"sqs":            "ghcr.io/orkstack/source-sqs:" + BuiltinSourceTag,
	}
}

// IsFirstPartyName reports whether uses is a first-party name rather than a
// registry reference.
func IsFirstPartyName(uses string) bool {
	_, ok := BuiltinSourceImages()[uses]
	return ok
}

// FirstPartyNames lists the first-party names, sorted.
func FirstPartyNames() []string {
	images := BuiltinSourceImages()
	out := make([]string, 0, len(images))
	for n := range images {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Image is what a source image declares, as its labels say.
type Image struct {
	// Contracts and Profiles are the versions it implements that this
	// release hosts too, highest first.
	Contracts []int32
	Profiles  []int32
	// Interface is its declared interface, or nil when it declares none.
	Interface *orkstackv1.ServiceInterface
}

func imageError(format string, args ...any) *Error {
	return &Error{Reason: ReasonImageUnsupported, Field: "uses", Message: fmt.Sprintf(format, args...)}
}

// ProfileVersions is what an image's labels say of one profile: the
// contract and profile versions it implements that this release hosts too,
// highest first, and its packed interface when it carries one.
type ProfileVersions struct {
	Contracts    []int32
	Profiles     []int32
	Interface    string
	HasInterface bool
}

// HostedProfileVersions is the versions of profile this release hosts, a
// copy, and false for a profile it does not host. It is the one closed set
// every reader of a profile's version asks.
func HostedProfileVersions(profile string) ([]int32, bool) {
	v, ok := hostedProfiles[profile]
	return slices.Clone(v), ok
}

// ReadProfileLabels reads the family's labels of an image that must
// implement profile: a contract version and a version of that profile this
// release hosts. It refuses SERVICE_CONTRACT_UNSUPPORTED or
// SERVICE_PROFILE_UNSUPPORTED; the interface is returned as it is, for the
// profile to parse.
func ReadProfileLabels(labels map[string]string, profile string) (ProfileVersions, error) {
	v, e := readProfileLabels(labels, profile, "the image")
	if e != nil {
		return ProfileVersions{}, e
	}
	return v, nil
}

// readProfileLabels returns *Error, never a nil one wrapped in an error.
func readProfileLabels(labels map[string]string, profile, what string) (ProfileVersions, *Error) {
	hosted, known := hostedProfiles[profile]
	if !known {
		return ProfileVersions{}, &Error{Reason: ReasonServiceProfileUnknown, Field: "uses",
			Message: fmt.Sprintf("this release hosts no profile %q", SafeText(profile, 64))}
	}
	var v ProfileVersions
	contracts, ok := versions(labels[ContractLabel])
	if !ok {
		return ProfileVersions{}, &Error{Reason: ReasonServiceContractUnknown, Field: "uses",
			Message: fmt.Sprintf("the image's %s label is missing or unreadable", ContractLabel)}
	}
	v.Contracts = common(contracts, supportedContracts)
	if len(v.Contracts) == 0 {
		return ProfileVersions{}, &Error{Reason: ReasonServiceContractUnknown, Field: "uses",
			Message: fmt.Sprintf("the image implements Orker Service Contract %s; this release hosts %s", joinVersions(contracts), joinVersions(supportedContracts))}
	}
	name, rest, found := strings.Cut(labels[ProfileLabel], "/")
	profiles, ok := versions(rest)
	if !found || strings.TrimSpace(name) != profile || !ok {
		return ProfileVersions{}, &Error{Reason: ReasonServiceProfileUnknown, Field: "uses",
			Message: fmt.Sprintf("the image's %s label says %q; %s implements %s/1", ProfileLabel, SafeText(labels[ProfileLabel], 64), what, profile)}
	}
	v.Profiles = common(profiles, hosted)
	if len(v.Profiles) == 0 {
		return ProfileVersions{}, &Error{Reason: ReasonServiceProfileUnknown, Field: "uses",
			Message: fmt.Sprintf("the image implements %s %s; this release hosts %s", profile, joinVersions(profiles), joinVersions(hosted))}
	}
	v.Interface, v.HasInterface = labels[InterfaceLabel]
	return v, nil
}

// ReadServiceLabels reads a source image's labels: the contract and profile
// versions it implements, of which this release must host one each, and
// its interface, which must parse and declare what an image of its class
// must.
func ReadServiceLabels(labels map[string]string) (Image, error) {
	v, e := readProfileLabels(labels, ProfileEventSource, "a source image")
	if e != nil {
		return Image{}, imageError("%s: %s", e.Reason, e.Message)
	}
	img := Image{Contracts: v.Contracts, Profiles: v.Profiles}
	if raw, present := labels[InterfaceLabel]; present {
		iface, err := ParseInterfaceLabel(raw)
		if err != nil {
			return Image{}, imageError("its declared interface: %s", err)
		}
		img.Interface = iface
	}
	return img, nil
}

// validateWith holds an interface's with: to the activity interface's
// grammar.
func validateWith(iface *orkstackv1.ServiceInterface) error {
	for _, key := range sortedKeys(iface.GetWith()) {
		f := iface.GetWith()[key]
		for _, t := range strings.Split(f.GetType(), "|") {
			switch t {
			case "string", "number", "boolean", "object", "array":
			default:
				return fmt.Errorf("with.%s: type is string, number, boolean, object, array or several joined by |", SafeText(key, 64))
			}
		}
		if f.GetRequired() && f.GetDefault() != nil {
			return fmt.Errorf("with.%s: a key with a default is not required", SafeText(key, 64))
		}
	}
	return nil
}

// ValidateServiceInterface holds an interface of any hosted profile to the
// family's rules and its own profile's: what the packer and the authored
// document's parser ask; a reader of one profile's images asks that
// profile's validator.
func ValidateServiceInterface(iface *orkstackv1.ServiceInterface) error {
	switch iface.GetProfile() {
	case ProfileEventSource:
		return ValidateInterface(iface)
	case ProfileProvider:
		return ValidateProviderInterface(iface)
	}
	return fmt.Errorf("the interface's profile is %q; it is %s or %s", SafeText(iface.GetProfile(), 64), ProfileEventSource, ProfileProvider)
}

// providerParamShape is a credential parameter's name: the shape
// internal/provider's ValidParamsShape holds a params key to.
var providerParamShape = regexp.MustCompile(names.PatternN(63))

// maxProviderParams is the most parameter names an image declares, as many
// as one credential may send.
const maxProviderParams = 16

// ValidateProviderInterface holds a provider image's interface to the
// provider profile (docs/PROVIDER_CONTRACT.md, "A provider image").
func ValidateProviderInterface(iface *orkstackv1.ServiceInterface) error {
	if iface.GetSchemaVersion() != 1 {
		return fmt.Errorf("schemaVersion %d; this release reads 1", iface.GetSchemaVersion())
	}
	if iface.GetProfile() != ProfileProvider {
		return fmt.Errorf("the interface's profile is %q; a provider image's is %s", SafeText(iface.GetProfile(), 64), ProfileProvider)
	}
	if iface.GetEventSource() != nil {
		return fmt.Errorf("event_source: is the %s profile's block; a provider image's profile is %s", ProfileEventSource, ProfileProvider)
	}
	if err := validateWith(iface); err != nil {
		return err
	}
	d := iface.GetProvider()
	switch {
	case !d.GetSecrets() && !d.GetCredentials():
		return fmt.Errorf("provider: answers secrets, credentials or both")
	case d.GetCiphertext() && !d.GetSecrets():
		return fmt.Errorf("provider.ciphertext is a secret's: it needs secrets")
	case (d.GetRenew() || d.GetIdempotent() || len(d.GetParams()) > 0) && !d.GetCredentials():
		return fmt.Errorf("provider.renew, idempotent and params are a credential's: they need credentials")
	case len(d.GetParams()) > maxProviderParams:
		return fmt.Errorf("provider.params names %d parameters; at most %d", len(d.GetParams()), maxProviderParams)
	}
	seen := map[string]bool{}
	for _, p := range d.GetParams() {
		if !names.IsN(p, 63) || seen[p] {
			return fmt.Errorf("provider.params: %q is not a parameter name of %s, or is named twice", SafeText(p, 64), providerParamShape)
		}
		seen[p] = true
	}
	return nil
}

// ParseServiceInterfaceLabel reads a packed ServiceInterface of any hosted
// profile and holds it to that profile.
func ParseServiceInterfaceLabel(raw string) (*orkstackv1.ServiceInterface, error) {
	if len(raw) > MaxInterfaceLabelBytes {
		return nil, fmt.Errorf("the interface is %d bytes; at most %d", len(raw), MaxInterfaceLabelBytes)
	}
	iface := &orkstackv1.ServiceInterface{}
	if err := protojson.Unmarshal([]byte(raw), iface); err != nil {
		return nil, fmt.Errorf("the interface does not parse")
	}
	if err := ValidateServiceInterface(iface); err != nil {
		return nil, err
	}
	return iface, nil
}

// ParseInterfaceLabel reads a packed ServiceInterface and holds it to what
// a source image must declare.
func ParseInterfaceLabel(raw string) (*orkstackv1.ServiceInterface, error) {
	if len(raw) > MaxInterfaceLabelBytes {
		return nil, fmt.Errorf("the interface is %d bytes; at most %d", len(raw), MaxInterfaceLabelBytes)
	}
	iface := &orkstackv1.ServiceInterface{}
	if err := protojson.Unmarshal([]byte(raw), iface); err != nil {
		return nil, fmt.Errorf("the interface does not parse")
	}
	if err := ValidateInterface(iface); err != nil {
		return nil, err
	}
	return iface, nil
}

// ValidateInterface holds a declared interface to the profile's rules.
func ValidateInterface(iface *orkstackv1.ServiceInterface) error {
	if iface.GetSchemaVersion() != 1 {
		return fmt.Errorf("schemaVersion %d; this release reads 1", iface.GetSchemaVersion())
	}
	if iface.GetProfile() != ProfileEventSource {
		return fmt.Errorf("the interface's profile is %q; a source image's is %s", SafeText(iface.GetProfile(), 64), ProfileEventSource)
	}
	if iface.GetProvider() != nil {
		return fmt.Errorf("provider: is the %s profile's block; a source image's profile is %s", ProfileProvider, ProfileEventSource)
	}
	if err := validateWith(iface); err != nil {
		return err
	}
	decl := iface.GetEventSource()
	if decl.GetMaxConcurrency() < 0 || decl.GetMaxConcurrency() > MaxConcurrency {
		return fmt.Errorf("event_source.max_concurrency is 1 to %d", MaxConcurrency)
	}
	if delivery(decl) == orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_LEAST_ONCE {
		if decl != nil && decl.DeadLetter != nil && !decl.GetDeadLetter() {
			return fmt.Errorf("an at-least-once image declares dead_letter: its broker stops delivering after a maximum")
		}
		if decl != nil && decl.ExtendsLeases != nil && !decl.GetExtendsLeases() {
			return fmt.Errorf("an at-least-once image declares extends_leases: it keeps a message leased until its verdict")
		}
	}
	return nil
}

func delivery(decl *orkstackv1.EventSourceDeclaration) orkstackv1.DeliveryClass {
	if d := decl.GetDelivery(); d != orkstackv1.DeliveryClass_DELIVERY_CLASS_UNSPECIFIED {
		return d
	}
	return orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_LEAST_ONCE
}

// CheckImage holds a source to its image: its delivery class must be the
// image's, its lanes at most the image's maximum, and its with: what the
// image declares, when it declares an interface.
func CheckImage(img Image, src *orkstackv1.EventSource) error {
	e := Effective(src, Limits{})
	decl := img.Interface.GetEventSource()
	if want := delivery(decl); e.GetDelivery() != want {
		return &Error{Reason: ReasonDeliveryMismatch, Field: "delivery", Message: fmt.Sprintf(
			"the source says %s; its image is %s", deliveryWord(e.GetDelivery()), deliveryWord(want))}
	}
	maxLanes := decl.GetMaxConcurrency()
	if maxLanes == 0 {
		maxLanes = 1
	}
	if e.GetConcurrency() > maxLanes {
		return &Error{Reason: ReasonConfigInvalid, Field: "concurrency", Message: fmt.Sprintf(
			"%d; the image serves at most %d at once", e.GetConcurrency(), maxLanes)}
	}
	if img.Interface == nil {
		return nil
	}
	declared := img.Interface.GetWith()
	with := src.GetWith().GetFields()
	for _, key := range sortedKeys(declared) {
		if _, ok := with[key]; !ok && declared[key].GetRequired() {
			return &Error{Reason: ReasonConfigInvalid, Field: "with." + SafeText(key, 64), Message: "the image requires it"}
		}
	}
	for _, key := range sortedKeys(with) {
		f, ok := declared[key]
		if !ok {
			names := sortedKeys(declared)
			for i, n := range names {
				names[i] = SafeText(n, 64)
			}
			return &Error{Reason: ReasonConfigInvalid, Field: "with." + SafeText(key, 64), Message: fmt.Sprintf(
				"the image declares no such key (it declares %s)", SafeText(strings.Join(names, ", "), 1024))}
		}
		if !hasAnyType(with[key], f.GetType()) {
			return &Error{Reason: ReasonConfigInvalid, Field: "with." + SafeText(key, 64), Message: "the image declares it " + SafeText(f.GetType(), 64)}
		}
	}
	return nil
}

func hasAnyType(v *structpb.Value, types string) bool {
	if types == "" {
		return true
	}
	for _, t := range strings.Split(types, "|") {
		if valueHasType(v, t) {
			return true
		}
	}
	return false
}

// DeliveryWord is a delivery class as a document spells it.
func deliveryWord(d orkstackv1.DeliveryClass) string {
	switch d {
	case orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE:
		return "at-most-once"
	default:
		return "at-least-once"
	}
}

func versions(s string) ([]int32, bool) {
	if strings.TrimSpace(s) == "" {
		return nil, false
	}
	var out []int32
	for _, part := range strings.Split(s, ",") {
		n, err := strconv.ParseInt(strings.TrimSpace(part), 10, 32)
		if err != nil || n <= 0 {
			return nil, false
		}
		out = append(out, int32(n))
	}
	return out, true
}

// common is the versions in both lists, highest first.
func common(have, host []int32) []int32 {
	var out []int32
	for _, h := range host {
		for _, v := range have {
			if v == h {
				out = append(out, v)
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] > out[j] })
	return out
}

func joinVersions(vs []int32) string {
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = strconv.Itoa(int(v))
	}
	return strings.Join(parts, ",")
}

// SafeText renders text an image or a publisher wrote for one of
// OrkStack's sentences: valid UTF-8, no control character, at most limit
// bytes.
func SafeText(s string, limit int) string {
	var b strings.Builder
	for _, r := range strings.ToValidUTF8(s, "�") {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			r = '�'
		}
		if b.Len()+len(string(r)) > limit {
			b.WriteString("…")
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}
