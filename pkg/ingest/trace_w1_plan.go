package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	w1SpanFootprintLimit  = 2 << 20
	w1NormalizedRowLimit  = 4 << 20
	w1AttributeValueLimit = 1 << 20
	w1ChunkSpanLimit      = 256
	w1ChunkByteLimit      = 16 << 20
	w1TraceSpanLimit      = 100000
	w1TraceByteLimit      = 128 << 20
)

type w1Rejection string

const (
	w1InvalidIdentity        w1Rejection = "invalid_span_identity"
	w1InvalidOwner           w1Rejection = "unverified_trace_ownership"
	w1ConflictingOwners      w1Rejection = "conflicting_trace_ownership"
	w1ConflictingVersions    w1Rejection = "conflicting_span_versions"
	w1RejectedDuplicate      w1Rejection = "unverified_duplicate_version"
	w1SpanFootprintTooLarge  w1Rejection = "span_footprint_too_large"
	w1NormalizedRowTooLarge  w1Rejection = "normalized_row_too_large"
	w1TooManyFields          w1Rejection = "span_structure_too_large"
	w1InvalidField           w1Rejection = "invalid_span_field"
	w1AttributeValueTooLarge w1Rejection = "attribute_value_too_large"
	w1TraceCapacityExceeded  w1Rejection = "trace_capacity_exceeded"
	w1LegacyCapacityUnproven w1Rejection = "legacy_trace_capacity_unverified"
)

type w1Receipt struct {
	reasons  map[w1Rejection]int
	rejected int
}

func (r *w1Receipt) reject(reason w1Rejection, count int) {
	if count == 0 {
		return
	}
	if r.reasons == nil {
		r.reasons = make(map[w1Rejection]int)
	}
	r.reasons[reason] += count
	r.rejected += count
}

type w1Owner struct {
	agent, user, product string
}

const w1TrustedProductKey = "aivision.agent.product"

var w1ResourceIdentityKeys = func() map[string]bool {
	keys := map[string]bool{
		trustedOrgIDKey: true, trustedSpaceIDKey: true, trustedUserIDKey: true,
		"aivision.agent.id": true, "service.name": true,
	}
	for _, group := range [][]string{correlationKeys.org, correlationKeys.space, correlationKeys.run, correlationKeys.session, correlationKeys.user, correlationKeys.product, correlationKeys.agent} {
		for _, key := range group {
			keys[key] = true
		}
	}
	return keys
}()

type w1ResourceIdentity struct {
	values    map[string]pcommon.Value
	strings   map[string]string
	ambiguous bool
}

func w1ReadResourceIdentity(attrs pcommon.Map) *w1ResourceIdentity {
	identity := &w1ResourceIdentity{values: make(map[string]pcommon.Value), strings: make(map[string]string)}
	attrs.Range(func(key string, value pcommon.Value) bool {
		if w1ResourceIdentityKeys[key] {
			if _, exists := identity.values[key]; exists {
				identity.ambiguous = true
			} else {
				identity.values[key] = value
			}
		}
		return true
	})
	return identity
}

func (i *w1ResourceIdentity) lookup(key string) (string, bool) {
	if value, ok := i.strings[key]; ok {
		return value, true
	}
	value, ok := i.values[key]
	if !ok {
		return "", false
	}
	text := value.AsString()
	i.strings[key] = text
	return text, true
}

type w1SpanContext struct {
	resource ptrace.ResourceSpans
	scope    ptrace.ScopeSpans
}

func (s *w1SpanContext) rowContext(resourceJSON string, serviceName string) (spanRowContext, error) {
	scope := s.scope.Scope()
	scopeJSON, err := jsonString(scope.Attributes().AsRaw())
	if err != nil {
		return spanRowContext{}, err
	}
	return spanRowContext{
		resourceJSON: resourceJSON, scopeJSON: scopeJSON, serviceName: serviceName,
		resourceSchema: s.resource.SchemaUrl(), scopeSchema: s.scope.SchemaUrl(),
		scopeName: scope.Name(), scopeVersion: scope.Version(),
	}, nil
}

type w1SpanCandidate struct {
	span        ptrace.Span
	scope       *w1SpanContext
	correlation correlation
	id          string
	signature   string
	bytes       uint64
	isolated    bool
	occurrences int
	reason      w1Rejection
}

type w1TraceGroup struct {
	key         traceSourceKey
	owner       w1Owner
	mixedOwners bool
	items       []*w1SpanCandidate
	rejected    int
	itemsByID   map[string]*w1SpanCandidate
}

func (g *w1TraceGroup) add(candidate *w1SpanCandidate) {
	existing := g.itemsByID[candidate.id]
	if existing == nil {
		g.itemsByID[candidate.id] = candidate
		g.items = append(g.items, candidate)
		return
	}
	existing.occurrences++
	if existing.reason == w1ConflictingVersions || existing.reason == w1RejectedDuplicate {
		return
	}
	if existing.reason == "" && candidate.reason == "" {
		if existing.signature != candidate.signature {
			existing.reason = w1ConflictingVersions
		}
		return
	}
	// A rejected occurrence cannot establish equality with a valid one. Keep
	// the whole ID out of the write plan without claiming a proven conflict.
	if existing.reason == "" || candidate.reason == "" {
		existing.reason = w1RejectedDuplicate
	}
}

type w1TracePlan struct {
	groups  []*w1TraceGroup
	receipt w1Receipt
}

func planW1TraceInput(ctx context.Context, traces ptrace.Traces, orgID string) (w1TracePlan, error) {
	var plan w1TracePlan
	byTrace := make(map[traceSourceKey]*w1TraceGroup)
	marshaler := &ptrace.ProtoMarshaler{}
	resources := traces.ResourceSpans()
	for i := 0; i < resources.Len(); i++ {
		resource := resources.At(i)
		resourceAttrs := resource.Resource().Attributes()
		resourceIdentity := w1ReadResourceIdentity(resourceAttrs)
		stampedProduct, hasStampedProduct := resourceIdentity.values[w1TrustedProductKey]
		validStampedProduct := hasStampedProduct && (stampedProduct.Type() == pcommon.ValueTypeStr && stampedProduct.Str() != "")
		resourceBase := marshaler.ResourceSpansSize(resource)
		scopes := resource.ScopeSpans()
		for j := 0; j < scopes.Len(); j++ {
			resourceBase -= w1MessageFieldSize(marshaler.ScopeSpansSize(scopes.At(j)))
		}
		resourceReason := w1ValidateResource(resource, resourceBase)
		var resourceJSON, serviceName string
		if resourceReason == "" {
			var err error
			resourceJSON, err = jsonString(resourceAttrs.AsRaw())
			if err != nil {
				return w1TracePlan{}, err
			}
			serviceName = attributeString(resourceAttrs, "service.name")
		}
		for j := 0; j < scopes.Len(); j++ {
			scope := scopes.At(j)
			spanScope := &w1SpanContext{resource: resource, scope: scope}
			spans := scope.Spans()
			scopeBase := marshaler.ScopeSpansSize(scope)
			spanSizes := make([]int, spans.Len())
			for k := 0; k < spans.Len(); k++ {
				spanSizes[k] = marshaler.SpanSize(spans.At(k))
				scopeBase -= w1MessageFieldSize(spanSizes[k])
			}
			scopeReason := resourceReason
			if scopeReason == "" {
				scopeReason = w1ValidateScope(scope, resourceBase, scopeBase)
			}
			var rowContext spanRowContext
			if scopeReason == "" {
				var err error
				rowContext, err = spanScope.rowContext(resourceJSON, serviceName)
				if err != nil {
					return w1TracePlan{}, err
				}
			}
			for k := 0; k < spans.Len(); k++ {
				if err := ctx.Err(); err != nil {
					return w1TracePlan{}, err
				}
				span := spans.At(k)
				if span.TraceID().IsEmpty() || span.SpanID().IsEmpty() {
					plan.receipt.reject(w1InvalidIdentity, 1)
					continue
				}
				corr := extractCorrelationStrings(resourceIdentity.lookup, attributeStrings(span.Attributes()), orgID)
				// The authenticated gateway overwrites this resource key. Keep
				// ordinary OTLP attributes intact without letting them steer W1 routing.
				if hasStampedProduct && validStampedProduct {
					corr.product = stampedProduct.Str()
				}
				if !w1ValidText(corr.orgID, 255) || corr.orgID == "" || !w1ValidText(corr.spaceID, 255) || corr.spaceID == "" {
					plan.receipt.reject(w1InvalidOwner, 1)
					continue
				}
				key := traceSourceKey{OrgID: corr.orgID, SpaceID: corr.spaceID, TraceID: traceIDString(span.TraceID())}
				group := byTrace[key]
				if group == nil {
					group = &w1TraceGroup{key: key, itemsByID: make(map[string]*w1SpanCandidate)}
					byTrace[key] = group
					plan.groups = append(plan.groups, group)
				}
				candidate := &w1SpanCandidate{span: span, scope: spanScope, correlation: corr, id: spanIDString(span.SpanID()), occurrences: 1, reason: scopeReason}
				owner, validOwner := resourceIdentity.ownerFor(corr, orgID)
				if validOwner && validStampedProduct {
					if group.owner == (w1Owner{}) {
						group.owner = owner
					} else if group.owner != owner {
						group.mixedOwners = true
					}
				} else {
					// Without ownership proof, a rejection must not update another owner's coverage.
					group.mixedOwners = true
					if candidate.reason == "" {
						candidate.reason = w1InvalidOwner
					}
				}
				if candidate.reason == "" && w1CanonicalSize(resourceBase, scopeBase, spanSizes[k]) > w1SpanFootprintLimit {
					candidate.reason = w1SpanFootprintTooLarge
				}
				if candidate.reason == "" {
					candidate.reason = w1ValidateSpan(span, corr)
				}
				if candidate.reason == "" {
					// Incoming restoration markers are never authoritative. Charge
					// them in the wire limits, then remove them before hashing both
					// attributes and payload. Do not mutate the incoming pdata.
					if _, ok := span.Attributes().Get(MediaOriginalsAttribute); ok {
						clean := ptrace.NewSpan()
						span.CopyTo(clean)
						clean.Attributes().Remove(MediaOriginalsAttribute)
						candidate.span = clean
					}
					candidate.isolated = candidate.requiresOwnTransaction()
					rowContext.correlation = corr
					row, err := mapSpanRow(candidate.span, k, rowContext)
					if err != nil {
						return w1TracePlan{}, err
					}
					candidate.signature, candidate.bytes, err = w1NormalizedFacts(row)
					if err != nil {
						return w1TracePlan{}, err
					}
					if candidate.bytes > w1NormalizedRowLimit {
						candidate.reason = w1NormalizedRowTooLarge
					}
				}
				group.add(candidate)
			}
		}
	}
	for _, group := range plan.groups {
		accepted := group.items[:0]
		for _, item := range group.items {
			reason := item.reason
			if group.mixedOwners {
				reason = w1ConflictingOwners
				if group.owner == (w1Owner{}) {
					reason = w1InvalidOwner
				}
			}
			if reason != "" {
				plan.receipt.reject(reason, item.occurrences)
				group.rejected += item.occurrences
				continue
			}
			accepted = append(accepted, item)
		}
		clear(group.items[len(accepted):])
		group.items = accepted
		group.itemsByID = nil
	}
	return plan, nil
}

func (i *w1ResourceIdentity) ownerFor(corr correlation, configuredOrg string) (w1Owner, bool) {
	space, okSpace := i.values[trustedSpaceIDKey]
	agent, okAgent := i.values["aivision.agent.id"]
	if i.ambiguous || !okSpace || !okAgent || space.Type() != pcommon.ValueTypeStr || agent.Type() != pcommon.ValueTypeStr {
		return w1Owner{}, false
	}
	owner := w1Owner{agent: agent.Str(), user: corr.userID, product: corr.product}
	if !w1ValidText(owner.agent, 255) || !w1ValidText(owner.user, 255) || !w1ValidText(owner.product, 255) {
		return w1Owner{}, false
	}
	// A client correlation alias must never substitute for an absent gateway stamp.
	user, userOK := i.values[trustedUserIDKey]
	org, orgOK := i.values[trustedOrgIDKey]
	if configuredOrg == "" && (!orgOK || org.Type() != pcommon.ValueTypeStr || org.Str() != corr.orgID) {
		return w1Owner{}, false
	}
	scope := deletionAgent{corr.orgID, corr.spaceID, owner.agent}
	return owner, scope.valid() && userOK && user.Type() == pcommon.ValueTypeStr && user.Str() == owner.user &&
		space.Str() == corr.spaceID && owner.user != "" && owner.product != "" &&
		strings.TrimSpace(corr.orgID) == corr.orgID && strings.TrimSpace(corr.spaceID) == corr.spaceID && strings.TrimSpace(owner.agent) == owner.agent
}

// ResourceSpans and ScopeSpans expose their exact canonical protobuf sizes.
// Subtracting the repeated children leaves the referenced wrapper sizes, so a
// Span can be checked with its entire resource/scope without cloning them.
func w1MessageFieldSize(message int) int {
	return protowire.SizeTag(1) + protowire.SizeBytes(message)
}

func w1CanonicalSize(resource, scope, span int) int {
	return w1MessageFieldSize(resource + w1MessageFieldSize(scope+w1MessageFieldSize(span)))
}

func w1ValidateResource(rs ptrace.ResourceSpans, size int) w1Rejection {
	if size > w1SpanFootprintLimit {
		return w1SpanFootprintTooLarge
	}
	if !w1ValidText(rs.SchemaUrl(), 512) {
		return w1InvalidField
	}
	attrs := rs.Resource().Attributes()
	if service, ok := attrs.Get("service.name"); ok && !w1ValidText(service.AsString(), 255) {
		return w1InvalidField
	}
	return w1ValidateAttributes(attrs, 128)
}

func w1ValidateScope(ss ptrace.ScopeSpans, resourceSize, scopeSize int) w1Rejection {
	if w1CanonicalSize(resourceSize, scopeSize, 0) > w1SpanFootprintLimit {
		return w1SpanFootprintTooLarge
	}
	scope := ss.Scope()
	if !w1ValidText(ss.SchemaUrl(), 512) || !w1ValidText(scope.Name(), 255) || !w1ValidText(scope.Version(), 255) {
		return w1InvalidField
	}
	return w1ValidateAttributes(scope.Attributes(), 64)
}

func w1ValidateSpan(span ptrace.Span, corr correlation) w1Rejection {
	status := span.Status()
	traceState := span.TraceState().AsRaw()
	if !w1ValidText(span.Name(), 512) || !utf8.ValidString(status.Message()) || len(status.Message()) > 32<<10 ||
		!utf8.ValidString(traceState) || len(traceState) > 65535 || int32(int16(status.Code())) != int32(status.Code()) {
		return w1InvalidField
	}
	for _, value := range []string{corr.runID, corr.sessionID, corr.userID, corr.product, corr.agentName} {
		if !w1ValidText(value, 255) {
			return w1InvalidField
		}
	}
	if span.Events().Len() > 128 || span.Links().Len() > 128 {
		return w1TooManyFields
	}
	if reason := w1ValidateAttributes(span.Attributes(), 256); reason != "" {
		return reason
	}
	for i := 0; i < span.Events().Len(); i++ {
		event := span.Events().At(i)
		if !w1ValidText(event.Name(), 512) {
			return w1InvalidField
		}
		if reason := w1ValidateAttributes(event.Attributes(), 128); reason != "" {
			return reason
		}
	}
	for i := 0; i < span.Links().Len(); i++ {
		link := span.Links().At(i)
		if !utf8.ValidString(link.TraceState().AsRaw()) {
			return w1InvalidField
		}
		if reason := w1ValidateAttributes(link.Attributes(), 128); reason != "" {
			return reason
		}
	}
	return ""
}

func w1ValidText(value string, runes int) bool {
	return len(value) <= runes*utf8.UTFMax && utf8.ValidString(value) && utf8.RuneCountInString(value) <= runes
}

func w1ValidateAttributes(attrs pcommon.Map, limit int) w1Rejection {
	if attrs.Len() > limit {
		return w1TooManyFields
	}
	var reason w1Rejection
	seen := make(map[string]bool, attrs.Len())
	attrs.Range(func(key string, value pcommon.Value) bool {
		if seen[key] || !w1ValidKey(key) || !w1ValidValue(value, 1) {
			reason = w1InvalidField
			return false
		}
		seen[key] = true
		encoded, err := jsonString(value.AsRaw())
		if err != nil {
			reason = w1InvalidField
			return false
		}
		if len(encoded) > w1AttributeValueLimit {
			reason = w1AttributeValueTooLarge
			return false
		}
		return true
	})
	return reason
}

func w1ValidKey(key string) bool {
	return len(key) <= 256 && utf8.ValidString(key)
}

func w1ValidValue(value pcommon.Value, depth int) bool {
	if depth > w1ValueDepthLimit {
		return false
	}
	switch value.Type() {
	case pcommon.ValueTypeStr:
		return utf8.ValidString(value.Str())
	case pcommon.ValueTypeMap:
		valid := true
		seen := make(map[string]bool, value.Map().Len())
		value.Map().Range(func(key string, child pcommon.Value) bool {
			valid = !seen[key] && w1ValidKey(key) && w1ValidValue(child, depth+1)
			seen[key] = true
			return valid
		})
		return valid
	case pcommon.ValueTypeSlice:
		slice := value.Slice()
		for i := 0; i < slice.Len(); i++ {
			if !w1ValidValue(slice.At(i), depth+1) {
				return false
			}
		}
	}
	return true
}

// All writable columns enter the fingerprint. Numeric SQL columns use string
// arguments for uint64 compatibility with the driver but are fixed-width
// storage, so those four strings do not enter the variable-width byte sum.
func w1NormalizedFacts(row []any) (string, uint64, error) {
	if len(row) != 31 {
		return "", 0, fmt.Errorf("unexpected normalized Span row shape")
	}
	return normalizedRowFacts(row)
}

// The byte accounting is used only for the W1 Span contract. The OTLP
// receipt path shares the same length-framed encoding for traces and logs.
func normalizedRowFacts(row []any) (string, uint64, error) {
	hash := sha256.New()
	var bytes uint64
	var scratch [9]byte
	for index, value := range row {
		switch field := value.(type) {
		case string:
			scratch[0] = 's'
			binary.BigEndian.PutUint64(scratch[1:], uint64(len(field)))
			_, _ = hash.Write(scratch[:])
			_, _ = hash.Write([]byte(field))
			if index != 2 && index != 11 && index != 12 && index != 13 {
				bytes += uint64(len(field))
			}
		case uint32:
			scratch[0] = 'u'
			binary.BigEndian.PutUint64(scratch[1:], uint64(field))
			_, _ = hash.Write(scratch[:])
		case int16:
			scratch[0] = 'i'
			binary.BigEndian.PutUint64(scratch[1:], uint64(int64(field)))
			_, _ = hash.Write(scratch[:])
		default:
			return "", 0, fmt.Errorf("unexpected normalized OTLP column %d", index)
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), bytes, nil
}
