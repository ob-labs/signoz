package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	w1EnvelopeByteLimit = 8 << 20
	w1EnvelopeWorkLimit = 262144
	w1ValueDepthLimit   = 32
)

var (
	errW1EnvelopeCapacity  = errors.New("trace envelope exceeds its capacity")
	errW1EnvelopeMalformed = errors.New("invalid trace envelope")
)

type w1EnvelopeBudget uint8

const (
	w1Uncounted w1EnvelopeBudget = iota
	w1Resources
	w1Scopes
	w1Spans
	w1KeyValues
	w1Events
	w1Links
	w1ValueNodes
	w1BudgetCount
)

var w1EnvelopeLimits = [w1BudgetCount]int{
	w1Resources: 128, w1Scopes: 256, w1Spans: 2048,
	w1KeyValues: 32768, w1Events: 8192, w1Links: 8192, w1ValueNodes: 65536,
}

type w1EnvelopeMessage uint8

const (
	w1Request w1EnvelopeMessage = iota
	w1ResourceSpans
	w1ScopeSpans
	w1Resource
	w1Scope
	w1Span
	w1Event
	w1Link
	w1KeyValue
	w1AnyValue
	w1ArrayValue
	w1MapValue
	w1Status
	w1EntityRef
)

type w1MessageField struct {
	number   protowire.Number
	name     string
	alias    string
	message  w1EnvelopeMessage
	repeated bool
}

// The receiver needs the message fields that can allocate nested pdata.
// Scalar and unknown fields still consume the work budget.
var w1EnvelopeSchema = [...]struct {
	budget w1EnvelopeBudget
	fields []w1MessageField
}{
	w1Request: {fields: []w1MessageField{{1, "resourceSpans", "resource_spans", w1ResourceSpans, true}}},
	w1ResourceSpans: {w1Resources, []w1MessageField{
		{1, "resource", "", w1Resource, false}, {2, "scopeSpans", "scope_spans", w1ScopeSpans, true},
	}},
	w1ScopeSpans: {w1Scopes, []w1MessageField{
		{1, "scope", "", w1Scope, false}, {2, "spans", "", w1Span, true},
	}},
	w1Resource: {fields: []w1MessageField{
		{1, "attributes", "", w1KeyValue, true}, {3, "entityRefs", "entity_refs", w1EntityRef, true},
	}},
	w1Scope: {fields: []w1MessageField{{3, "attributes", "", w1KeyValue, true}}},
	w1Span: {w1Spans, []w1MessageField{
		{9, "attributes", "", w1KeyValue, true}, {11, "events", "", w1Event, true},
		{13, "links", "", w1Link, true}, {15, "status", "", w1Status, false},
	}},
	w1Event:    {w1Events, []w1MessageField{{3, "attributes", "", w1KeyValue, true}}},
	w1Link:     {w1Links, []w1MessageField{{4, "attributes", "", w1KeyValue, true}}},
	w1KeyValue: {w1KeyValues, []w1MessageField{{2, "value", "", w1AnyValue, false}}},
	w1AnyValue: {w1ValueNodes, []w1MessageField{
		{5, "arrayValue", "array_value", w1ArrayValue, false},
		{6, "kvlistValue", "kvlist_value", w1MapValue, false},
	}},
	w1ArrayValue: {w1ValueNodes, []w1MessageField{{1, "values", "", w1AnyValue, true}}},
	w1MapValue:   {w1ValueNodes, []w1MessageField{{1, "values", "", w1KeyValue, true}}},
	w1Status:     {},
	w1EntityRef:  {},
}

type w1EnvelopeCounts struct {
	entries [w1BudgetCount]int
	steps   int
}

func (c *w1EnvelopeCounts) step() error {
	c.steps++
	if c.steps > w1EnvelopeWorkLimit {
		return errW1EnvelopeCapacity
	}
	return nil
}

func (c *w1EnvelopeCounts) enter(message w1EnvelopeMessage, depth int) (int, error) {
	budget := w1EnvelopeSchema[message].budget
	if budget != w1Uncounted {
		c.entries[budget]++
		if c.entries[budget] > w1EnvelopeLimits[budget] {
			return 0, errW1EnvelopeCapacity
		}
	}
	if message == w1AnyValue {
		depth++
		if depth > w1ValueDepthLimit {
			return 0, errW1EnvelopeCapacity
		}
	}
	return depth, nil
}

// preflightW1TraceEnvelope checks the wire shape without constructing pdata
// or normalized rows. The mapping stage handles limits local to a Span.
func preflightW1TraceEnvelope(body []byte, isJSON bool) error {
	if len(body) > w1EnvelopeByteLimit {
		return errW1EnvelopeCapacity
	}
	var counts w1EnvelopeCounts
	if !isJSON {
		return counts.protoMessage(body, w1Request, 0)
	}
	if !utf8.Valid(body) {
		return errW1EnvelopeMalformed
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	walker := w1JSONEnvelope{decoder: decoder, counts: &counts}
	first, err := walker.token()
	if err != nil {
		return err
	}
	if first != json.Delim('{') {
		return errW1EnvelopeMalformed
	}
	if err := walker.message(first, w1Request, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errW1EnvelopeMalformed
	}
	return nil
}

func (c *w1EnvelopeCounts) protoMessage(body []byte, message w1EnvelopeMessage, depth int) error {
	depth, err := c.enter(message, depth)
	if err != nil {
		return err
	}
	for len(body) > 0 {
		if err := c.step(); err != nil {
			return err
		}
		number, wireType, tagSize := protowire.ConsumeTag(body)
		// OTLP has no groups. Reject groups instead of recursively skipping them.
		if tagSize < 0 || !number.IsValid() || wireType == protowire.StartGroupType || wireType == protowire.EndGroupType {
			return errW1EnvelopeMalformed
		}
		body = body[tagSize:]
		var child *w1MessageField
		for i := range w1EnvelopeSchema[message].fields {
			field := &w1EnvelopeSchema[message].fields[i]
			if field.number == number {
				child = field
				break
			}
		}
		if child == nil {
			size := protowire.ConsumeFieldValue(number, wireType, body)
			if size < 0 {
				return errW1EnvelopeMalformed
			}
			body = body[size:]
			continue
		}
		if wireType != protowire.BytesType {
			return errW1EnvelopeMalformed
		}
		payload, size := protowire.ConsumeBytes(body)
		if size < 0 {
			return errW1EnvelopeMalformed
		}
		if err := c.protoMessage(payload, child.message, depth); err != nil {
			return err
		}
		body = body[size:]
	}
	return nil
}

type w1JSONEnvelope struct {
	decoder *json.Decoder
	counts  *w1EnvelopeCounts
}

func (w w1JSONEnvelope) token() (json.Token, error) {
	token, err := w.decoder.Token()
	if err != nil {
		return nil, errW1EnvelopeMalformed
	}
	return token, w.counts.step()
}

func (w w1JSONEnvelope) message(first json.Token, kind w1EnvelopeMessage, depth int) error {
	depth, err := w.counts.enter(kind, depth)
	if err != nil || first == nil {
		return err
	}
	if first != json.Delim('{') {
		return errW1EnvelopeMalformed
	}
	for w.decoder.More() {
		key, err := w.token()
		if err != nil {
			return err
		}
		name, ok := key.(string)
		if !ok {
			return errW1EnvelopeMalformed
		}
		value, err := w.token()
		if err != nil {
			return err
		}
		if err := w.field(name, value, kind, depth); err != nil {
			return err
		}
	}
	_, err = w.token()
	return err
}

func (w w1JSONEnvelope) field(name string, value json.Token, kind w1EnvelopeMessage, depth int) error {
	for _, field := range w1EnvelopeSchema[kind].fields {
		if field.name != name && (field.alias == "" || field.alias != name) {
			continue
		}
		if !field.repeated {
			return w.message(value, field.message, depth)
		}
		if value == nil {
			return nil
		}
		if value != json.Delim('[') {
			return errW1EnvelopeMalformed
		}
		for w.decoder.More() {
			item, err := w.token()
			if err != nil {
				return err
			}
			if err := w.message(item, field.message, depth); err != nil {
				return err
			}
		}
		_, err := w.token()
		return err
	}
	return w.skipValue(value, 0)
}

func (w w1JSONEnvelope) skipValue(value json.Token, depth int) error {
	if value != json.Delim('{') && value != json.Delim('[') {
		return nil
	}
	if depth >= w1ValueDepthLimit {
		return errW1EnvelopeCapacity
	}
	for w.decoder.More() {
		token, err := w.token()
		if err != nil {
			return err
		}
		if err := w.skipValue(token, depth+1); err != nil {
			return err
		}
	}
	_, err := w.token()
	return err
}
