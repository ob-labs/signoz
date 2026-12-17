package aivision

import (
	"reflect"
	"strings"
	"testing"
)

func TestPilotDurationPairingSkipsMeasuredRows(t *testing.T) {
	query := pilotModelDurationSQL("logs", pilotRequestEvents, logOptionalNumberAttributeSQL("duration_ms"), "0")
	if !strings.Contains(query, `WHERE NULLIF(JSON_UNQUOTE(JSON_EXTRACT(logs.query_attributes_v1, '$."duration_ms"')), '') IS NULL`) {
		t.Fatal("duration lookup must exclude measured requests before pairing")
	}
	if strings.Contains(query, "pilot.raw_event") || strings.Contains(query, "JSON_EXTRACT(JSON_UNQUOTE(JSON_EXTRACT") {
		t.Fatal("duration lookup must read normalized attributes without nested JSON parsing")
	}
}

func TestPilotPairingRejectsConflictingAgentAndTurn(t *testing.T) {
	match := pilotPairMatchSQL("logs")
	for _, identity := range []struct {
		key string
		sql func(alias string) string
	}{
		{"gen_ai.agent.id", pilotInstanceAttributeSQL},
		{"gen_ai.turn.id", func(alias string) string { return pilotAttributeSQL(alias, "gen_ai.turn.id") }},
	} {
		pair := identity.sql("pilot_pair")
		outer := identity.sql("logs")
		condition := `(` + pair + ` IS NULL OR ` + outer + ` IS NULL OR ` + pair + ` = ` + outer + `)`
		if !strings.Contains(match, condition) {
			t.Fatalf("pair matcher does not reject conflicting %s: %s", identity.key, match)
		}
	}
	for name, query := range map[string]string{
		"duration": pilotModelDurationSQL("logs", pilotRequestEvents, logOptionalNumberAttributeSQL("duration_ms"), "0"),
		"status":   pilotRequestStatusSQL("logs"),
	} {
		if !strings.Contains(query, match) {
			t.Fatalf("%s lookup does not share the identity matcher: %s", name, query)
		}
	}
}

func TestPilotAgentInstancePrefersResourceAttribute(t *testing.T) {
	for _, alias := range []string{"pilot_pair", "logs"} {
		got := pilotInstanceAttributeSQL(alias)
		want := `COALESCE(NULLIF(JSON_UNQUOTE(JSON_EXTRACT(` + alias + `.resource_attributes, '$."gen_ai.agent.id"')), ''), ` +
			pilotAttributeSQL(alias, "gen_ai.agent.id") + `)`
		if got != want {
			t.Fatalf("instance identity for %s = %s, want %s", alias, got, want)
		}
	}
}

func TestPilotPairingRequiresUniqueCounterpart(t *testing.T) {
	unique := pilotCompanionUniqueSQL("logs")
	for _, want := range []string{
		`pilot_pair.log_id = logs.log_id`,
		`NOT EXISTS`,
		`pilot_peer.log_id <> logs.log_id`,
		pilotRequestEvents,
		pilotResponseEvents,
	} {
		if !strings.Contains(unique, want) {
			t.Fatalf("unique companion guard is missing %q: %s", want, unique)
		}
	}
	for name, query := range map[string]string{
		"duration": pilotModelDurationSQL("logs", pilotRequestEvents, logOptionalNumberAttributeSQL("duration_ms"), "0"),
		"status":   pilotRequestStatusSQL("logs"),
	} {
		if !strings.Contains(query, unique) {
			t.Fatalf("%s lookup does not require a unique counterpart: %s", name, query)
		}
	}
}

func TestPilotStatusProjectionMapsCancelledAndBlockedOutcomes(t *testing.T) {
	store := &oceanBaseStore{cfg: config{TablePrefix: "verify"}}
	projection := store.pilotStatusProjection("trace_span")
	for _, outcome := range []string{"WHEN 'ok' THEN 1", "WHEN 'error' THEN 2", "WHEN 'cancelled' THEN 2", "WHEN 'blocked' THEN 2"} {
		if !strings.Contains(projection, outcome) {
			t.Fatalf("projection is missing %q: %s", outcome, projection)
		}
	}
}

func TestEventStreamPage(t *testing.T) {
	filter := "event' OR 1=1"
	tail, args, err := eventStreamPage(map[string]any{"offset": 1000, "event": filter}, "event_name", []any{"scope"}, 500)
	if err != nil || strings.Contains(tail, filter) || !strings.Contains(tail, "log_id DESC LIMIT ? OFFSET ?") || !reflect.DeepEqual(args, []any{"scope", filter, 500, int64(1000)}) {
		t.Fatalf("invalid page: %s %v %v", tail, args, err)
	}
	if _, _, err := eventStreamPage(map[string]any{"offset": -1}, "event_name", nil, 500); err == nil {
		t.Fatal("negative offset accepted")
	}
}

func TestPilotActiveMilliseconds(t *testing.T) {
	ms := int64(1_000_000)
	marker := func(session, turn, boundary string, instant int64) map[string]any {
		return map[string]any{
			"user_id": "subject", "session_id": session, "turn_id": turn,
			"event_ns": instant * ms, boundary: "true",
		}
	}
	rows := []map[string]any{
		marker("first", "turn", "turn_start", 10),
		marker("first", "turn", "turn_end", 25),
		marker("second", "turn", "turn_start", 20),
		marker("second", "turn", "turn_end", 40),
		marker("third", "turn", "turn_start", 46),
		marker("third", "turn", "turn_end", 49),
	}
	rows[0]["lifecycle"] = 1
	rows = append(rows, marker("first", "turn", "turn_start", 17))
	if got, partial := pilotActiveMilliseconds(rows, 15*ms, 48*ms); got != float64(27) || partial {
		t.Fatalf("union clipped to the requested time = %v, want 27 ms", got)
	}
	if got, partial := pilotActiveMilliseconds(append(rows, marker("unfinished", "turn", "turn_start", 23)), 15*ms, 48*ms); got != float64(27) || !partial {
		t.Fatalf("incomplete input returned %v, partial=%t, want 27 ms marked partial", got, partial)
	}
}

func TestPilotBoundaryRows(t *testing.T) {
	rows := []map[string]any{
		{
			"user_id": "u1", "session_id": "s1", "event_ns": int64(100),
			"attributes": map[string]any{
				"pilot.event.name":  "other",
				"gen_ai.turn.id":    "turn-1",
				"gen_ai.turn.start": "true",
			},
		},
		{
			"user_id": "u1", "session_id": "s1", "event_ns": int64(200),
			"attributes": map[string]any{
				"pilot.event.name": "tool.call",
				"gen_ai.turn.id":   "turn-1",
				"gen_ai.turn.end":  "true",
			},
		},
		{
			"user_id": "u1", "session_id": "s1", "event_ns": int64(300),
			"attributes": map[string]any{
				"pilot.event.name":  "llm.request",
				"gen_ai.turn.start": "false",
			},
		},
		{"user_id": "u1", "session_id": "s1", "event_ns": int64(400), "attributes": "not-an-object"},
	}
	got := pilotBoundaryRows(rows)
	if len(got) != 2 {
		t.Fatalf("boundary rows = %d, want 2: %#v", len(got), got)
	}
	if got[0]["turn_id"] != "turn-1" || got[0]["turn_start"] != "true" || got[0]["turn_end"] != "" || got[0]["lifecycle"] != int64(1) {
		t.Fatalf("top-level boundary = %#v", got[0])
	}
	if got[1]["turn_id"] != "turn-1" || got[1]["turn_end"] != "true" || got[1]["turn_start"] != "" || got[1]["lifecycle"] != int64(0) {
		t.Fatalf("end boundary = %#v", got[1])
	}
	if got[1]["event_ns"] != int64(200) || got[1]["user_id"] != "u1" || got[1]["session_id"] != "s1" {
		t.Fatalf("boundary identity = %#v", got[1])
	}
}
