package ingest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTraceDeletionOwnershipRetainsPreviousOwner(t *testing.T) {
	var ownership traceOwnership
	ownership.observe("agent-a", true)
	require.True(t, ownership.exclusivelyOwnedBy("agent-a"))
	ownership.observe("agent-b", true)
	require.False(t, ownership.exclusivelyOwnedBy("agent-b"), "upsert may replace the last stored span without establishing exclusivity")
	require.False(t, ownership.exclusivelyOwnedBy("agent-a"))
	require.True(t, ownership.entirelyForeignTo("agent-c"))
	require.False(t, ownership.entirelyForeignTo("agent-a"))
}

func TestTraceDeletionOwnershipUnknownAndOrphan(t *testing.T) {
	ownership := traceOwnership{Incomplete: true}
	ownership.observe("agent-a", true)
	require.False(t, ownership.exclusivelyOwnedBy("agent-a"))
	require.False(t, ownership.entirelyForeignTo("agent-b"))

	orphan := traceOwnership{}
	orphan.observe("agent-a", false)
	require.False(t, orphan.exclusivelyOwnedBy("agent-a"), "attachments alone do not establish a native Trace")
	orphan.observe("agent-a", true)
	require.True(t, orphan.exclusivelyOwnedBy("agent-a"))
}
