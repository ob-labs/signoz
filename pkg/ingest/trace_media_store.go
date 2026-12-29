package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"regexp"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
)

// mediaScope comes from the authenticated OTLP resource and span, not from a
// model message. The caller must use the same transaction as the span write.
type mediaScope struct {
	org, space, agent, trace, span, direction string
}

var mediaTraceID = regexp.MustCompile(`^[0-9a-f]{32}$`)
var mediaSpanID = regexp.MustCompile(`^[0-9a-f]{16}$`)

// Only admission overflow may degrade inline media to a budget descriptor.
// Keep the invalid-input type for explicit upload callers.
var errTraceMediaSpaceQuota = errors.NewInvalidInputf(errors.CodeInvalidInput, "trace media space quota exceeded")

// Leave 1 MiB for SQL, metadata and framing in a 16 MiB packet, even if
// escaping doubles the binary parameter. This also limits a 16 MiB file
// and its ordinary Base64 original to three appends each.
const mediaWriteChunk = (15 << 20) / 2

// Use the ordinary upsert for small values. For a large value, reserve an
// empty LOB in the same transaction. The upsert locks the content-addressed
// row but never overwrites an existing LOB, so retries need no data transfer.
// Callers must roll back on error, including an incomplete append.
func storeMediaLOB(ctx context.Context, tx *sql.Tx, table, column, insert, id string, data []byte, metadata ...any) error {
	initial := data
	if len(data) > mediaWriteChunk {
		initial = []byte{}
	}
	args := append([]any{id}, metadata...)
	args = append(args, initial)
	if _, err := tx.ExecContext(ctx, insert, args...); err != nil {
		return err
	}
	if len(data) <= mediaWriteChunk {
		return nil
	}
	sizeSQL := "SELECT OCTET_LENGTH(" + column + ") FROM " + table + " WHERE id=? FOR UPDATE"
	var size int
	if err := tx.QueryRowContext(ctx, sizeSQL, id).Scan(&size); err != nil {
		return err
	}
	if size == len(data) {
		return nil
	}
	if size != 0 {
		return fmt.Errorf("unexpected trace media length: stored %d bytes, expected %d", size, len(data))
	}
	update := "UPDATE " + table + " SET " + column + "=CONCAT(" + column + ", CAST(? AS BINARY)) WHERE id=?"
	for offset := 0; offset < len(data); offset += mediaWriteChunk {
		chunk := data[offset:min(offset+mediaWriteChunk, len(data))]
		if _, err := tx.ExecContext(ctx, update, chunk, id); err != nil {
			return err
		}
	}
	if err := tx.QueryRowContext(ctx, sizeSQL, id).Scan(&size); err != nil {
		return err
	}
	if size != len(data) {
		return fmt.Errorf("incomplete trace media write: stored %d bytes, expected %d", size, len(data))
	}
	return nil
}

// persistTraceMedia writes a content-addressed attachment in the caller's
// transaction. A reference is returned only after the database accepts it.
func persistTraceMedia(ctx context.Context, tx *sql.Tx, prefix string, scope mediaScope, media traceMedia) (string, error) {
	if !tablePrefixPattern.MatchString(prefix) || scope.org == "" || scope.space == "" || scope.agent == "" || !mediaTraceID.MatchString(scope.trace) || !mediaSpanID.MatchString(scope.span) || (scope.direction != "input" && scope.direction != "output") {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid trace media scope")
	}
	if len(media.Data) == 0 || len(media.Data) > 16<<20 || !validTraceMedia(media.MIME, media.Data) {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid trace media content")
	}
	hash := sha256.Sum256(media.Data)
	if media.SHA256 != hex.EncodeToString(hash[:]) {
		return "", errors.NewInvalidInputf(errors.CodeInvalidInput, "trace media digest mismatch")
	}
	// The scope is part of the identifier so identical bytes in two spaces or
	// spans never become a cross-tenant capability.
	id := digest(scope.org, scope.space, scope.agent, scope.trace, scope.span, scope.direction, media.MIME, media.SHA256)
	if err := lockTraceMediaQuota(ctx, tx, prefix, scope); err != nil {
		return "", err
	}
	var existing int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tableName(prefix, "trace_media")+" WHERE id=? AND created_at>=?", id, time.Now().Add(-30*24*time.Hour)).Scan(&existing); err != nil {
		return "", err
	}
	if existing == 0 {
		var used int64
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(OCTET_LENGTH(content)),0) FROM "+tableName(prefix, "trace_media")+" WHERE org_id=? AND space_id=? AND created_at>=?", scope.org, scope.space, time.Now().Add(-30*24*time.Hour)).Scan(&used); err != nil {
			return "", err
		}
		if used+int64(len(media.Data)) > 100<<20 {
			return "", errTraceMediaSpaceQuota
		}
	}
	query := "INSERT INTO " + tableName(prefix, "trace_media") + " (id,org_id,space_id,agent_id,trace_id,span_id,direction,mime_type,sha256,content) VALUES (?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE created_at=CURRENT_TIMESTAMP(6)"
	if err := storeMediaLOB(ctx, tx, tableName(prefix, "trace_media"), "content", query, id, media.Data, scope.org, scope.space, scope.agent, scope.trace, scope.span, scope.direction, media.MIME, media.SHA256); err != nil {
		return "", errors.WrapInternalf(err, errors.CodeInternal, "store trace media")
	}
	return id, nil
}

// persistTraceMediaOriginal retains the exact original UTF-8 attribute. It is
// keyed by the projection digest as a span can be re-sent with changed input.
func persistTraceMediaOriginal(ctx context.Context, tx *sql.Tx, prefix string, scope mediaScope, attribute, projected, original string) error {
	if !tablePrefixPattern.MatchString(prefix) || scope.org == "" || scope.space == "" || scope.agent == "" || !mediaTraceID.MatchString(scope.trace) || !mediaSpanID.MatchString(scope.span) || attribute == "" || len(attribute) > 255 || projected == "" || original == "" {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid trace media original")
	}
	hash := sha256.Sum256([]byte(projected))
	projectionDigest := hex.EncodeToString(hash[:])
	id := traceMediaOriginalID(scope, attribute, projected, original)
	query := "INSERT INTO " + tableName(prefix, "trace_media_original") + " (id,org_id,space_id,agent_id,trace_id,span_id,attribute_key,projected_sha256,original) VALUES (?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=VALUES(id)"
	if err := storeMediaLOB(ctx, tx, tableName(prefix, "trace_media_original"), "original", query, id, []byte(original), scope.org, scope.space, scope.agent, scope.trace, scope.span, attribute, projectionDigest); err != nil {
		return errors.WrapInternalf(err, errors.CodeInternal, "store trace media original")
	}
	return nil
}

// persistProjectedTraceAttribute must be called inside the span transaction.
// It returns the original untouched value when no supported media is found.
// Callers must roll back if it returns an error.
func persistProjectedTraceAttribute(ctx context.Context, tx *sql.Tx, prefix string, scope mediaScope, attribute, original string) (string, error) {
	projected, err := projectTraceMedia(original, 16<<20, func(media traceMedia) (string, error) {
		return persistTraceMedia(ctx, tx, prefix, scope, media)
	}, scope)
	if err != nil {
		return "", err
	}
	if projected == original {
		return original, nil
	}
	if err := persistTraceMediaOriginal(ctx, tx, prefix, scope, attribute, projected, original); err != nil {
		return "", err
	}
	return projected, nil
}

func traceMediaOriginalID(scope mediaScope, attribute, projected, original string) string {
	ph := sha256.Sum256([]byte(projected))
	oh := sha256.Sum256([]byte(original))
	return digest(scope.org, scope.space, scope.agent, scope.trace, scope.span, attribute, hex.EncodeToString(ph[:]), hex.EncodeToString(oh[:]))
}

// StoreTraceMedia is the data-plane upload service; HTTP callers never access
// the database or construct storage identities themselves.
func StoreTraceMedia(ctx context.Context, db *sql.DB, prefix, org, space, agent, trace, span, direction, mime string, content []byte) (map[string]any, error) {
	hash := sha256.Sum256(content)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	scope := mediaScope{org, space, agent, trace, span, direction}
	deletionScope := deletionAgent{org, space, agent}
	if !tablePrefixPattern.MatchString(prefix) || !deletionScope.valid() || !acceptsTraceDeletionID(trace) {
		return nil, errTraceDeletionInvalid
	}
	deletion := newTraceDeletionStore(db, prefix, "")
	gate, err := deletion.traceFence(ctx, tx, deletionScope, true)
	if err != nil {
		return nil, err
	}
	if gate.blocks(trace) {
		return nil, errTraceDeletionBusy
	}
	key := traceSourceKey{org, space, trace}
	ownership, err := deletion.lockTrace(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	marked, err := deletion.marked(ctx, tx, key, agent)
	if err != nil {
		return nil, err
	}
	if !marked {
		marked, err = deletion.hasEvidenceMediaMarker(ctx, tx, scope)
		if err != nil {
			return nil, err
		}
	}
	if marked {
		return nil, errDeletedTraceReplay
	}
	if ownership.SourceID == "" {
		ownership, err = deletion.newObservedSource(ctx, tx, key)
		if err != nil {
			return nil, err
		}
	}
	if ownership.Epoch != deletion.epoch || deletion.epoch == "" {
		ownership.Incomplete = true
	}
	ownership.observe(agent, false)
	if err = deletion.saveOwnership(ctx, tx, key, ownership); err != nil {
		return nil, err
	}
	id, err := persistTraceMedia(ctx, tx, prefix, scope, traceMedia{mime, hex.EncodeToString(hash[:]), content})
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "type": "aivision_attachment", "mimeType": mime, "sha256": hex.EncodeToString(hash[:]), "spaceId": space, "agentId": agent}, nil
}

func lockTraceMediaQuota(ctx context.Context, tx *sql.Tx, prefix string, scope mediaScope) error {
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+tableName(prefix, "trace_media_quota")+" (org_id,space_id) VALUES (?,?) ON DUPLICATE KEY UPDATE space_id=VALUES(space_id)", scope.org, scope.space); err != nil {
		return err
	}
	var space string
	return tx.QueryRowContext(ctx, "SELECT space_id FROM "+tableName(prefix, "trace_media_quota")+" WHERE org_id=? AND space_id=? FOR UPDATE", scope.org, scope.space).Scan(&space)
}
