package ingest

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"regexp"

	"github.com/SigNoz/signoz/pkg/errors"
)

var deletionCommandID = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,128}$")

func (ep *endpoint) handleTraceDeletion(op string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if op == "gate" {
			if !ep.authorized(r) {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		} else {
			credential := r.Header.Get("X-AIVision-Trace-Deletion-Key")
			if ep.traceDeletionKey == "" || credential == "" || subtle.ConstantTimeCompare([]byte(credential), []byte(ep.traceDeletionKey)) != 1 {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}
		var input traceDeletionInput
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
			writeTraceDeletionError(w, errTraceDeletionInvalid)
			return
		}
		if input.Org == "" {
			input.Org = ep.cfg.OrgID
		}
		if ep.cfg.OrgID != "" && input.Org != ep.cfg.OrgID {
			writeTraceDeletionError(w, errTraceDeletionInvalid)
			return
		}
		if err := validateTraceDeletionInput(op, &input); err != nil {
			writeTraceDeletionError(w, err)
			return
		}
		result, err := ep.traceDeletion.execute(r.Context(), op, input)
		if err != nil {
			if !errors.Is(err, errTraceDeletionBusy) && !errors.Is(err, errTraceNotDeletable) && !errors.Is(err, errTraceDeletionAbsent) && !errors.Is(err, errTraceDeletionInvalid) {
				// Do not log SQL, submitted identifiers, or credentials.
				ep.logger.ErrorContext(r.Context(), "trace deletion control failed", slog.String("operation", op))
			}
			writeTraceDeletionError(w, err)
			return
		}
		_ = json.NewEncoder(w).Encode(result)
	}
}

func validateTraceDeletionInput(op string, input *traceDeletionInput) error {
	optionalAgent := op == "resolve" && input.Agent == "" && input.Org != "" && len(input.Org) <= 255 && input.Space != "" && len(input.Space) <= 255
	if !input.valid() && !optionalAgent {
		return errTraceDeletionInvalid
	}
	if len(input.ActorKey) > 255 {
		return errTraceDeletionInvalid
	}
	switch op {
	case "begin", "commit", "finish", "cancel":
		if !deletionCommandID.MatchString(input.RequestID) {
			return errTraceDeletionInvalid
		}
	case "state":
		if input.RequestID != "" && !deletionCommandID.MatchString(input.RequestID) {
			return errTraceDeletionInvalid
		}
	case "admit", "release":
		if !deletionCommandID.MatchString(input.WriterID) {
			return errTraceDeletionInvalid
		}
	}
	if op == "begin" || op == "resolve" || (op == "gate" && input.TraceIDs != nil) || (op == "admit" && len(input.TraceIDs) > 0) {
		ids, err := canonicalDeletionIDs(input.TraceIDs)
		if err != nil {
			return err
		}
		input.TraceIDs = ids
	}
	return nil
}

func writeTraceDeletionError(w http.ResponseWriter, err error) {
	code, status := "unavailable", http.StatusServiceUnavailable
	switch {
	case errors.Is(err, errTraceDeletionBusy):
		code, status = "source_busy", http.StatusConflict
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, errTraceNotDeletable):
		code, status = "trace_not_deletable", http.StatusConflict
	case errors.Is(err, errTraceDeletionInvalid):
		code, status = "invalid_request", http.StatusBadRequest
	case errors.Is(err, errTraceDeletionAbsent):
		code, status = "request_not_found", http.StatusNotFound
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code})
}
