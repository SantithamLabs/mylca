package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	maxResultBytes  = 4096
	maxMessageBytes = 512

	resultStatusCompleted = "COMPLETED"
	resultStatusFailed    = "FAILED"
	resultStatusTimedOut  = "TIMED_OUT"
	resultStatusCancelled = "CANCELLED"
)

var (
	commitSHAPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)
	secretPatterns   = []*regexp.Regexp{
		regexp.MustCompile(`(?i)\b(bearer|basic)\s+[a-z0-9._~+/=-]{8,}`),
		regexp.MustCompile(`\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{10,}\b`),
		regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{10,}\b`),
		regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{12,}\b`),
		regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{16,}\b`),
		regexp.MustCompile(`-----BEGIN [A-Z ]+PRIVATE KEY-----`),
	}
)

// turnResult is the compact, validated outcome published atomically to
// /workspace/.turns/{turn_id}/result.json and served via GET .../result.
// Credentials, raw tool output, and conversation history are strictly excluded.
type turnResult struct {
	TurnID        string `json:"turn_id"`
	Mode          string `json:"mode"`
	Status        string `json:"status"`
	Outcome       string `json:"outcome,omitempty"`
	PRNumber      int    `json:"pr_number,omitempty"`
	PushedSHA     string `json:"pushed_sha,omitempty"`
	ReviewID      int64  `json:"review_id,omitempty"`
	CommentID     int64  `json:"comment_id,omitempty"`
	SelectedModel string `json:"selected_model,omitempty"`
	CIRepairRan   bool   `json:"ci_repair_ran,omitempty"`
	Reason        string `json:"reason,omitempty"`
	Error         string `json:"error,omitempty"`
}

func validateAndMarshalResult(turn dispatch, raw []byte) ([]byte, error) {
	if len(raw) == 0 || len(raw) > maxResultBytes {
		return nil, errors.New("turn result missing or exceeds size limit")
	}
	var res turnResult
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&res); err != nil {
		return nil, errors.New("malformed turn result JSON or disallowed field")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, errors.New("trailing data in turn result JSON")
	}
	if err := validateTurnResult(turn, res); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	if len(encoded) > maxResultBytes {
		return nil, errors.New("encoded turn result exceeds size limit")
	}
	return encoded, nil
}

func validateTurnResult(turn dispatch, res turnResult) error {
	if res.TurnID != turn.TurnID {
		return errors.New("result turn_id mismatch")
	}
	if res.Mode != turn.Mode {
		return errors.New("result mode mismatch")
	}
	if res.PRNumber < 0 || res.ReviewID < 0 || res.CommentID < 0 {
		return errors.New("negative identifier in turn result")
	}
	if res.SelectedModel != "" {
		if res.Mode == "NOTICE" || !modelPattern.MatchString(res.SelectedModel) {
			return errors.New("invalid selected_model in turn result")
		}
	}
	if res.CIRepairRan && res.Mode != "CODE" {
		return errors.New("ci_repair_ran is valid only for CODE turns")
	}
	if err := validateCompactText("reason", res.Reason, false); err != nil {
		return err
	}

	switch res.Status {
	case resultStatusFailed, resultStatusTimedOut, resultStatusCancelled:
		if err := validateCompactText("error", res.Error, true); err != nil {
			return err
		}
		if res.Outcome != "" || res.PushedSHA != "" || res.ReviewID != 0 || res.CommentID != 0 || res.Reason != "" {
			return errors.New("failed turn result cannot include completion fields")
		}
		return nil

	case resultStatusCompleted:
		if res.Error != "" {
			return errors.New("completed turn result cannot include error")
		}
	default:
		return errors.New("invalid turn result status")
	}

	switch res.Mode {
	case "CODE":
		if res.ReviewID != 0 {
			return errors.New("CODE result cannot include review_id")
		}
		switch res.Outcome {
		case "PUSHED":
			if res.PRNumber <= 0 {
				return errors.New("CODE PUSHED outcome requires pr_number")
			}
			if !commitSHAPattern.MatchString(res.PushedSHA) {
				return errors.New("CODE PUSHED outcome requires 40-char lowercase hex pushed_sha")
			}
		case "SKIPPED":
			if res.CIRepairRan || res.PRNumber <= 0 || res.PushedSHA != "" || res.CommentID != 0 || res.Reason == "" {
				return errors.New("invalid skipped repair")
			}
		case "NO_CHANGES":
			if res.PushedSHA != "" {
				return errors.New("CODE NO_CHANGES outcome cannot include pushed_sha")
			}
		case "BLOCKED":
			if res.PushedSHA != "" {
				return errors.New("CODE BLOCKED outcome cannot include pushed_sha")
			}
			if strings.TrimSpace(res.Reason) == "" {
				return errors.New("CODE BLOCKED outcome requires reason")
			}
		default:
			return errors.New("invalid CODE outcome")
		}

	case "REVIEW":
		if res.PushedSHA != "" || res.CommentID != 0 {
			return errors.New("REVIEW result cannot include pushed_sha or comment_id")
		}
		if res.PRNumber <= 0 {
			return errors.New("REVIEW result requires pr_number")
		}
		switch res.Outcome {
		case "COMMENT", "REQUEST_CHANGES":
		case "SKIPPED":
			if res.ReviewID != 0 {
				return errors.New("REVIEW SKIPPED outcome cannot include review_id")
			}
		default:
			return errors.New("invalid REVIEW outcome")
		}

	case "REPLY":
		if res.PushedSHA != "" || res.ReviewID != 0 {
			return errors.New("REPLY result cannot include pushed_sha or review_id")
		}
		if res.PRNumber <= 0 {
			return errors.New("REPLY result requires pr_number")
		}
		switch res.Outcome {
		case "REPLIED":
		case "SKIPPED":
			if res.CommentID != 0 {
				return errors.New("REPLY SKIPPED outcome cannot include comment_id")
			}
		default:
			return errors.New("invalid REPLY outcome")
		}

	case "NOTICE":
		if res.PushedSHA != "" || res.ReviewID != 0 {
			return errors.New("NOTICE result cannot include pushed_sha or review_id")
		}
		if res.PRNumber <= 0 {
			return errors.New("NOTICE result requires pr_number")
		}
		switch res.Outcome {
		case "NOTIFIED":
		case "SKIPPED":
			if res.CommentID != 0 {
				return errors.New("NOTICE SKIPPED outcome cannot include comment_id")
			}
		default:
			return errors.New("invalid NOTICE outcome")
		}

	default:
		return errors.New("invalid turn mode")
	}
	return nil
}

func validateCompactText(field, value string, required bool) error {
	if value == "" {
		if required {
			return errors.New(field + " is required")
		}
		return nil
	}
	if strings.TrimSpace(value) == "" || len(value) > maxMessageBytes {
		return errors.New(field + " is blank or exceeds size limit")
	}
	for _, r := range value {
		if r == '\n' || r == '\r' || r < 0x20 || r == 0x7f {
			return errors.New(field + " contains control characters")
		}
	}
	for _, pat := range secretPatterns {
		if pat.MatchString(value) {
			return errors.New(field + " contains credential-like content")
		}
	}
	return nil
}

func marshalFailureResult(turn dispatch, status, errMsg string) ([]byte, error) {
	return failedExecution(turn, status, errMsg, turnProgress{})
}

// Only a confirmed prompt or its publication is evidence of an attempt.
// Preparation failures and ambiguous submissions leave the budget alone.
func failedExecution(turn dispatch, status, errMsg string, p turnProgress) ([]byte, error) {
	res := turnResult{
		CIRepairRan: len(turn.Event.CIFailures) > 0 && (p.Phase == phasePromptRunning || p.Phase == phasePublishing),
		TurnID:      turn.TurnID,
		Mode:        turn.Mode,
		Status:      status,
		Error:       errMsg,
	}
	if err := validateTurnResult(turn, res); err != nil {
		return nil, err
	}
	return json.Marshal(res)
}

// getTurnResult serves GET /internal/v1/turns/{turn_id}/result without touching
// external connectors or removing stored results.
//   - 200 OK (application/json): completed result (success or explicit failure)
//   - 202 Accepted: turn is still pending (running, recovering, or termination uncertain)
//   - 410 Gone: turn has already been acknowledged
//   - 404 Not Found: unknown turn ID
func (s *sidecar) getTurnResult(turnID string) acceptOutcome {
	dir := s.turnDir(turnID)

	if _, ackExists, err := readOptionalFile(filepath.Join(dir, ackFileName)); err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read acknowledgement state"}
	} else if ackExists {
		return acceptOutcome{status: http.StatusGone, errMsg: "turn already acknowledged"}
	}

	if resultBytes, resultExists, err := readOptionalFile(filepath.Join(dir, resultFileName)); err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read stored result"}
	} else if resultExists {
		if !json.Valid(resultBytes) {
			return acceptOutcome{status: http.StatusInternalServerError, errMsg: "corrupt stored result"}
		}
		return acceptOutcome{status: http.StatusOK, body: resultBytes}
	}

	s.mu.Lock()
	activeMatch := s.active != nil && s.active.turnID == turnID
	s.mu.Unlock()
	if activeMatch {
		return acceptOutcome{status: http.StatusAccepted}
	}

	if _, dispatchExists, err := readOptionalFile(filepath.Join(dir, dispatchFileName)); err != nil {
		return acceptOutcome{status: http.StatusInternalServerError, errMsg: "cannot read turn state"}
	} else if dispatchExists {
		return acceptOutcome{status: http.StatusAccepted}
	}

	return acceptOutcome{status: http.StatusNotFound, errMsg: "turn not found"}
}

// cleanupTempFiles removes any orphaned .tmp-* files left behind by an
// interrupted atomic write before a crash or restart.
func cleanupTempFiles(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), ".tmp-") {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}
