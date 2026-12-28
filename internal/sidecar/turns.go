package sidecar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/dkh/mylca/internal/github"
)

const (
	maxResultBytes  = 4096
	maxMessageBytes = 512

	ResultStatusCompleted = "COMPLETED"
	ResultStatusFailed    = "FAILED"
	ResultStatusTimedOut  = "TIMED_OUT"
	ResultStatusCancelled = "CANCELLED"
)

var (
	turnIDPattern    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	modelPattern     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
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

// ValidTurnID reports whether id matches the Worker sidecar's turn_id syntax.
func ValidTurnID(id string) bool {
	return turnIDPattern.MatchString(id)
}

// DispatchRequest is the credential-free turn payload sent to POST /internal/v1/turns.
type DispatchRequest struct {
	TurnID     string       `json:"turn_id"`
	Mode       string       `json:"mode"`
	Model      string       `json:"model"`
	Event      github.Event `json:"event"`
	DeadlineAt time.Time    `json:"deadline_at"`
}

// TurnResult matches the Worker sidecar's validated compact outcome schema.
type TurnResult struct {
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

// DispatchStatus classifies non-error responses from POST /internal/v1/turns.
type DispatchStatus int

const (
	DispatchAccepted DispatchStatus = iota + 1
	DispatchCompleted
	DispatchAcknowledged
	DispatchConflict
)

// DispatchOutcome holds the parsed response from POST /internal/v1/turns.
type DispatchOutcome struct {
	Status DispatchStatus
	Result *TurnResult
}

// Dispatch sends a turn to the Worker's private sidecar over .sprite.internal.
//   - 202 Accepted -> DispatchAccepted
//   - 200 OK -> DispatchCompleted (with validated TurnResult)
//   - 410 Gone -> DispatchAcknowledged
//   - 409 Conflict -> DispatchConflict
//   - transport/timeout/5xx/malformed -> error (ambiguous send)
func (c *Client) Dispatch(ctx context.Context, spriteName string, reqPayload DispatchRequest) (DispatchOutcome, error) {
	if !ValidTurnID(reqPayload.TurnID) {
		return DispatchOutcome{}, errors.New("invalid turn_id for dispatch")
	}
	if reqPayload.DeadlineAt.IsZero() {
		return DispatchOutcome{}, errors.New("dispatch requires deadline_at")
	}
	reqPayload.DeadlineAt = reqPayload.DeadlineAt.UTC()
	if len(reqPayload.Event.ReviewCommentIDs) == 0 {
		reqPayload.Event.ReviewCommentIDs = nil
	}

	raw, err := json.Marshal(reqPayload)
	if err != nil {
		return DispatchOutcome{}, fmt.Errorf("encode dispatch payload: %w", err)
	}
	endpoint, err := c.endpoint(spriteName, turnsPath)
	if err != nil {
		return DispatchOutcome{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return DispatchOutcome{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return DispatchOutcome{}, fmt.Errorf("dispatch turn to worker: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResultBytes+1))
	if err != nil {
		return DispatchOutcome{}, fmt.Errorf("read dispatch response: %w", err)
	}

	switch resp.StatusCode {
	case http.StatusAccepted:
		return DispatchOutcome{Status: DispatchAccepted}, nil
	case http.StatusOK:
		res, err := DecodeAndValidateResult(reqPayload.TurnID, reqPayload.Mode, body)
		if err != nil {
			return DispatchOutcome{}, fmt.Errorf("invalid result returned on dispatch: %w", err)
		}
		return DispatchOutcome{Status: DispatchCompleted, Result: &res}, nil
	case http.StatusGone:
		return DispatchOutcome{Status: DispatchAcknowledged}, nil
	case http.StatusConflict:
		return DispatchOutcome{Status: DispatchConflict}, nil
	default:
		return DispatchOutcome{}, fmt.Errorf("worker sidecar dispatch returned HTTP %d", resp.StatusCode)
	}
}

// DecodeAndValidateResult parses and validates a compact Worker turn result.
func DecodeAndValidateResult(expectedTurnID, expectedMode string, raw []byte) (TurnResult, error) {
	if len(raw) == 0 || len(raw) > maxResultBytes {
		return TurnResult{}, errors.New("turn result missing or exceeds size limit")
	}
	var res TurnResult
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&res); err != nil {
		return TurnResult{}, errors.New("malformed turn result JSON or disallowed field")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return TurnResult{}, errors.New("trailing data in turn result JSON")
	}
	if err := ValidateTurnResult(expectedTurnID, expectedMode, res); err != nil {
		return TurnResult{}, err
	}
	return res, nil
}

// ValidateTurnResult enforces the E04-06 mode-specific outcome invariants.
func ValidateTurnResult(expectedTurnID, expectedMode string, res TurnResult) error {
	if res.TurnID != expectedTurnID {
		return errors.New("result turn_id mismatch")
	}
	if res.Mode != expectedMode {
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
	case ResultStatusFailed, ResultStatusTimedOut, ResultStatusCancelled:
		if err := validateCompactText("error", res.Error, true); err != nil {
			return err
		}
		if res.Outcome != "" || res.PushedSHA != "" || res.ReviewID != 0 || res.CommentID != 0 || res.Reason != "" {
			return errors.New("failed turn result cannot include completion fields")
		}
		return nil
	case ResultStatusCompleted:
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
