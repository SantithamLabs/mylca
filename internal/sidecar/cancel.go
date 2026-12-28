package sidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// CancelStatus classifies responses from POST /internal/v1/turns/{turn_id}/cancel.
type CancelStatus int

const (
	CancelAccepted CancelStatus = iota + 1
	CancelCompleted
	CancelAcknowledged
	CancelNotFound
)

// CancelResponse is the parsed response from POST /internal/v1/turns/{turn_id}/cancel.
type CancelResponse struct {
	Status CancelStatus
	Result *TurnResult
}

// Cancel requests cancellation of an active turn on its recorded Worker sidecar.
func (c *Client) Cancel(ctx context.Context, spriteName, turnID, expectedMode string) (CancelResponse, error) {
	if !ValidTurnID(turnID) {
		return CancelResponse{}, errors.New("invalid turn_id for cancellation")
	}
	endpoint, err := c.endpoint(spriteName, turnsPath+"/"+url.PathEscape(turnID)+"/cancel")
	if err != nil {
		return CancelResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, http.NoBody)
	if err != nil {
		return CancelResponse{}, err
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return CancelResponse{}, fmt.Errorf("cancel turn on worker: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResultBytes+1))
	if err != nil {
		return CancelResponse{}, fmt.Errorf("read cancel response: %w", err)
	}

	switch resp.StatusCode {
	case http.StatusAccepted:
		return CancelResponse{Status: CancelAccepted}, nil
	case http.StatusOK:
		res, err := DecodeAndValidateResult(turnID, expectedMode, body)
		if err != nil {
			return CancelResponse{}, fmt.Errorf("invalid result returned on cancel: %w", err)
		}
		return CancelResponse{Status: CancelCompleted, Result: &res}, nil
	case http.StatusGone:
		return CancelResponse{Status: CancelAcknowledged}, nil
	case http.StatusNotFound:
		return CancelResponse{Status: CancelNotFound}, nil
	default:
		return CancelResponse{}, fmt.Errorf("worker sidecar cancel returned HTTP %d", resp.StatusCode)
	}
}
