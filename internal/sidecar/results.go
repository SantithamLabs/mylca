package sidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// ResultStatus classifies responses from GET /internal/v1/turns/{turn_id}/result.
type ResultStatus int

const (
	ResultReady ResultStatus = iota + 1
	ResultPending
	ResultAcknowledged
	ResultNotFound
)

// ResultResponse is the parsed response from GET /internal/v1/turns/{turn_id}/result.
type ResultResponse struct {
	Status ResultStatus
	Result *TurnResult
}

// GetResult fetches and validates a turn result from the recorded Worker generation.
func (c *Client) GetResult(ctx context.Context, spriteName, turnID, expectedMode string) (ResultResponse, error) {
	if !ValidTurnID(turnID) {
		return ResultResponse{}, errors.New("invalid turn_id for result fetch")
	}
	endpoint, err := c.endpoint(spriteName, turnsPath+"/"+url.PathEscape(turnID)+"/result")
	if err != nil {
		return ResultResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return ResultResponse{}, err
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return ResultResponse{}, fmt.Errorf("fetch turn result from worker: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResultBytes+1))
	if err != nil {
		return ResultResponse{}, fmt.Errorf("read turn result response: %w", err)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		res, err := DecodeAndValidateResult(turnID, expectedMode, body)
		if err != nil {
			return ResultResponse{}, fmt.Errorf("invalid turn result from worker: %w", err)
		}
		return ResultResponse{Status: ResultReady, Result: &res}, nil
	case http.StatusAccepted:
		return ResultResponse{Status: ResultPending}, nil
	case http.StatusGone:
		return ResultResponse{Status: ResultAcknowledged}, nil
	case http.StatusNotFound:
		return ResultResponse{Status: ResultNotFound}, nil
	default:
		return ResultResponse{}, fmt.Errorf("worker sidecar result fetch returned HTTP %d", resp.StatusCode)
	}
}

// Acknowledge sends DELETE /internal/v1/turns/{turn_id} after durable commit.
// 204 No Content, 404 Not Found and 410 Gone all confirm the result is cleared.
func (c *Client) Acknowledge(ctx context.Context, spriteName, turnID string) error {
	if !ValidTurnID(turnID) {
		return errors.New("invalid turn_id for acknowledgement")
	}
	endpoint, err := c.endpoint(spriteName, turnsPath+"/"+url.PathEscape(turnID))
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("acknowledge turn on worker: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	switch resp.StatusCode {
	case http.StatusNoContent, http.StatusNotFound, http.StatusGone:
		return nil
	default:
		return fmt.Errorf("worker sidecar acknowledge returned HTTP %d", resp.StatusCode)
	}
}
