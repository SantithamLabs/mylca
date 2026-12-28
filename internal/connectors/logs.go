package connectors

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// ActionsLog is the only exception to the gateway's redirect rejection.
// Accept an inline response or one short-lived signed download. Never forward
// gateway headers, follow another redirect, or expose the URL in an error.
func (g Gateway) ActionsLog(ctx context.Context, endpoint string) ([]byte, error) {
	unavailable := errors.New("Actions log unavailable")
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil || !internalURL(req.URL) || !strings.HasSuffix(req.URL.Path, "/logs") || !strings.Contains(req.URL.Path, "/actions/jobs/") {
		return nil, unavailable
	}
	transport := g.Transport
	if transport == nil {
		transport = direct
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return nil, unavailable
	}
	if resp.StatusCode == http.StatusFound {
		resp.Body.Close()
		location, err := resp.Location()
		if err != nil || location.Scheme != "https" || location.User != nil || location.Port() != "" ||
			!(strings.HasSuffix(location.Hostname(), ".blob.core.windows.net") || strings.HasSuffix(location.Hostname(), ".actions.githubusercontent.com")) {
			return nil, unavailable
		}
		download, err := http.NewRequestWithContext(ctx, "GET", location.String(), nil)
		if err != nil {
			return nil, unavailable
		}
		resp, err = transport.RoundTrip(download)
		if err != nil {
			return nil, unavailable
		}
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, unavailable
	}
	const limit = 16 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) > limit {
		return nil, unavailable
	}
	return data, nil
}
