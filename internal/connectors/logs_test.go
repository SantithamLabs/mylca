package connectors

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestActionsLogDownload(t *testing.T) {
	for _, host := range []string{"ci.blob.core.windows.net", "other.example"} {
		gateway := Gateway{Transport: transport(func(r *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			if r.URL.Host == "sprite.internal" {
				w.Header().Set("Location", "https://"+host+"/file?sig=temporary")
				w.WriteHeader(302)
			} else {
				if host != "ci.blob.core.windows.net" || r.URL.Host != host || len(r.Header) > 0 {
					t.Fatal("unsafe redirect")
				}
				w.Write([]byte("log"))
			}
			return w.Result(), nil
		})}
		data, err := gateway.ActionsLog(t.Context(), "http://sprite.internal/github/repos/org/name/actions/jobs/1/steps/2/logs")
		if host == "other.example" {
			if err == nil || strings.Contains(err.Error(), "temporary") {
				t.Fatal("unsafe download error")
			}
		} else if err != nil || string(data) != "log" {
			t.Fatal(err)
		}
	}
}
