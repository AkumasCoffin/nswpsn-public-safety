package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/AkumasCoffin/nswpsn-node/pager-node/internal/queue"
)

// A batch and a single page must be judged the same way: a 404 is a backend
// mid-deploy, so the pages stay queued; a 401 is final.
func TestSenderStatusHandling(t *testing.T) {
	item := queue.Item{ContentType: "application/json", Body: []byte(`{"address":"1"}`)}
	for _, tc := range []struct {
		status int
		want   queue.SendResult
	}{
		{http.StatusNotFound, queue.SendRetry},
		{http.StatusTooManyRequests, queue.SendRetry},
		{http.StatusServiceUnavailable, queue.SendRetry},
		{http.StatusUnauthorized, queue.SendDrop},
		{http.StatusForbidden, queue.SendDrop},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sent, err := time.Parse(time.RFC3339, r.Header.Get("X-Node-Time"))
			if err != nil || time.Since(sent).Abs() > time.Minute {
				t.Errorf("X-Node-Time = %q", r.Header.Get("X-Node-Time"))
			}
			w.WriteHeader(tc.status)
		}))
		s := &sender{url: srv.URL, httpClient: srv.Client()}
		for _, items := range [][]queue.Item{{item}, {item, item, item}} {
			got := s.sendBatch(items)
			if len(got) != len(items) {
				t.Fatalf("%d: %d results for %d items", tc.status, len(got), len(items))
			}
			for _, r := range got {
				if r != tc.want {
					t.Errorf("status %d, %d item(s): got %v, want %v", tc.status, len(items), r, tc.want)
				}
			}
		}
		srv.Close()
	}
}
