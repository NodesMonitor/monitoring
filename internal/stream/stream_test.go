package stream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestAuthorization(t *testing.T) {
	for _, allowed := range []int{0, 2} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := 0
			serve(w, r, func(context.Context) (int, error) {
				if n == allowed {
					return 0, errors.New("revoked")
				}
				n++
				return n, nil
			}, func(_ context.Context, scope int) (int, error) {
				if scope == 0 {
					t.Error("read after revocation")
				}
				return scope, nil
			}, time.Millisecond)
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if allowed == 0 {
			if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
				t.Fatal("expected 403 before handshake", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		defer conn.CloseNow()
		var frame int
		for i := 1; i <= allowed; i++ {
			if err := wsjson.Read(ctx, conn, &frame); err != nil || frame != i {
				t.Fatal(frame, err)
			}
		}
		if err := wsjson.Read(ctx, conn, &frame); err == nil || ctx.Err() != nil {
			t.Fatal("connection should close immediately on revocation", err)
		}
	}
}
