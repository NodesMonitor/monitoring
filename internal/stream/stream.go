// Package stream reauthorizes each WebSocket frame against the current session.
package stream

import (
	"context"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func Serve[S, F any](w http.ResponseWriter, r *http.Request, authorize func(context.Context) (S, error), read func(context.Context, S) (F, error)) {
	serve(w, r, authorize, read, 5*time.Second)
}

func serve[S, F any](w http.ResponseWriter, r *http.Request, authorize func(context.Context) (S, error), read func(context.Context, S) (F, error), interval time.Duration) {
	scope, err := authorize(r.Context())
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := conn.CloseRead(r.Context())
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		s, err := read(ctx, scope)
		if err != nil {
			return
		}
		write, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = wsjson.Write(write, conn, s)
		cancel()
		if err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		scope, err = authorize(ctx)
		if err != nil {
			return
		}
	}
}
