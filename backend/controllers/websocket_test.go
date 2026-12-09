package controllers

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/sessions"
	"github.com/gorilla/websocket"
)

func TestAuthenticatedWebSocketHandler_Race(t *testing.T) {
	store := sessions.NewCookieStore([]byte("test-secret"))
	handler := AuthenticatedWebSocketHandler(store)

	var wg sync.WaitGroup
	const numConns = 20

	for i := 0; i < numConns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			req := httptest.NewRequest("GET", "/ws", nil)
			req.Header.Set("Origin", "http://localhost")

			w := httptest.NewRecorder()

			session, _ := store.Get(req, "session-name")
			session.Values["user"] = map[string]interface{}{
				"email":             "test@example.com",
				"id":                "123",
				"uuid":              "test-uuid",
				"encryption_secret": "secret",
			}
			session.Save(req, w)

			handler.ServeHTTP(w, req)

			if w.Code == http.StatusSwitchingProtocols {
				hijacker, ok := w.Result().Body.(interface {
					Hijack() (interface{}, *bufio.Reader, error)
				})
				if ok {
					conn, _, _ := hijacker.Hijack()
					if wsConn, ok := conn.(*websocket.Conn); ok {
						time.Sleep(10 * time.Millisecond)
						wsConn.Close()
					}
				}
			}
		}()
	}

	wg.Wait()

	clientsMu.RLock()
	count := len(clients)
	clientsMu.RUnlock()

	if count != 0 {
		t.Errorf("expected 0 clients after close, got %d", count)
	}
}

func TestJobStatusManager_Race(t *testing.T) {
	store := sessions.NewCookieStore([]byte("test-secret"))
	handler := AuthenticatedWebSocketHandler(store)

	var wg sync.WaitGroup
	const numConns = 10

	for i := 0; i < numConns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			req := httptest.NewRequest("GET", "/ws", nil)
			req.Header.Set("Origin", "http://localhost")

			w := httptest.NewRecorder()

			session, _ := store.Get(req, "session-name")
			session.Values["user"] = map[string]interface{}{
				"email":             "test@example.com",
				"id":                "123",
				"uuid":              "test-uuid",
				"encryption_secret": "secret",
			}
			session.Save(req, w)

			handler.ServeHTTP(w, req)
		}()
	}

	go JobStatusManager()

	time.Sleep(50 * time.Millisecond)

	for i := 0; i < 5; i++ {
		BroadcastJobStatus(JobStatus{Job: "test", Status: "running"})
		time.Sleep(10 * time.Millisecond)
	}

	wg.Wait()
	time.Sleep(50 * time.Millisecond)
}

func TestBroadcastJobStatus_NoRace(t *testing.T) {
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			BroadcastJobStatus(JobStatus{Job: "test", Status: "done"})
		}()
	}

	wg.Wait()
}
