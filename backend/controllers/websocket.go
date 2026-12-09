package controllers

import (
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"

	"ccsync_backend/utils"

	"github.com/gorilla/sessions"
	"github.com/gorilla/websocket"
)

func getEnv() string {
	env := os.Getenv("ENV")
	if env == "" {
		return "development"
	}
	return env
}

type JobStatus struct {
	Job    string `json:"job"`
	Status string `json:"status"`
}

func checkWebSocketOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")

	if getEnv() != "production" {
		if origin == "" ||
			strings.HasPrefix(origin, "http://localhost") ||
			strings.HasPrefix(origin, "http://127.0.0.1") {
			return true
		}
	}

	if origin == "" {
		utils.Logger.Warn("WebSocket connection rejected: missing Origin header in production")
		return false
	}

	allowedOrigin := os.Getenv("ALLOWED_ORIGIN")
	if allowedOrigin != "" && origin == allowedOrigin {
		return true
	}

	parsedOrigin, err := url.Parse(origin)
	if err != nil {
		utils.Logger.Warnf("WebSocket connection rejected: invalid origin URL: %s", origin)
		return false
	}

	requestHost := r.Host
	if idx := strings.LastIndex(requestHost, ":"); idx != -1 {
		if !strings.HasPrefix(requestHost, "[") || idx > strings.Index(requestHost, "]") {
			requestHost = requestHost[:idx]
		}
	}

	if parsedOrigin.Hostname() == requestHost {
		return true
	}

	utils.Logger.Warnf("WebSocket connection rejected from origin: %s", origin)
	return false
}

var upgrader = websocket.Upgrader{
	CheckOrigin: checkWebSocketOrigin,
}

var (
	clients   = make(map[*websocket.Conn]bool)
	clientsMu sync.RWMutex
	broadcast = make(chan JobStatus)
)

func AuthenticatedWebSocketHandler(store *sessions.CookieStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		session, err := store.Get(r, "session-name")
		if err != nil {
			utils.Logger.Warnf("WebSocket auth failed: could not get session: %v", err)
			http.Error(w, "Authentication required", http.StatusUnauthorized)
			return
		}

		userInfo, ok := session.Values["user"].(map[string]interface{})
		if !ok || userInfo == nil {
			utils.Logger.Warnf("WebSocket auth failed: no user in session")
			http.Error(w, "Authentication required", http.StatusUnauthorized)
			return
		}

		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			utils.Logger.Error("WebSocket Upgrade Error:", err)
			return
		}
		defer ws.Close()

		clientsMu.Lock()
		clients[ws] = true
		clientsMu.Unlock()

		for {
			_, _, err := ws.ReadMessage()
			if err != nil {
				clientsMu.Lock()
				delete(clients, ws)
				clientsMu.Unlock()
				break
			}
		}
	}
}

func BroadcastJobStatus(jobStatus JobStatus) {
	broadcast <- jobStatus
}

func JobStatusManager() {
	for {
		jobStatus := <-broadcast
		clientsMu.RLock()
		for client := range clients {
			clientsMu.RUnlock()
			err := client.WriteJSON(jobStatus)
			if err != nil {
				client.Close()
				clientsMu.Lock()
				delete(clients, client)
				clientsMu.Unlock()
			} else {
				clientsMu.RLock()
			}
		}
		clientsMu.RUnlock()
	}
}
