package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"ai-unified-backend/internal/assets"
	"ai-unified-backend/internal/store"
)

func NewMux(st *store.Store, mcpHandler http.Handler) http.Handler {
	mux := http.NewServeMux()

	// Ortak MCP Streamable HTTP Uç Noktası (/mcp)
	mux.Handle("/mcp", mcpHandler)

	// Sağlık Kontrolü
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"service": "ai-unified-backend",
			"dbPath":  st.DBPath(),
		})
	})

	// Web Kontrol Paneli (/)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(assets.WebPanelHTML))
	})

	// MCP-UI ham HTML önizlemesi (/mcp-preview)
	mux.HandleFunc("GET /mcp-preview", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(assets.McpAppHTML))
	})

	// Ortak Snapshot
	mux.HandleFunc("GET /api/snapshot", func(w http.ResponseWriter, r *http.Request) {
		tab := r.URL.Query().Get("tab")
		snap, err := st.GetSnapshot(tab)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, snap)
	})

	// Görev REST Uç Noktaları
	mux.HandleFunc("GET /api/tasks", func(w http.ResponseWriter, r *http.Request) {
		items, err := st.ListTasks(r.URL.Query().Get("status"))
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, items)
	})

	mux.HandleFunc("POST /api/tasks", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Title       string `json:"title"`
			Description string `json:"description"`
			Priority    string `json:"priority"`
			Tag         string `json:"tag"`
			Status      string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		created, err := st.CreateTask("Web Paneli", body.Title, body.Description, body.Priority, body.Tag, body.Status)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusCreated, created)
	})

	mux.HandleFunc("POST /api/tasks/{id}/toggle", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		updated, err := st.CycleTaskStatus("Web Paneli", id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if updated == nil {
			writeErr(w, http.StatusNotFound, fmt.Errorf("görev bulunamadı"))
			return
		}
		writeJSON(w, http.StatusOK, updated)
	})

	mux.HandleFunc("DELETE /api/tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		ok, err := st.DeleteTask("Web Paneli", id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"deleted": ok})
	})

	// Not REST Uç Noktaları
	mux.HandleFunc("GET /api/notes", func(w http.ResponseWriter, r *http.Request) {
		notes, err := st.ListNotes(r.URL.Query().Get("q"))
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, notes)
	})

	mux.HandleFunc("POST /api/notes", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ID       string `json:"id"`
			Title    string `json:"title"`
			Content  string `json:"content"`
			Category string `json:"category"`
			Pinned   bool   `json:"pinned"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		saved, err := st.SaveNote("Web Paneli", body.ID, body.Title, body.Content, body.Category, body.Pinned)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusCreated, saved)
	})

	mux.HandleFunc("DELETE /api/notes/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		ok, err := st.DeleteNote("Web Paneli", id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"deleted": ok})
	})

	// Eş süreçten gelen SSE bildirim tetikleyicisi
	mux.HandleFunc("POST /api/notify", func(w http.ResponseWriter, r *http.Request) {
		st.NotifySubscribers("MCP Güncellemesi")
		w.WriteHeader(http.StatusNoContent)
	})

	// Canlı Server-Sent Events (SSE) yayını
	mux.HandleFunc("GET /api/events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "SSE desteklenmiyor", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		ch := st.Subscribe()
		defer st.Unsubscribe(ch)

		_, _ = fmt.Fprintf(w, "data: connected\n\n")
		flusher.Flush()

		ticker := time.NewTicker(25 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-r.Context().Done():
				return
			case msg := <-ch:
				clean := strings.ReplaceAll(msg, "\n", " ")
				_, _ = fmt.Fprintf(w, "data: %s\n\n", clean)
				flusher.Flush()
			case <-ticker.C:
				_, _ = fmt.Fprintf(w, ": ping\n\n")
				flusher.Flush()
			}
		}
	})

	return corsMiddleware(mux)
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Accept, mcp-session-id, mcp-protocol-version")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
