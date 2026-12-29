package mcpserver

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"

	"ai-unified-backend/internal/assets"
	"ai-unified-backend/internal/store"
)

const (
	DashboardURI     = "ui://ai-hub/dashboard.html"
	ResourceMimeType = "text/html;profile=mcp-app"
)

type Server struct {
	store *store.Store
	outMu sync.Mutex
}

func New(st *store.Store) *Server {
	return &Server{store: st}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func hasID(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// ServeHTTP Streamable HTTP (/mcp) protokolünü uygular.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet || r.Method == http.MethodDelete {
		// Stateless Streamable HTTP spesifikasyonu: bağımsız SSE akışı gerekmediğinde 405 döner.
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		http.Error(w, "boş istek gövdesi", http.StatusBadRequest)
		return
	}

	if trimmed[0] == '[' {
		var batch []rpcRequest
		if err := json.Unmarshal(trimmed, &batch); err != nil {
			writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "Geçersiz JSON"}})
			return
		}
		responses := make([]rpcResponse, 0, len(batch))
		for _, req := range batch {
			if resp := s.dispatch(req); resp != nil {
				responses = append(responses, *resp)
			}
		}
		if len(responses) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(responses)
		return
	}

	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{Code: -32700, Message: "Geçersiz JSON"}})
		return
	}
	resp := s.dispatch(req)
	if resp == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeRPC(w, *resp)
}

func writeRPC(w http.ResponseWriter, resp rpcResponse) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

// ServeStdio yerel MCP istemcileri (Antigravity / Claude / Cursor) için Stdio aktarımını çalıştırır.
func (s *Server) ServeStdio(in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		resp := s.dispatch(req)
		if resp == nil {
			continue
		}
		encoded, err := json.Marshal(resp)
		if err != nil {
			continue
		}
		s.outMu.Lock()
		_, _ = out.Write(encoded)
		_, _ = out.Write([]byte("\n"))
		s.outMu.Unlock()
	}
	return scanner.Err()
}

func (s *Server) dispatch(req rpcRequest) *rpcResponse {
	if !hasID(req.ID) {
		// Bildirim (ör. notifications/initialized) -> yanıt dönülmez
		return nil
	}

	res, rpcErr := s.handleMethod(req.Method, req.Params)
	if rpcErr != nil {
		return &rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   rpcErr,
		}
	}
	return &rpcResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result:  res,
	}
}

func (s *Server) handleMethod(method string, rawParams json.RawMessage) (any, *rpcError) {
	switch method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(rawParams, &p)
		proto := "2025-03-26"
		if p.ProtocolVersion == "2024-11-05" || p.ProtocolVersion == "2025-03-26" || p.ProtocolVersion == "2025-06-18" {
			proto = p.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": proto,
			"capabilities": map[string]any{
				"tools":     map[string]any{"listChanged": false},
				"resources": map[string]any{"subscribe": false, "listChanged": false},
				"prompts":   map[string]any{"listChanged": false},
			},
			"serverInfo": map[string]any{
				"name":    "ai-mcp-ui",
				"version": "2.0.0",
			},
		}, nil

	case "ping":
		return map[string]any{}, nil

	case "tools/list":
		return map[string]any{
			"tools": s.toolDefinitions(),
		}, nil

	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(rawParams, &p); err != nil {
			return nil, &rpcError{Code: -32602, Message: "Geçersiz araç parametreleri"}
		}
		return s.callTool(p.Name, p.Arguments)

	case "resources/list":
		return map[string]any{
			"resources": []map[string]any{
				{
					"uri":         DashboardURI,
					"name":        "AI Kontrol Merkezi (Go Ortak Backend)",
					"description": "Web Kontrol Paneli ile canlı senkronize çalışan MCP-UI arayüzü",
					"mimeType":    ResourceMimeType,
					"_meta": map[string]any{
						"ui": map[string]any{"prefersBorder": false},
					},
				},
			},
		}, nil

	case "resources/read":
		var p struct {
			URI string `json:"uri"`
		}
		_ = json.Unmarshal(rawParams, &p)
		if p.URI != DashboardURI {
			return nil, &rpcError{Code: -32602, Message: "Kaynak bulunamadı: " + p.URI}
		}
		htmlContent := assets.McpAppHTML
		if override := os.Getenv("AI_HUB_APP_HTML"); override != "" {
			if b, err := os.ReadFile(override); err == nil {
				htmlContent = string(b)
			}
		}
		return map[string]any{
			"contents": []map[string]any{
				{
					"uri":      DashboardURI,
					"mimeType": ResourceMimeType,
					"text":     htmlContent,
					"_meta": map[string]any{
						"ui": map[string]any{"prefersBorder": false},
					},
				},
			},
		}, nil

	case "prompts/list":
		return map[string]any{
			"prompts": []map[string]any{
				{
					"name":        "gunluk-is-plani",
					"title":       "Günlük İş Planı ve Kontrol Paneli",
					"description": "Ortak veritabanındaki görevleri ve notları inceleyerek günlük plan çıkarır ve MCP-UI panelini açar.",
					"arguments": []map[string]any{
						{"name": "odakAlani", "description": "Bugün odaklanmak istediğiniz konu", "required": false},
					},
				},
				{
					"name":        "veri-analiz-ve-grafik",
					"title":       "Veri Analizi ve Etkileşimli Grafik",
					"description": "Sayısal veriyi analiz eder ve hem sohbet içinde hem web panelinde görünecek etkileşimli grafik çizer.",
					"arguments": []map[string]any{
						{"name": "konu", "description": "Analiz edilecek veri başlığı", "required": true},
					},
				},
			},
		}, nil

	case "prompts/get":
		var p struct {
			Name      string            `json:"name"`
			Arguments map[string]string `json:"arguments"`
		}
		_ = json.Unmarshal(rawParams, &p)
		if p.Name == "gunluk-is-plani" {
			focus := strings.TrimSpace(p.Arguments["odakAlani"])
			focusNote := ""
			if focus != "" {
				focusNote = fmt.Sprintf(` ("%s" odağını dikkate al)`, focus)
			}
			return map[string]any{
				"messages": []map[string]any{
					{
						"role": "user",
						"content": map[string]any{
							"type": "text",
							"text": fmt.Sprintf("Lütfen manage_tasks ve manage_notes araçlarıyla ortak backend üzerindeki görevlerimi ve notlarımı incele%s. Öncelik sırasına göre eylem planı çıkar ve open_ai_dashboard aracını çağırarak kontrol panelini aç.", focusNote),
						},
					},
				},
			}, nil
		}
		if p.Name == "veri-analiz-ve-grafik" {
			konu := p.Arguments["konu"]
			return map[string]any{
				"messages": []map[string]any{
					{
						"role": "user",
						"content": map[string]any{
							"type": "text",
							"text": fmt.Sprintf("Şu veriyi analiz et: %s. Önce analyze_dataset aracıyla istatistikleri hesapla, ardından render_data_chart aracını çağırarak etkileşimli grafiğini çiz.", konu),
						},
					},
				},
			}, nil
		}
		return nil, &rpcError{Code: -32602, Message: "Prompt bulunamadı"}

	default:
		return nil, &rpcError{Code: -32601, Message: "Metot bulunamadı: " + method}
	}
}

func (s *Server) toolDefinitions() []map[string]any {
	appOnlyMeta := map[string]any{
		"ui": map[string]any{
			"resourceUri": DashboardURI,
			"visibility":  []string{"app"},
		},
		"ui/resourceUri": DashboardURI,
	}

	return []map[string]any{
		{
			"name":        "manage_tasks",
			"title":       "Ortak Görevleri Yönet",
			"description": "Web Kontrol Paneli ile ortak kullanılan görev havuzunda listeleme, ekleme, güncelleme veya silme yapar.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action":      map[string]any{"type": "string", "enum": []string{"list", "create", "update", "delete"}, "description": "İşlem türü"},
					"id":          map[string]any{"type": "string", "description": "Görev kimliği (update/delete için)"},
					"title":       map[string]any{"type": "string", "description": "Görev başlığı (create/update için)"},
					"description": map[string]any{"type": "string", "description": "Görev açıklaması"},
					"status":      map[string]any{"type": "string", "enum": []string{"todo", "in_progress", "done"}},
					"priority":    map[string]any{"type": "string", "enum": []string{"low", "medium", "high"}},
					"tag":         map[string]any{"type": "string", "description": "Etiket"},
				},
				"required": []string{"action"},
			},
		},
		{
			"name":        "manage_notes",
			"title":       "Ortak AI Bellek Notlarını Yönet",
			"description": "Web Kontrol Paneli ile ortak kullanılan bellek notlarını listeler, arar, kaydeder veya siler.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action":   map[string]any{"type": "string", "enum": []string{"list", "search", "save", "delete"}},
					"id":       map[string]any{"type": "string"},
					"query":    map[string]any{"type": "string"},
					"title":    map[string]any{"type": "string"},
					"content":  map[string]any{"type": "string"},
					"category": map[string]any{"type": "string"},
					"pinned":   map[string]any{"type": "boolean"},
				},
				"required": []string{"action"},
			},
		},
		{
			"name":        "get_system_metrics",
			"title":       "Go Ortak Backend Sistem Durumu",
			"description": "Çalışan Go ortak backend sunucusunun CPU, bellek ve çalışma süresi telemetrisini döndürür.",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
		{
			"name":        "analyze_dataset",
			"title":       "Sayısal Veri Setini Analiz Et",
			"description": "Sayı dizisi üzerinde toplam, ortalama, medyan, standart sapma, min/maks ve trend analizi yapar.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"datasetName": map[string]any{"type": "string"},
					"values":      map[string]any{"type": "array", "items": map[string]any{"type": "number"}},
				},
				"required": []string{"values"},
			},
		},
		{
			"name":        "open_ai_dashboard",
			"title":       "AI Kontrol Paneli",
			"description": "Go Ortak Backend ile canlı bağlı etkileşimli MCP-UI kontrol panelini sohbette veya yan panelde açar.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"tab": map[string]any{"type": "string", "enum": []string{"overview", "tasks", "notes", "charts"}},
				},
			},
			"_meta": map[string]any{
				"ui": map[string]any{
					"resourceUri": DashboardURI,
					"visibility":  []string{"model", "app"},
				},
				"ui/resourceUri": DashboardURI,
				"com.google.antigravity/ui": map[string]any{
					"entrypoints": []map[string]any{
						{"type": "aux_pane", "title": "AI Kontrol Paneli"},
						{"type": "global", "title": "AI Kontrol Paneli"},
					},
				},
			},
		},
		{
			"name":        "render_data_chart",
			"title":       "Etkileşimli Grafik Çiz",
			"description": "Verilen seriyi sohbette etkileşimli sütun, çizgi veya halka grafiği olarak görselleştirir ve ortak web paneline kaydeder.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"title":     map[string]any{"type": "string"},
					"chartType": map[string]any{"type": "string", "enum": []string{"bar", "line", "donut"}},
					"unit":      map[string]any{"type": "string"},
					"summary":   map[string]any{"type": "string"},
					"series": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"label": map[string]any{"type": "string"},
								"value": map[string]any{"type": "number"},
								"color": map[string]any{"type": "string"},
							},
							"required": []string{"label", "value"},
						},
					},
				},
				"required": []string{"title", "series"},
			},
			"_meta": map[string]any{
				"ui": map[string]any{
					"resourceUri": DashboardURI,
					"visibility":  []string{"model", "app"},
				},
				"ui/resourceUri": DashboardURI,
			},
		},
		{
			"name":        "app_refresh_state",
			"description": "Arayüz verilerini ortak backend'den yeniler",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"activeTab": map[string]any{"type": "string"}},
			},
			"_meta": appOnlyMeta,
		},
		{
			"name":        "app_create_task",
			"description": "MCP-UI üzerinden ortak backend'e görev ekler",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"title":       map[string]any{"type": "string"},
					"description": map[string]any{"type": "string"},
					"priority":    map[string]any{"type": "string"},
					"tag":         map[string]any{"type": "string"},
					"activeTab":   map[string]any{"type": "string"},
				},
				"required": []string{"title"},
			},
			"_meta": appOnlyMeta,
		},
		{
			"name":        "app_toggle_task",
			"description": "MCP-UI üzerinden görev durumunu değiştirir",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id":        map[string]any{"type": "string"},
					"activeTab": map[string]any{"type": "string"},
				},
				"required": []string{"id"},
			},
			"_meta": appOnlyMeta,
		},
		{
			"name":        "app_delete_task",
			"description": "MCP-UI üzerinden görev siler",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id":        map[string]any{"type": "string"},
					"activeTab": map[string]any{"type": "string"},
				},
				"required": []string{"id"},
			},
			"_meta": appOnlyMeta,
		},
		{
			"name":        "app_save_note",
			"description": "MCP-UI üzerinden ortak backend'e not kaydeder",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"title":     map[string]any{"type": "string"},
					"content":   map[string]any{"type": "string"},
					"category":  map[string]any{"type": "string"},
					"activeTab": map[string]any{"type": "string"},
				},
				"required": []string{"title", "content"},
			},
			"_meta": appOnlyMeta,
		},
		{
			"name":        "app_delete_note",
			"description": "MCP-UI üzerinden not siler",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id":        map[string]any{"type": "string"},
					"activeTab": map[string]any{"type": "string"},
				},
				"required": []string{"id"},
			},
			"_meta": appOnlyMeta,
		},
	}
}

func textResult(msg string, isErr bool) map[string]any {
	res := map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": msg},
		},
	}
	if isErr {
		res["isError"] = true
	}
	return res
}

func (s *Server) callTool(name string, rawArgs json.RawMessage) (any, *rpcError) {
	switch name {
	case "manage_tasks":
		var a struct {
			Action      string `json:"action"`
			ID          string `json:"id"`
			Title       string `json:"title"`
			Description string `json:"description"`
			Status      string `json:"status"`
			Priority    string `json:"priority"`
			Tag         string `json:"tag"`
		}
		_ = json.Unmarshal(rawArgs, &a)

		switch a.Action {
		case "list":
			items, err := s.store.ListTasks(a.Status)
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			b, _ := json.MarshalIndent(map[string]any{"count": len(items), "tasks": items}, "", "  ")
			return textResult(string(b), false), nil

		case "create":
			created, err := s.store.CreateTask("AI Asistan (MCP)", a.Title, a.Description, a.Priority, a.Tag, a.Status)
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			return textResult(fmt.Sprintf("Ortak backend'de görev oluşturuldu [%s]: %s (%s)", created.ID, created.Title, created.Status), false), nil

		case "update":
			if a.ID == "" {
				return textResult("Güncelleme için 'id' zorunludur.", true), nil
			}
			updated, err := s.store.UpdateTask("AI Asistan (MCP)", a.ID, map[string]string{
				"title":       a.Title,
				"description": a.Description,
				"status":      a.Status,
				"priority":    a.Priority,
				"tag":         a.Tag,
			})
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			if updated == nil {
				return textResult("Görev bulunamadı: "+a.ID, true), nil
			}
			return textResult(fmt.Sprintf("Görev güncellendi [%s]: %s -> %s", updated.ID, updated.Title, updated.Status), false), nil

		case "delete":
			ok, err := s.store.DeleteTask("AI Asistan (MCP)", a.ID)
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			if !ok {
				return textResult("Görev bulunamadı: "+a.ID, true), nil
			}
			return textResult("Görev silindi: "+a.ID, false), nil

		default:
			return textResult("Geçersiz action değeri", true), nil
		}

	case "manage_notes":
		var a struct {
			Action   string `json:"action"`
			ID       string `json:"id"`
			Query    string `json:"query"`
			Title    string `json:"title"`
			Content  string `json:"content"`
			Category string `json:"category"`
			Pinned   bool   `json:"pinned"`
		}
		_ = json.Unmarshal(rawArgs, &a)

		switch a.Action {
		case "list", "search":
			q := ""
			if a.Action == "search" {
				q = a.Query
			}
			notes, err := s.store.ListNotes(q)
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			b, _ := json.MarshalIndent(map[string]any{"count": len(notes), "notes": notes}, "", "  ")
			return textResult(string(b), false), nil

		case "save":
			saved, err := s.store.SaveNote("AI Asistan (MCP)", a.ID, a.Title, a.Content, a.Category, a.Pinned)
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			return textResult(fmt.Sprintf("Not kaydedildi [%s]: %s", saved.ID, saved.Title), false), nil

		case "delete":
			ok, err := s.store.DeleteNote("AI Asistan (MCP)", a.ID)
			if err != nil {
				return textResult(err.Error(), true), nil
			}
			if !ok {
				return textResult("Not bulunamadı: "+a.ID, true), nil
			}
			return textResult("Not silindi: "+a.ID, false), nil

		default:
			return textResult("Geçersiz action değeri", true), nil
		}

	case "get_system_metrics":
		b, _ := json.MarshalIndent(s.store.GetSystemMetrics(), "", "  ")
		return textResult(string(b), false), nil

	case "analyze_dataset":
		var a struct {
			DatasetName string    `json:"datasetName"`
			Values      []float64 `json:"values"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		if len(a.Values) == 0 {
			return textResult("values dizisi boş olamaz", true), nil
		}
		sum := 0.0
		for _, v := range a.Values {
			sum += v
		}
		cnt := float64(len(a.Values))
		mean := sum / cnt
		sorted := append([]float64(nil), a.Values...)
		sort.Float64s(sorted)
		mid := len(sorted) / 2
		median := sorted[mid]
		if len(sorted)%2 == 0 {
			median = (sorted[mid-1] + sorted[mid]) / 2
		}
		variance := 0.0
		for _, v := range a.Values {
			variance += (v - mean) * (v - mean)
		}
		variance /= cnt
		stdDev := math.Sqrt(variance)
		trend := "sabit"
		if len(a.Values) >= 2 {
			if a.Values[len(a.Values)-1] > a.Values[0] {
				trend = "yükseliş"
			} else if a.Values[len(a.Values)-1] < a.Values[0] {
				trend = "düşüş"
			} else {
				trend = "yatay"
			}
		}
		nameLabel := a.DatasetName
		if nameLabel == "" {
			nameLabel = "Adsız Veri Seti"
		}
		out, _ := json.MarshalIndent(map[string]any{
			"datasetName": nameLabel,
			"count":       len(a.Values),
			"sum":         math.Round(sum*10000) / 10000,
			"mean":        math.Round(mean*10000) / 10000,
			"median":      math.Round(median*10000) / 10000,
			"min":         sorted[0],
			"max":         sorted[len(sorted)-1],
			"stdDev":      math.Round(stdDev*10000) / 10000,
			"trend":       trend,
		}, "", "  ")
		return textResult(string(out), false), nil

	case "open_ai_dashboard":
		var a struct {
			Tab string `json:"tab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		snap, err := s.store.GetSnapshot(a.Tab)
		if err != nil {
			return textResult(err.Error(), true), nil
		}
		summary := fmt.Sprintf("Go Ortak Backend Kontrol Paneli açıldı (%s). Toplam %d görev (%d yapılacak, %d sürüyor, %d tamamlandı) ve %d not mevcut. Web Paneli: http://localhost:8080",
			snap.ActiveTab, snap.Counts.TotalTasks, snap.Counts.Todo, snap.Counts.InProgress, snap.Counts.Done, snap.Counts.TotalNotes)
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": summary}},
			"structuredContent": snap,
		}, nil

	case "render_data_chart":
		var a struct {
			Title     string                   `json:"title"`
			ChartType string                   `json:"chartType"`
			Unit      string                   `json:"unit"`
			Summary   string                   `json:"summary"`
			Series    []store.ChartSeriesPoint `json:"series"`
		}
		if err := json.Unmarshal(rawArgs, &a); err != nil {
			return textResult(err.Error(), true), nil
		}
		saved, err := s.store.SaveChart("AI Asistan (MCP)", a.Title, a.ChartType, a.Unit, a.Summary, a.Series)
		if err != nil {
			return textResult(err.Error(), true), nil
		}
		total := 0.0
		for _, pt := range saved.Series {
			total += pt.Value
		}
		return map[string]any{
			"content": []map[string]any{
				{"type": "text", "text": fmt.Sprintf("%q (%s) grafiği oluşturuldu ve ortak web paneline yansıtıldı (toplam: %g).", saved.Title, saved.ChartType, total)},
			},
			"structuredContent": map[string]any{
				"viewType": "chart",
				"chart":    saved,
			},
		}, nil

	case "app_refresh_state":
		var a struct {
			ActiveTab string `json:"activeTab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		snap, err := s.store.GetSnapshot(a.ActiveTab)
		if err != nil {
			return textResult(err.Error(), true), nil
		}
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": "ok"}},
			"structuredContent": snap,
		}, nil

	case "app_create_task":
		var a struct {
			Title       string `json:"title"`
			Description string `json:"description"`
			Priority    string `json:"priority"`
			Tag         string `json:"tag"`
			ActiveTab   string `json:"activeTab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		if _, err := s.store.CreateTask("MCP-UI Paneli", a.Title, a.Description, a.Priority, a.Tag, "todo"); err != nil {
			return textResult(err.Error(), true), nil
		}
		tab := a.ActiveTab
		if tab == "" {
			tab = "tasks"
		}
		snap, _ := s.store.GetSnapshot(tab)
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": "created"}},
			"structuredContent": snap,
		}, nil

	case "app_toggle_task":
		var a struct {
			ID        string `json:"id"`
			ActiveTab string `json:"activeTab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		_, _ = s.store.CycleTaskStatus("MCP-UI Paneli", a.ID)
		tab := a.ActiveTab
		if tab == "" {
			tab = "tasks"
		}
		snap, _ := s.store.GetSnapshot(tab)
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": "toggled"}},
			"structuredContent": snap,
		}, nil

	case "app_delete_task":
		var a struct {
			ID        string `json:"id"`
			ActiveTab string `json:"activeTab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		_, _ = s.store.DeleteTask("MCP-UI Paneli", a.ID)
		tab := a.ActiveTab
		if tab == "" {
			tab = "tasks"
		}
		snap, _ := s.store.GetSnapshot(tab)
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": "deleted"}},
			"structuredContent": snap,
		}, nil

	case "app_save_note":
		var a struct {
			Title     string `json:"title"`
			Content   string `json:"content"`
			Category  string `json:"category"`
			ActiveTab string `json:"activeTab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		if _, err := s.store.SaveNote("MCP-UI Paneli", "", a.Title, a.Content, a.Category, false); err != nil {
			return textResult(err.Error(), true), nil
		}
		tab := a.ActiveTab
		if tab == "" {
			tab = "notes"
		}
		snap, _ := s.store.GetSnapshot(tab)
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": "saved"}},
			"structuredContent": snap,
		}, nil

	case "app_delete_note":
		var a struct {
			ID        string `json:"id"`
			ActiveTab string `json:"activeTab"`
		}
		_ = json.Unmarshal(rawArgs, &a)
		_, _ = s.store.DeleteNote("MCP-UI Paneli", a.ID)
		tab := a.ActiveTab
		if tab == "" {
			tab = "notes"
		}
		snap, _ := s.store.GetSnapshot(tab)
		return map[string]any{
			"content":           []map[string]any{{"type": "text", "text": "deleted"}},
			"structuredContent": snap,
		}, nil

	default:
		return nil, &rpcError{Code: -32601, Message: "Bilinmeyen araç: " + name}
	}
}
