package store

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

type TaskItem struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Status      string `json:"status"`   // todo | in_progress | done
	Priority    string `json:"priority"` // low | medium | high
	Tag         string `json:"tag"`
	CreatedAt   string `json:"createdAt"`
	UpdatedAt   string `json:"updatedAt"`
}

type NoteItem struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	Content   string `json:"content"`
	Category  string `json:"category"`
	Pinned    bool   `json:"pinned"`
	UpdatedAt string `json:"updatedAt"`
}

type ChartSeriesPoint struct {
	Label string  `json:"label"`
	Value float64 `json:"value"`
	Color string  `json:"color,omitempty"`
}

type ChartSnapshot struct {
	ID        string             `json:"id"`
	Title     string             `json:"title"`
	ChartType string             `json:"chartType"` // bar | line | donut
	Unit      string             `json:"unit,omitempty"`
	Summary   string             `json:"summary,omitempty"`
	Series    []ChartSeriesPoint `json:"series"`
	CreatedAt string             `json:"createdAt"`
}

type ActivityEntry struct {
	ID        int64  `json:"id"`
	Actor     string `json:"actor"` // Web Paneli | AI Asistan (MCP) | MCP-UI Paneli
	Action    string `json:"action"`
	Detail    string `json:"detail"`
	CreatedAt string `json:"createdAt"`
}

type SystemMetrics struct {
	Hostname          string  `json:"hostname"`
	Platform          string  `json:"platform"`
	Arch              string  `json:"arch"`
	NodeVersion       string  `json:"nodeVersion"`
	GoVersion         string  `json:"goVersion"`
	CPUCount          int     `json:"cpuCount"`
	CPUModel          string  `json:"cpuModel"`
	TotalMemoryGb     float64 `json:"totalMemoryGb"`
	FreeMemoryGb      float64 `json:"freeMemoryGb"`
	UsedMemoryPercent float64 `json:"usedMemoryPercent"`
	UptimeMinutes     int     `json:"uptimeMinutes"`
	Timestamp         string  `json:"timestamp"`
}

type Counts struct {
	TotalTasks  int `json:"totalTasks"`
	Todo        int `json:"todo"`
	InProgress  int `json:"inProgress"`
	Done        int `json:"done"`
	TotalNotes  int `json:"totalNotes"`
	TotalCharts int `json:"totalCharts"`
}

type DashboardSnapshot struct {
	ViewType    string          `json:"viewType"`
	ActiveTab   string          `json:"activeTab"`
	Counts      Counts          `json:"counts"`
	Tasks       []TaskItem      `json:"tasks"`
	Notes       []NoteItem      `json:"notes"`
	LatestChart *ChartSnapshot  `json:"latestChart"`
	Charts      []ChartSnapshot `json:"charts"`
	Activities  []ActivityEntry `json:"activities"`
	System      SystemMetrics   `json:"system"`
}

type persistedDB struct {
	NextActivityID int64           `json:"nextActivityId"`
	Tasks          []TaskItem      `json:"tasks"`
	Notes          []NoteItem      `json:"notes"`
	Charts         []ChartSnapshot `json:"charts"`
	Activities     []ActivityEntry `json:"activities"`
}

type Store struct {
	mu          sync.Mutex
	dbPath      string
	lastModTime time.Time
	data        persistedDB
	startedAt   time.Time

	subMu       sync.Mutex
	subscribers map[chan string]struct{}
	peerNotify  func()
}

func shortID(prefix string) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b))
}

func NewStore(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("veri dizini oluşturulamadı: %w", err)
	}

	s := &Store{
		dbPath:      dbPath,
		startedAt:   time.Now(),
		subscribers: make(map[chan string]struct{}),
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.loadOrSeedLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	return nil
}

func (s *Store) DBPath() string {
	return s.dbPath
}

func (s *Store) SetPeerNotifier(fn func()) {
	s.peerNotify = fn
}

func (s *Store) Subscribe() chan string {
	ch := make(chan string, 8)
	s.subMu.Lock()
	s.subscribers[ch] = struct{}{}
	s.subMu.Unlock()
	return ch
}

func (s *Store) Unsubscribe(ch chan string) {
	s.subMu.Lock()
	delete(s.subscribers, ch)
	close(ch)
	s.subMu.Unlock()
}

func (s *Store) NotifySubscribers(reason string) {
	s.mu.Lock()
	_ = s.reloadIfChangedLocked()
	s.mu.Unlock()

	s.subMu.Lock()
	for ch := range s.subscribers {
		select {
		case ch <- reason:
		default:
		}
	}
	s.subMu.Unlock()
}

func (s *Store) loadOrSeedLocked() error {
	info, err := os.Stat(s.dbPath)
	if err == nil {
		raw, readErr := os.ReadFile(s.dbPath)
		if readErr == nil && len(raw) > 0 {
			var parsed persistedDB
			if jsonErr := json.Unmarshal(raw, &parsed); jsonErr == nil {
				if parsed.Tasks == nil {
					parsed.Tasks = []TaskItem{}
				}
				if parsed.Notes == nil {
					parsed.Notes = []NoteItem{}
				}
				if parsed.Charts == nil {
					parsed.Charts = []ChartSnapshot{}
				}
				if parsed.Activities == nil {
					parsed.Activities = []ActivityEntry{}
				}
				s.data = parsed
				s.lastModTime = info.ModTime()
				return nil
			}
		}
	}

	now := time.Now().UTC().Format(time.RFC3339)
	s.data = persistedDB{
		NextActivityID: 2,
		Tasks: []TaskItem{
			{
				ID:          "tsk-go-1",
				Title:       "Web Kontrol Panelinden yeni görev ekle",
				Description: "http://localhost:8080 üzerinden eklediğiniz kayıtları Antigravity anında görür.",
				Status:      "in_progress",
				Priority:    "high",
				Tag:         "Ortak Backend",
				CreatedAt:   now,
				UpdatedAt:   now,
			},
			{
				ID:          "tsk-go-2",
				Title:       "Antigravity sohbetinden görev veya grafik oluştur",
				Description: "Asistanın MCP üzerinden yaptığı işlemler SSE ile web paneline canlı düşer.",
				Status:      "todo",
				Priority:    "medium",
				Tag:         "MCP Senkron",
				CreatedAt:   now,
				UpdatedAt:   now,
			},
			{
				ID:          "tsk-go-3",
				Title:       "Go Tek Çatı (Ortak Backend + MCP-UI) mimarisini ayağa kaldır",
				Description: "Web Paneli, REST API ve Antigravity MCP-UI aynı Go servisinde birleştirildi.",
				Status:      "done",
				Priority:    "high",
				Tag:         "Mimari",
				CreatedAt:   now,
				UpdatedAt:   now,
			},
		},
		Notes: []NoteItem{
			{
				ID:        "nte-go-1",
				Title:     "Tek Çatı (Ortak Backend) Mimarisi",
				Content:   "Web paneliniz (http://localhost:8080) ve Antigravity eklentisi (ai-mcp-ui) aynı Go iş mantığına ve aynı ortak veri deposuna bağlanır.",
				Category:  "Mimari",
				Pinned:    true,
				UpdatedAt: now,
			},
			{
				ID:        "nte-go-2",
				Title:     "Canlı Çift Yönlü Senkronizasyon",
				Content:   "Panelden girdiğiniz veriyi asistan anında görür; asistanın MCP üzerinden tetiklediği işlem de SSE (/api/events) ile panelinize anında yansır.",
				Category:  "Özellik",
				Pinned:    false,
				UpdatedAt: now,
			},
		},
		Charts: []ChartSnapshot{
			{
				ID:        "cht-go-1",
				Title:     "Ortak Backend API & MCP İşlem Hacmi",
				ChartType: "bar",
				Unit:      "işlem",
				Summary:   "Web Paneli ve AI Asistan birleşik veri akışı",
				Series: []ChartSeriesPoint{
					{Label: "Pzt", Value: 32, Color: "#6366f1"},
					{Label: "Sal", Value: 45, Color: "#06b6d4"},
					{Label: "Çar", Value: 39, Color: "#10b981"},
					{Label: "Per", Value: 64, Color: "#f59e0b"},
					{Label: "Cum", Value: 58, Color: "#8b5cf6"},
				},
				CreatedAt: now,
			},
		},
		Activities: []ActivityEntry{
			{
				ID:        1,
				Actor:     "Sistem",
				Action:    "Başlangıç",
				Detail:    "Go Tek Çatı Ortak Backend (REST + SSE + MCP-UI) hazırlandı",
				CreatedAt: now,
			},
		},
	}

	return s.saveAtomicLocked()
}

func (s *Store) reloadIfChangedLocked() error {
	info, err := os.Stat(s.dbPath)
	if err != nil {
		return nil
	}
	if !info.ModTime().After(s.lastModTime) {
		return nil
	}
	raw, err := os.ReadFile(s.dbPath)
	if err != nil || len(raw) == 0 {
		return nil
	}
	var parsed persistedDB
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return err
	}
	s.data = parsed
	s.lastModTime = info.ModTime()
	return nil
}

func (s *Store) saveAtomicLocked() error {
	raw, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.%d.tmp", s.dbPath, os.Getpid())
	if err := os.WriteFile(tmpPath, raw, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.dbPath); err != nil {
		// Windows fallback if destination is briefly held
		_ = os.WriteFile(s.dbPath, raw, 0o644)
		_ = os.Remove(tmpPath)
	}
	if info, statErr := os.Stat(s.dbPath); statErr == nil {
		s.lastModTime = info.ModTime()
	}
	return nil
}

func (s *Store) recordAndSaveLocked(actor, action, detail string) error {
	s.data.NextActivityID++
	entry := ActivityEntry{
		ID:        s.data.NextActivityID,
		Actor:     actor,
		Action:    action,
		Detail:    detail,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}
	s.data.Activities = append([]ActivityEntry{entry}, s.data.Activities...)
	if len(s.data.Activities) > 40 {
		s.data.Activities = s.data.Activities[:40]
	}
	return s.saveAtomicLocked()
}

func (s *Store) broadcastAfterWrite(action string) {
	s.subMu.Lock()
	for ch := range s.subscribers {
		select {
		case ch <- action:
		default:
		}
	}
	s.subMu.Unlock()

	if s.peerNotify != nil {
		go s.peerNotify()
	}
}

func (s *Store) GetSystemMetrics() SystemMetrics {
	host, _ := os.Hostname()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	sysMb := math.Max(float64(mem.Sys)/(1024*1024), 1)
	allocMb := float64(mem.Alloc) / (1024 * 1024)
	usedPct := math.Min(99, math.Max(5, (allocMb/sysMb)*100))

	return SystemMetrics{
		Hostname:          host,
		Platform:          fmt.Sprintf("Go Ortak Backend (%s/%s)", runtime.GOOS, runtime.GOARCH),
		Arch:              runtime.GOARCH,
		NodeVersion:       fmt.Sprintf("%s (Go Unified)", runtime.Version()),
		GoVersion:         runtime.Version(),
		CPUCount:          runtime.NumCPU(),
		CPUModel:          fmt.Sprintf("%s · Go Runtime (%0.1f MB Sys)", runtime.GOARCH, sysMb),
		TotalMemoryGb:     math.Round((sysMb/1024)*100) / 100,
		FreeMemoryGb:      math.Round(((sysMb-allocMb)/1024)*100) / 100,
		UsedMemoryPercent: math.Round(usedPct*10) / 10,
		UptimeMinutes:     int(time.Since(s.startedAt).Minutes()),
		Timestamp:         time.Now().UTC().Format(time.RFC3339),
	}
}

func (s *Store) ListTasks(status string) ([]TaskItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.reloadIfChangedLocked()

	if status == "" {
		out := make([]TaskItem, len(s.data.Tasks))
		copy(out, s.data.Tasks)
		return out, nil
	}
	out := make([]TaskItem, 0)
	for _, t := range s.data.Tasks {
		if t.Status == status {
			out = append(out, t)
		}
	}
	return out, nil
}

func (s *Store) CreateTask(actor, title, description, priority, tag, status string) (TaskItem, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		return TaskItem{}, fmt.Errorf("görev başlığı boş olamaz")
	}
	if status == "" {
		status = "todo"
	}
	if priority == "" {
		priority = "medium"
	}
	tag = strings.TrimSpace(tag)
	if tag == "" {
		tag = "Genel"
	}

	s.mu.Lock()
	_ = s.reloadIfChangedLocked()
	now := time.Now().UTC().Format(time.RFC3339)
	item := TaskItem{
		ID:          shortID("tsk"),
		Title:       title,
		Description: strings.TrimSpace(description),
		Status:      status,
		Priority:    priority,
		Tag:         tag,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	s.data.Tasks = append([]TaskItem{item}, s.data.Tasks...)
	err := s.recordAndSaveLocked(actor, "Görev Eklendi", fmt.Sprintf("[%s] %s", item.ID, item.Title))
	s.mu.Unlock()

	if err != nil {
		return TaskItem{}, err
	}
	s.broadcastAfterWrite(fmt.Sprintf("%s: Görev Eklendi (%s)", actor, item.Title))
	return item, nil
}

func (s *Store) UpdateTask(actor, id string, patch map[string]string) (*TaskItem, error) {
	s.mu.Lock()
	_ = s.reloadIfChangedLocked()

	idx := -1
	for i, t := range s.data.Tasks {
		if t.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		s.mu.Unlock()
		return nil, nil
	}

	cur := s.data.Tasks[idx]
	if v, ok := patch["title"]; ok && strings.TrimSpace(v) != "" {
		cur.Title = strings.TrimSpace(v)
	}
	if v, ok := patch["description"]; ok {
		cur.Description = strings.TrimSpace(v)
	}
	if v, ok := patch["status"]; ok && v != "" {
		cur.Status = v
	}
	if v, ok := patch["priority"]; ok && v != "" {
		cur.Priority = v
	}
	if v, ok := patch["tag"]; ok && strings.TrimSpace(v) != "" {
		cur.Tag = strings.TrimSpace(v)
	}
	cur.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	s.data.Tasks[idx] = cur

	err := s.recordAndSaveLocked(actor, "Görev Güncellendi", fmt.Sprintf("[%s] %s -> %s", cur.ID, cur.Title, cur.Status))
	s.mu.Unlock()

	if err != nil {
		return nil, err
	}
	s.broadcastAfterWrite(fmt.Sprintf("%s: Görev Güncellendi (%s)", actor, cur.Title))
	return &cur, nil
}

func (s *Store) CycleTaskStatus(actor, id string) (*TaskItem, error) {
	s.mu.Lock()
	_ = s.reloadIfChangedLocked()
	curStatus := ""
	for _, t := range s.data.Tasks {
		if t.ID == id {
			curStatus = t.Status
			break
		}
	}
	s.mu.Unlock()

	if curStatus == "" {
		return nil, nil
	}
	next := "todo"
	if curStatus == "todo" {
		next = "in_progress"
	} else if curStatus == "in_progress" {
		next = "done"
	}
	return s.UpdateTask(actor, id, map[string]string{"status": next})
}

func (s *Store) DeleteTask(actor, id string) (bool, error) {
	s.mu.Lock()
	_ = s.reloadIfChangedLocked()

	next := make([]TaskItem, 0, len(s.data.Tasks))
	removed := false
	for _, t := range s.data.Tasks {
		if t.ID == id {
			removed = true
			continue
		}
		next = append(next, t)
	}
	if !removed {
		s.mu.Unlock()
		return false, nil
	}
	s.data.Tasks = next
	err := s.recordAndSaveLocked(actor, "Görev Silindi", id)
	s.mu.Unlock()

	if err != nil {
		return false, err
	}
	s.broadcastAfterWrite(fmt.Sprintf("%s: Görev Silindi (%s)", actor, id))
	return true, nil
}

func (s *Store) ListNotes(query string) ([]NoteItem, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.reloadIfChangedLocked()

	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" {
		out := make([]NoteItem, len(s.data.Notes))
		copy(out, s.data.Notes)
		return out, nil
	}

	out := make([]NoteItem, 0)
	for _, n := range s.data.Notes {
		if strings.Contains(strings.ToLower(n.Title), q) ||
			strings.Contains(strings.ToLower(n.Content), q) ||
			strings.Contains(strings.ToLower(n.Category), q) {
			out = append(out, n)
		}
	}
	return out, nil
}

func (s *Store) SaveNote(actor, id, title, content, category string, pinned bool) (NoteItem, error) {
	title = strings.TrimSpace(title)
	content = strings.TrimSpace(content)
	if title == "" || content == "" {
		return NoteItem{}, fmt.Errorf("başlık ve içerik zorunludur")
	}
	category = strings.TrimSpace(category)
	if category == "" {
		category = "Genel"
	}
	now := time.Now().UTC().Format(time.RFC3339)

	s.mu.Lock()
	_ = s.reloadIfChangedLocked()

	if id != "" {
		for i, n := range s.data.Notes {
			if n.ID == id {
				updated := NoteItem{
					ID:        id,
					Title:     title,
					Content:   content,
					Category:  category,
					Pinned:    pinned,
					UpdatedAt: now,
				}
				s.data.Notes[i] = updated
				err := s.recordAndSaveLocked(actor, "Not Güncellendi", title)
				s.mu.Unlock()
				if err != nil {
					return NoteItem{}, err
				}
				s.broadcastAfterWrite(fmt.Sprintf("%s: Not Güncellendi (%s)", actor, title))
				return updated, nil
			}
		}
	}

	created := NoteItem{
		ID:        shortID("nte"),
		Title:     title,
		Content:   content,
		Category:  category,
		Pinned:    pinned,
		UpdatedAt: now,
	}
	s.data.Notes = append([]NoteItem{created}, s.data.Notes...)
	err := s.recordAndSaveLocked(actor, "Not Kaydedildi", title)
	s.mu.Unlock()

	if err != nil {
		return NoteItem{}, err
	}
	s.broadcastAfterWrite(fmt.Sprintf("%s: Not Kaydedildi (%s)", actor, title))
	return created, nil
}

func (s *Store) DeleteNote(actor, id string) (bool, error) {
	s.mu.Lock()
	_ = s.reloadIfChangedLocked()

	next := make([]NoteItem, 0, len(s.data.Notes))
	removed := false
	for _, n := range s.data.Notes {
		if n.ID == id {
			removed = true
			continue
		}
		next = append(next, n)
	}
	if !removed {
		s.mu.Unlock()
		return false, nil
	}
	s.data.Notes = next
	err := s.recordAndSaveLocked(actor, "Not Silindi", id)
	s.mu.Unlock()

	if err != nil {
		return false, err
	}
	s.broadcastAfterWrite(fmt.Sprintf("%s: Not Silindi (%s)", actor, id))
	return true, nil
}

func (s *Store) ListCharts() ([]ChartSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.reloadIfChangedLocked()

	out := make([]ChartSnapshot, len(s.data.Charts))
	copy(out, s.data.Charts)
	return out, nil
}

func (s *Store) SaveChart(actor, title, chartType, unit, summary string, series []ChartSeriesPoint) (ChartSnapshot, error) {
	if chartType == "" {
		chartType = "bar"
	}
	item := ChartSnapshot{
		ID:        shortID("cht"),
		Title:     strings.TrimSpace(title),
		ChartType: chartType,
		Unit:      strings.TrimSpace(unit),
		Summary:   strings.TrimSpace(summary),
		Series:    series,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}

	s.mu.Lock()
	_ = s.reloadIfChangedLocked()
	s.data.Charts = append([]ChartSnapshot{item}, s.data.Charts...)
	if len(s.data.Charts) > 20 {
		s.data.Charts = s.data.Charts[:20]
	}
	err := s.recordAndSaveLocked(actor, "Grafik Oluşturuldu", item.Title)
	s.mu.Unlock()

	if err != nil {
		return ChartSnapshot{}, err
	}
	s.broadcastAfterWrite(fmt.Sprintf("%s: Grafik Oluşturuldu (%s)", actor, item.Title))
	return item, nil
}

func (s *Store) GetSnapshot(activeTab string) (DashboardSnapshot, error) {
	if activeTab == "" {
		activeTab = "overview"
	}
	s.mu.Lock()
	_ = s.reloadIfChangedLocked()

	tasks := make([]TaskItem, len(s.data.Tasks))
	copy(tasks, s.data.Tasks)
	notes := make([]NoteItem, len(s.data.Notes))
	copy(notes, s.data.Notes)
	charts := make([]ChartSnapshot, len(s.data.Charts))
	copy(charts, s.data.Charts)
	acts := make([]ActivityEntry, len(s.data.Activities))
	copy(acts, s.data.Activities)
	s.mu.Unlock()

	var counts Counts
	counts.TotalTasks = len(tasks)
	for _, t := range tasks {
		switch t.Status {
		case "todo":
			counts.Todo++
		case "in_progress":
			counts.InProgress++
		case "done":
			counts.Done++
		}
	}
	counts.TotalNotes = len(notes)
	counts.TotalCharts = len(charts)

	var latest *ChartSnapshot
	if len(charts) > 0 {
		c := charts[0]
		latest = &c
	}

	return DashboardSnapshot{
		ViewType:    "dashboard",
		ActiveTab:   activeTab,
		Counts:      counts,
		Tasks:       tasks,
		Notes:       notes,
		LatestChart: latest,
		Charts:      charts,
		Activities:  acts,
		System:      s.GetSystemMetrics(),
	}, nil
}
