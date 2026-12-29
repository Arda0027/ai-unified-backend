# Tek Çatı (Ortak Backend) — Go + Web Kontrol Paneli + MCP-UI

Bu proje, **Web Kontrol Paneliniz (`http://127.0.0.1:8080`)**, **REST API (`/api/*`)**, **Canlı SSE Yayını (`/api/events`)** ve **Antigravity `ai-mcp-ui` Eklentisini (`/mcp` + Stdio)** **tek bir Go ikili dosyasında (`ai-unified-backend.exe`)** ve **aynı ortak veri katmanında** birleştirir.

---

## Nasıl Çalışır?

1. **Web Panelinden Veri Girin (`http://127.0.0.1:8080/`)**: Formdan eklediğiniz görev veya not doğrudan ortak Go iş mantığına (`internal/store`) kaydedilir; Antigravity asistanı hiçbir senkronizasyon gecikmesi olmadan anında görür.
2. **Antigravity Asistanından İşlem Tetikleyin**: Sohbette asistandan görev eklemesini (`manage_tasks`), not kaydetmesini (`manage_notes`) veya grafik çizmesini (`render_data_chart`) istediğinizde aynı ortak veri deposu güncellenir ve açık olan Web Kontrol Paneliniz **sayfa yenilemeye gerek kalmadan** SSE (`/api/events`) üzerinden milisaniyeler içinde güncellenir.
3. **Etkileşimli MCP-UI Paneli (`open_ai_dashboard`)**: Antigravity sohbeti içinde veya yan panelde (`+` menüsü -> **AI Kontrol Paneli**) açılan görsel arayüz de aynı Go sunucusuna bağlıdır.

---

## Komutlar

### Derleme
```powershell
go build -o bin/ai-unified-backend.exe ./cmd/server
```

### Tek Başına Çalıştırma (İsteğe Bağlı)
Antigravity açıkken eklenti arka planda `127.0.0.1:8080` web panelini otomatik olarak ayağa kaldırır. Kendi terminalinizden manuel çalıştırmak isterseniz:
```powershell
.\bin\ai-unified-backend.exe --http-addr 127.0.0.1:8080 --db C:/Users/ardad/.gemini/antigravity/scratch/ai-unified-backend/data/hub_store.json
```

### Çift Yönlü Entegrasyon Testi
```powershell
node test/verify-unified.mjs
```
