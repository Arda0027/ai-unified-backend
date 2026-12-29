package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"ai-unified-backend/internal/api"
	"ai-unified-backend/internal/mcpserver"
	"ai-unified-backend/internal/store"
)

func main() {
	var (
		httpAddr = flag.String("http-addr", "127.0.0.1:8080", "Web Kontrol Paneli, REST API ve /mcp HTTP adresi")
		dbPath   = flag.String("db", "", "Ortak veri dosyası yolu")
		dataDir  = flag.String("data_dir", "", "Veri dizini (--db verilmediğinde kullanılır)")
		mcpStdio = flag.Bool("mcp-stdio", false, "Antigravity Stdio MCP modunu çalıştır (arka planda HTTP sunucusunu da açar)")
		noHTTP   = flag.Bool("no-http", false, "--mcp-stdio modunda HTTP sunucusunu başlatma")
	)
	flag.Parse()

	resolvedDB := *dbPath
	if resolvedDB == "" {
		baseDir := *dataDir
		if baseDir == "" {
			exePath, err := os.Executable()
			if err == nil {
				baseDir = filepath.Join(filepath.Dir(exePath), "data")
			} else {
				baseDir = "data"
			}
		}
		resolvedDB = filepath.Join(baseDir, "hub_store.json")
	}

	st, err := store.NewStore(resolvedDB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ai-unified-backend] Veri katmanı hatası: %v\n", err)
		os.Exit(1)
	}
	defer st.Close()

	mcpSrv := mcpserver.New(st)
	mux := api.NewMux(st, mcpSrv)

	if *mcpStdio {
		if !*noHTTP {
			ln, listenErr := net.Listen("tcp", *httpAddr)
			if listenErr == nil {
				fmt.Fprintf(os.Stderr, "[ai-unified-backend] Tek Çatı HTTP + Web Paneli aktif: http://%s\n", *httpAddr)
				go func() {
					_ = http.Serve(ln, mux)
				}()
			} else {
				// Port zaten bağımsız çalışan bir Go ortak backend tarafından dinleniyorsa canlı SSE bildirimi bağla
				notifyURL := fmt.Sprintf("http://%s/api/notify", *httpAddr)
				client := &http.Client{Timeout: 800 * time.Millisecond}
				st.SetPeerNotifier(func() {
					req, reqErr := http.NewRequest(http.MethodPost, notifyURL, nil)
					if reqErr == nil {
						resp, doErr := client.Do(req)
						if doErr == nil {
							_ = resp.Body.Close()
						}
					}
				})
				fmt.Fprintf(os.Stderr, "[ai-unified-backend] Mevcut HTTP sunucusu algılandı (%s); ortak veritabanı üzerinden canlı senkron aktif.\n", *httpAddr)
			}
		}

		fmt.Fprintf(os.Stderr, "[ai-unified-backend] MCP Stdio bağlantısı hazır (DB: %s)\n", resolvedDB)
		if err := mcpSrv.ServeStdio(os.Stdin, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "[ai-unified-backend] Stdio hatası: %v\n", err)
			os.Exit(1)
		}
		return
	}

	fmt.Fprintf(os.Stderr, "========================================================\n")
	fmt.Fprintf(os.Stderr, " Go Tek Çatı Ortak Backend Hazır!\n")
	fmt.Fprintf(os.Stderr, " - Web Kontrol Paneli : http://%s/\n", *httpAddr)
	fmt.Fprintf(os.Stderr, " - REST API           : http://%s/api/snapshot\n", *httpAddr)
	fmt.Fprintf(os.Stderr, " - MCP Streamable HTTP: http://%s/mcp\n", *httpAddr)
	fmt.Fprintf(os.Stderr, " - Ortak Veritabanı   : %s\n", resolvedDB)
	fmt.Fprintf(os.Stderr, "========================================================\n")

	if err := http.ListenAndServe(*httpAddr, mux); err != nil {
		fmt.Fprintf(os.Stderr, "[ai-unified-backend] HTTP sunucu hatası: %v\n", err)
		os.Exit(1)
	}
}
