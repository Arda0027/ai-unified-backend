import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createRequire } from "node:module";

// Resmi @modelcontextprotocol/sdk istemcisini kullanarak Go Ortak Backend'i doğrula
const sdkRoot = "C:/Users/ardad/.gemini/antigravity/scratch/ai-mcp-ui-server/node_modules/@modelcontextprotocol/sdk/dist/esm";
const { Client } = await import(`file:///${sdkRoot}/client/index.js`);
const { StreamableHTTPClientTransport } = await import(`file:///${sdkRoot}/client/streamableHttp.js`);

const binPath = "C:/Users/ardad/.gemini/antigravity/scratch/ai-unified-backend/bin/ai-unified-backend.exe";
const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "go-unified-test-"));
const dbPath = path.join(tempDir, "hub_store.json");
const port = 18942;
const baseUrl = `http://127.0.0.1:${port}`;

console.log("[verify] Go Tek Çatı Ortak Backend başlatılıyor...");
const proc = spawn(binPath, ["--http-addr", `127.0.0.1:${port}`, "--db", dbPath], {
  stdio: ["ignore", "pipe", "pipe"],
});

async function waitForHealth() {
  for (let i = 0; i < 30; i++) {
    try {
      const r = await fetch(`${baseUrl}/api/health`);
      if (r.ok) return;
    } catch {}
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error("Go HTTP sunucusu zamanında ayağa kalkmadı");
}

try {
  await waitForHealth();
  console.log("[verify] 1/4 REST API ve Web Paneli aktif.");

  // 1. Web Paneli (REST API) üzerinden yeni görev ekle
  const createResp = await fetch(`${baseUrl}/api/tasks`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      title: "Web Panelinden Eklenen Ortak Görev",
      description: "Asistan bu görevi anında görmeli",
      priority: "high",
      tag: "TekÇatı",
    }),
  });
  assert.equal(createResp.status, 201);
  const webTask = await createResp.json();
  console.log(`[verify] 2/4 Web Panelinden görev eklendi: ${webTask.id}`);

  // 2. Resmi MCP İstemcisi ile aynı Go sunucusunun /mcp Streamable HTTP uç noktasına bağlan
  const mcpClient = new Client({ name: "unified-verifier", version: "1.0.0" });
  const transport = new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp`));
  await mcpClient.connect(transport);

  // ui:// kaynağını doğrula
  const resRead = await mcpClient.readResource({ uri: "ui://ai-hub/dashboard.html" });
  assert.equal(resRead.contents[0].mimeType, "text/html;profile=mcp-app");
  assert.ok(resRead.contents[0].text.includes("AI MCP-UI Kontrol Merkezi"));

  // Web panelinden girilen görevi asistanın MCP-UI kontrol panelinde anında gördüğünü doğrula
  const dashRes = await mcpClient.callTool({ name: "open_ai_dashboard", arguments: { tab: "tasks" } });
  const foundInMcp = dashRes.structuredContent.tasks.find((t) => t.id === webTask.id);
  assert.ok(foundInMcp, "Web panelinden eklenen görev MCP tarafında anında görünmedi!");
  console.log("[verify] 3/4 Web Paneli -> MCP anlık veri senkronizasyonu doğrulandı.");

  // 3. Asistan (MCP) üzerinden görevi 'done' yap ve yeni grafik çiz
  await mcpClient.callTool({
    name: "manage_tasks",
    arguments: { action: "update", id: webTask.id, status: "done" },
  });
  await mcpClient.callTool({
    name: "render_data_chart",
    arguments: {
      title: "Go Ortak Backend Test Grafiği",
      chartType: "bar",
      unit: "ms",
      series: [
        { label: "REST", value: 2 },
        { label: "MCP", value: 3 },
      ],
    },
  });

  // 4. Web Panelinin REST API'sinden (/api/snapshot) asistanın yaptığı değişikliklerin anında yansıdığını doğrula
  const snapResp = await fetch(`${baseUrl}/api/snapshot`);
  const snap = await snapResp.json();
  const updatedInWeb = snap.tasks.find((t) => t.id === webTask.id);
  assert.equal(updatedInWeb.status, "done", "Asistanın güncellediği görev Web Paneline yansımadı!");
  assert.equal(snap.latestChart.title, "Go Ortak Backend Test Grafiği");
  assert.ok(snap.activities.some((a) => a.actor === "AI Asistan (MCP)"));

  console.log("[verify] 4/4 MCP -> Web Paneli çift yönlü canlı senkronizasyon BAŞARIYLA doğrulandı!");
  await mcpClient.close();
} finally {
  proc.kill();
  fs.rmSync(tempDir, { recursive: true, force: true });
}
