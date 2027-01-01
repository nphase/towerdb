// SPDX-License-Identifier: BUSL-1.1
package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/towerdb/tower-cli/internal/query"
	"github.com/towerdb/tower-cli/internal/resp"
	"github.com/towerdb/tower-cli/internal/tower"
	"github.com/towerdb/tower-cli/ui"
)

func findTowerd(t *testing.T) string {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "..", "build", "towerd"),
		filepath.Join("..", "..", "build", "towerd"),
	}
	for _, p := range candidates {
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			abs, _ := filepath.Abs(p)
			return abs
		}
	}
	t.Skip("build/towerd not found; skipping live integration test")
	return ""
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func waitReady(t *testing.T, port int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := resp.Dial(resp.Config{Host: "127.0.0.1", Port: port, Timeout: 500 * time.Millisecond})
		if err == nil {
			v, err := c.Do("PING")
			_ = c.Close()
			if err == nil && v.Str == "PONG" {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("towerd on port %d did not become ready within %v", port, timeout)
}

func TestStudioStandaloneIntegration(t *testing.T) {
	towerd := findTowerd(t)
	t.Setenv("TOWER_CONFIG_DIR", t.TempDir())

	port := freePort(t)
	dbPrefix := filepath.Join(t.TempDir(), "db")
	cmd := exec.Command(towerd,
		"--reactor", "--ring",
		"--file", dbPrefix,
		"--port", strconv.Itoa(port),
		"--keys", "10000",
		"--pages", "4096",
		"--shards", "1",
		"--durability", "durable",
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start towerd: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	waitReady(t, port, 5*time.Second)

	assets, err := ui.Assets()
	if err != nil {
		t.Fatalf("ui assets: %v", err)
	}
	srv := New(resp.Config{Host: "127.0.0.1", Port: port, Timeout: 3 * time.Second}, "", assets)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Exec SET + GETMETA + INCRLIMIT + CAS
	execCmd := func(command string) map[string]any {
		body, _ := json.Marshal(map[string]any{"command": command, "cluster_routing": false, "read_only": false})
		r, err := http.Post(ts.URL+"/api/exec", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("exec %q failed: %v", command, err)
		}
		defer r.Body.Close()
		var out map[string]any
		if err := json.NewDecoder(r.Body).Decode(&out); err != nil {
			t.Fatalf("decode exec: %v", err)
		}
		if ok, _ := out["ok"].(bool); !ok {
			t.Fatalf("exec %q returned not ok: %+v", command, out)
		}
		return out
	}

	execCmd("SET profiles:42 active EX 120")
	gm := execCmd("GETMETA profiles:42")
	ann, ok := gm["annotation"].(map[string]any)
	if !ok || ann["type"] != "GETMETA" || ann["value"] != "active" {
		t.Fatalf("unexpected GETMETA annotation: %+v", gm)
	}
	ver := fmt.Sprint(ann["version"])

	casRes := execCmd(fmt.Sprintf(`CAS profiles:42 %s updated EX 120`, ver))
	casAnn, _ := casRes["annotation"].(map[string]any)
	if casAnn["swapped"] != true {
		t.Fatalf("expected CAS swapped=true, got %+v", casRes)
	}

	il := execCmd("INCRLIMIT caps:u1 2 5 EX 300")
	ilAnn, _ := il["annotation"].(map[string]any)
	if ilAnn["allowed"] != true || ilAnn["remaining"] != float64(3) {
		t.Fatalf("unexpected INCRLIMIT annotation: %+v", il)
	}

	// 2. Snapshot verifies live keys, INFO, CONFIG
	snapResp, err := http.Get(ts.URL + "/api/snapshot")
	if err != nil {
		t.Fatalf("GET /api/snapshot: %v", err)
	}
	defer snapResp.Body.Close()
	var snap SnapshotPayload
	if err := json.NewDecoder(snapResp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode snapshot: %v", err)
	}
	if !snap.Connected || snap.Info == nil || snap.Info.Keys < 2 {
		t.Fatalf("unexpected snapshot: connected=%v info=%+v", snap.Connected, snap.Info)
	}
	if snap.Config["tower-durability"] != "durable" {
		t.Fatalf("expected config tower-durability=durable, got %+v", snap.Config)
	}

	// 3. Online Backup Export + Wipe + Import Restore
	expResp, err := http.Get(ts.URL + "/api/backup/export")
	if err != nil {
		t.Fatalf("GET /api/backup/export: %v", err)
	}
	archive, err := io.ReadAll(expResp.Body)
	_ = expResp.Body.Close()
	if err != nil || expResp.StatusCode != http.StatusOK {
		t.Fatalf("backup export failed: status=%d err=%v body=%s", expResp.StatusCode, err, string(archive))
	}
	if !bytes.HasPrefix(archive, []byte(tower.BackupMagic)) {
		t.Fatalf("backup archive missing TWRBAK01 magic")
	}

	execCmd("DEL profiles:42 caps:u1")

	impResp, err := http.Post(ts.URL+"/api/backup/import", "application/octet-stream", bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("POST /api/backup/import: %v", err)
	}
	defer impResp.Body.Close()
	var impOut map[string]any
	if err := json.NewDecoder(impResp.Body).Decode(&impOut); err != nil {
		t.Fatalf("decode import: %v", err)
	}
	if impOut["ok"] != true || impOut["records"].(float64) < 2 {
		t.Fatalf("unexpected backup import output: %+v", impOut)
	}

	restored := execCmd("GET profiles:42")
	if restored["native"] != "updated" {
		t.Fatalf("expected restored value 'updated', got %+v", restored)
	}

	// 4. Maintenance Commit & Checkpoint
	cResp, err := http.Post(ts.URL+"/api/maintenance/commit", "application/json", nil)
	if err != nil || cResp.StatusCode != http.StatusOK {
		t.Fatalf("maintenance commit failed: %v", err)
	}
	_ = cResp.Body.Close()

	// 5. Query API: SQL aggregation + JSON path extraction + CSV export
	execCmd(`SET profiles:100 '{"tier":"gold","score":95}' EX 300`)
	execCmd(`SET profiles:101 '{"tier":"silver","score":60}' EX 300`)
	qBody, _ := json.Marshal(map[string]any{
		"sql":             "SELECT $.tier AS tier, COUNT(*) AS cnt, AVG($.score) AS avg_score FROM profiles WHERE $.tier IS NOT NULL GROUP BY $.tier ORDER BY avg_score DESC",
		"refresh":         true,
		"include_profile": true,
	})
	qResp, err := http.Post(ts.URL+"/api/query", "application/json", bytes.NewReader(qBody))
	if err != nil {
		t.Fatalf("POST /api/query: %v", err)
	}
	defer qResp.Body.Close()
	if qResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(qResp.Body)
		t.Fatalf("/api/query failed: status=%d body=%s", qResp.StatusCode, string(b))
	}
	var qRes query.Result
	if err := json.NewDecoder(qResp.Body).Decode(&qRes); err != nil {
		t.Fatalf("decode /api/query: %v", err)
	}
	if qRes.ReturnedRows != 2 || qRes.Rows[0][0] != "gold" {
		t.Fatalf("unexpected /api/query result: %+v", qRes)
	}

	// 6. Embedded SPA index.html served at /
	idxResp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	idxBody, _ := io.ReadAll(idxResp.Body)
	_ = idxResp.Body.Close()
	if !strings.Contains(string(idxBody), "TowerDB Studio") {
		t.Fatalf("expected embedded SPA HTML at /, got: %s", string(idxBody))
	}
}

func TestClusterModeRoutingAndAdminIntegration(t *testing.T) {
	towerd := findTowerd(t)
	t.Setenv("TOWER_CONFIG_DIR", t.TempDir())

	type nodeProc struct {
		id       int
		port     int
		replPort int
		cmd      *exec.Cmd
	}
	nodes := make([]nodeProc, 3)
	for i := 0; i < 3; i++ {
		nodes[i] = nodeProc{
			id:       i + 1,
			port:     freePort(t),
			replPort: freePort(t),
		}
	}
	votersArg := fmt.Sprintf("1=127.0.0.1:%d,2=127.0.0.1:%d,3=127.0.0.1:%d",
		nodes[0].port, nodes[1].port, nodes[2].port)

	baseDir := t.TempDir()
	for i := range nodes {
		n := &nodes[i]
		n.cmd = exec.Command(towerd,
			"--cluster-mode",
			"--reactor", "--ring",
			"--shards", "2",
			"--keys", "10000",
			"--pages", "4096",
			"--durability", "durable",
			"--file", filepath.Join(baseDir, fmt.Sprintf("node%d_db", n.id)),
			"--port", strconv.Itoa(n.port),
			"--repl-node-id", strconv.Itoa(n.id),
			"--repl-host", "127.0.0.1",
			"--repl-listen", fmt.Sprintf("127.0.0.1:%d", n.replPort),
			"--g0-voter-id", strconv.Itoa(n.id),
			"--g0-voters", votersArg,
			"--g0-partitions", "2",
			"--g0-rf", "3",
		)
		if err := n.cmd.Start(); err != nil {
			t.Fatalf("start cluster node %d: %v", n.id, err)
		}
		defer func(c *exec.Cmd) {
			_ = c.Process.Kill()
			_ = c.Wait()
		}(n.cmd)
	}

	for _, n := range nodes {
		waitReady(t, n.port, 8*time.Second)
	}

	// Wait until Group 0 initializes all 2 partitions with 3 alive nodes & full ISR.
	seedCfg := resp.Config{Host: "127.0.0.1", Port: nodes[0].port, Timeout: 3 * time.Second, ClusterRouting: true}
	var topo *tower.G0Topology
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var err error
		topo, err = tower.FetchTopology(seedCfg)
		if err == nil && len(topo.Partitions) == 2 && len(topo.Nodes) == 3 {
			allFull := true
			for _, p := range topo.Partitions {
				if len(p.ISR) < 2 {
					allFull = false
				}
			}
			if allFull {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	if topo == nil || len(topo.Partitions) != 2 {
		t.Fatalf("cluster topology did not converge: %+v", topo)
	}

	// Test automatic -MOVED redirect following across multiple keys
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("adtech:key:%d", i)
		res, err := resp.DoRouted(seedCfg, "SET", key, fmt.Sprintf("val-%d", i))
		if err != nil || res.Value.IsError() {
			t.Fatalf("routed SET %s failed: res=%+v err=%v", key, res, err)
		}
		getRes, err := resp.DoRouted(seedCfg, "GET", key)
		if err != nil || getRes.Value.Str != fmt.Sprintf("val-%d", i) {
			t.Fatalf("routed GET %s mismatch: res=%+v err=%v", key, getRes, err)
		}
	}

	// Test cluster rebalance through Studio HTTP API
	assets, _ := ui.Assets()
	srv := New(seedCfg, "", assets)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Test cluster-wide fan-out query via /api/query (must deduplicate RF=3 replicas to exactly 12 unique keys!)
	cqBody, _ := json.Marshal(map[string]any{
		"sql":     "SELECT namespace, COUNT(*) AS cnt FROM * GROUP BY namespace",
		"refresh": true,
	})
	cqResp, err := http.Post(ts.URL+"/api/query", "application/json", bytes.NewReader(cqBody))
	if err != nil {
		t.Fatalf("POST /api/query (cluster): %v", err)
	}
	defer cqResp.Body.Close()
	var cqRes query.Result
	if err := json.NewDecoder(cqResp.Body).Decode(&cqRes); err != nil {
		t.Fatalf("decode cluster /api/query: %v", err)
	}
	if cqRes.TotalScanned != 12 || len(cqRes.NodesQueried) < 2 {
		t.Fatalf("expected 12 deduplicated keys scanned across >=2 primaries, got scanned=%d nodes=%v", cqRes.TotalScanned, cqRes.NodesQueried)
	}

	// Test G0.CONFIGURE_NS + /api/catalog + /api/catalog/record CRUD
	nsBody, _ := json.Marshal(map[string]any{
		"name":              "adtech",
		"durability":        "periodic",
		"flush_interval_ms": 10,
		"default_ttl_ms":    86400000,
	})
	nsResp, err := http.Post(ts.URL+"/api/catalog/namespace-policy", "application/json", bytes.NewReader(nsBody))
	if err != nil || nsResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/catalog/namespace-policy failed: err=%v status=%v", err, nsResp)
	}
	_ = nsResp.Body.Close()

	catResp, err := http.Get(ts.URL + "/api/catalog?refresh=1")
	if err != nil || catResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/catalog failed: err=%v", err)
	}
	defer catResp.Body.Close()
	var catOut struct {
		Catalog query.Catalog `json:"catalog"`
	}
	if err := json.NewDecoder(catResp.Body).Decode(&catOut); err != nil {
		t.Fatalf("decode /api/catalog: %v", err)
	}
	foundConfigured := false
	for _, ns := range catOut.Catalog.Namespaces {
		if ns.Name == "adtech" && ns.Configured && ns.Durability == "periodic" {
			foundConfigured = true
		}
	}
	if !foundConfigured {
		t.Fatalf("expected configured 'adtech' namespace in catalog: %+v", catOut.Catalog.Namespaces)
	}

	p0 := topo.Partitions[0]
	newPrimary := tower.PickDrainTarget(topo, p0, p0.PrimaryNode)
	if newPrimary == 0 {
		t.Fatalf("no eligible rebalance target for partition 0: %+v", p0)
	}

	rebalBody, _ := json.Marshal(map[string]any{
		"partition_id": p0.PartitionID,
		"new_primary":  newPrimary,
		"owner_core":   0,
		"force":        false,
	})
	r, err := http.Post(ts.URL+"/api/cluster/rebalance", "application/json", bytes.NewReader(rebalBody))
	if err != nil {
		t.Fatalf("POST /api/cluster/rebalance: %v", err)
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(r.Body)
		t.Fatalf("rebalance failed: status=%d body=%s", r.StatusCode, string(b))
	}

	topoAfter, err := tower.FetchTopology(seedCfg)
	if err != nil {
		t.Fatalf("FetchTopology after rebalance: %v", err)
	}
	if topoAfter.Partitions[0].PrimaryNode != newPrimary {
		t.Fatalf("expected P0 primary=%d after rebalance, got %d", newPrimary, topoAfter.Partitions[0].PrimaryNode)
	}
}
