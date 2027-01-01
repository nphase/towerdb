// SPDX-License-Identifier: BUSL-1.1
package repl

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/towerdb/tower-cli/internal/query"
	"github.com/towerdb/tower-cli/internal/resp"
	"github.com/towerdb/tower-cli/internal/tower"
)

// Options configures an interactive TowerDB REPL session.
type Options struct {
	Config   resp.Config
	JSONMode bool
	In       io.Reader
	Out      io.Writer
	ErrOut   io.Writer
}

// Run starts the interactive REPL loop.
func Run(opts Options) error {
	if opts.In == nil {
		opts.In = os.Stdin
	}
	if opts.Out == nil {
		opts.Out = os.Stdout
	}
	if opts.ErrOut == nil {
		opts.ErrOut = os.Stderr
	}

	cfg := opts.Config
	jsonMode := opts.JSONMode

	// Probe connection on startup so user gets immediate feedback.
	c, err := resp.Dial(cfg)
	if err != nil {
		return err
	}
	pingVal, pingErr := c.Do("PING")
	infoSnap, _ := tower.FetchInfo(c)
	_ = c.Close()

	if pingErr != nil {
		return fmt.Errorf("PING failed: %w", pingErr)
	}

	modeTag := "standalone"
	if infoSnap.ClusterEnabled {
		modeTag = fmt.Sprintf("cluster node=%d epoch=%d", infoSnap.ClusterNodeID, infoSnap.ClusterTopologyEpoch)
	}
	tlsTag := "tcp"
	if cfg.TLSEnabled() {
		tlsTag = "tls1.3"
	}
	fmt.Fprintf(opts.Out, "Connected to TowerDB %s (%s, %s, %s) — PING: %s\n",
		cfg.Address(), tlsTag, modeTag, infoSnap.Durability, pingVal.PlainString())
	fmt.Fprintf(opts.Out, "Type commands (e.g. GET, SET, GETMETA, CAS, INCRLIMIT, INFO) or .help for REPL commands.\n")

	scanner := bufio.NewScanner(opts.In)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	var history []string

	for {
		routeMark := ""
		if cfg.ClusterRouting {
			routeMark = " [cluster]"
		}
		if cfg.ReadOnly {
			routeMark += " [ro]"
		}
		fmt.Fprintf(opts.Out, "tower %s%s> ", cfg.Address(), routeMark)
		if !scanner.Scan() {
			fmt.Fprintln(opts.Out)
			return scanner.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		history = append(history, line)

		if strings.HasPrefix(line, ".") || strings.EqualFold(line, "quit") || strings.EqualFold(line, "exit") {
			if quit := handleDotCommand(line, &cfg, &jsonMode, history, opts.Out); quit {
				return nil
			}
			continue
		}

		// Direct TowerQL SELECT / SHOW / DESCRIBE execution inside REPL
		upperLine := strings.ToUpper(line)
		if strings.HasPrefix(upperLine, "SELECT ") || strings.HasPrefix(upperLine, "SHOW ") ||
			strings.HasPrefix(upperLine, "DESCRIBE ") || strings.HasPrefix(upperLine, "DESC ") {
			runREPLQuery(line, cfg, jsonMode, opts.Out, opts.ErrOut)
			continue
		}

		args, err := resp.SplitCommand(line)
		if err != nil {
			fmt.Fprintf(opts.ErrOut, "parse error: %v\n", err)
			continue
		}
		if len(args) == 0 {
			continue
		}

		// Handle local connection-level toggles nicely
		upper0 := strings.ToUpper(args[0])
		if upper0 == "READONLY" && len(args) == 1 {
			cfg.ReadOnly = true
			fmt.Fprintln(opts.Out, "OK (READONLY enabled for session)")
			continue
		}
		if upper0 == "READWRITE" && len(args) == 1 {
			cfg.ReadOnly = false
			fmt.Fprintln(opts.Out, "OK (READWRITE restored for session)")
			continue
		}

		res, err := resp.DoRouted(cfg, args...)
		if err != nil {
			fmt.Fprintf(opts.ErrOut, "error: %v\n", err)
			continue
		}

		if jsonMode {
			enc, _ := json.MarshalIndent(map[string]any{
				"result":     res.Value.ToNative(),
				"kind":       res.Value.Kind,
				"latency_ms": res.LatencyMs,
				"endpoint":   res.Endpoint,
				"redirected": res.Redirected,
				"redirect":   res.Redirect,
			}, "", "  ")
			fmt.Fprintln(opts.Out, string(enc))
			continue
		}

		if res.Redirected {
			fmt.Fprintf(opts.Out, "-> Redirected (%s)\n", res.Redirect)
		}
		fmt.Fprintln(opts.Out, resp.FormatCLI(res.Value, 0))
		if upper0 == "GETMETA" && res.Value.Kind == resp.KindArray && len(res.Value.Array) == 4 {
			fmt.Fprintf(opts.Out, "   [pttl=%dms, version=%s, bytes=%d] (%.2f ms)\n",
				res.Value.Array[1].Int, res.Value.Array[2].PlainString(), res.Value.Array[3].Int, res.LatencyMs)
		} else if upper0 == "INCRLIMIT" && res.Value.Kind == resp.KindArray && len(res.Value.Array) == 3 {
			status := "denied"
			if res.Value.Array[0].Int == 1 {
				status = "allowed"
			}
			fmt.Fprintf(opts.Out, "   [%s, value=%d, remaining=%d] (%.2f ms)\n",
				status, res.Value.Array[1].Int, res.Value.Array[2].Int, res.LatencyMs)
		} else if upper0 == "CAS" && res.Value.Kind == resp.KindArray && len(res.Value.Array) == 2 {
			status := "mismatch"
			if res.Value.Array[0].Int == 1 {
				status = "swapped"
			}
			fmt.Fprintf(opts.Out, "   [%s, version=%s] (%.2f ms)\n",
				status, res.Value.Array[1].PlainString(), res.LatencyMs)
		} else {
			fmt.Fprintf(opts.Out, "(%.2f ms)\n", res.LatencyMs)
		}
	}
}

func handleDotCommand(line string, cfg *resp.Config, jsonMode *bool, history []string, out io.Writer) bool {
	parts := strings.Fields(line)
	cmd := strings.ToLower(parts[0])
	switch cmd {
	case "quit", "exit", ".quit", ".exit":
		return true
	case ".help":
		fmt.Fprintln(out, "REPL dot-commands:")
		fmt.Fprintln(out, "  .help                 Show this help")
		fmt.Fprintln(out, "  .commands [prefix]    List supported TowerDB/Redis commands & syntax")
		fmt.Fprintln(out, "  .info                 Show concise server telemetry summary")
		fmt.Fprintln(out, "  .cluster              Show Group 0 cluster status table")
		fmt.Fprintln(out, "  .query <SQL>          Execute a TowerQL SELECT query (or type SELECT ... directly)")
		fmt.Fprintln(out, "  .cluster-route        Toggle automatic -MOVED/-ASK redirect following")
		fmt.Fprintln(out, "  .json                 Toggle JSON output mode")
		fmt.Fprintln(out, "  .history              Show recent commands in this session")
		fmt.Fprintln(out, "  .quit / exit          Exit REPL")
	case ".commands":
		prefix := ""
		if len(parts) > 1 {
			prefix = strings.ToUpper(parts[1])
		}
		for _, spec := range tower.CommandCatalog {
			if prefix != "" && !strings.HasPrefix(spec.Name, prefix) && !strings.EqualFold(spec.Category, prefix) {
				continue
			}
			fmt.Fprintf(out, "  %-18s %-44s %s\n", spec.Name, spec.Syntax, spec.Description)
		}
	case ".cluster-route":
		cfg.ClusterRouting = !cfg.ClusterRouting
		fmt.Fprintf(out, "cluster redirect following: %v\n", cfg.ClusterRouting)
	case ".json":
		*jsonMode = !*jsonMode
		fmt.Fprintf(out, "json output: %v\n", *jsonMode)
	case ".history":
		for i, h := range history {
			fmt.Fprintf(out, "%3d  %s\n", i+1, h)
		}
	case ".info":
		c, err := resp.Dial(*cfg)
		if err != nil {
			fmt.Fprintf(out, "error: %v\n", err)
			return false
		}
		snap, err := tower.FetchInfo(c)
		_ = c.Close()
		if err != nil {
			fmt.Fprintf(out, "error: %v\n", err)
			return false
		}
		fmt.Fprintf(out, "TowerDB %s | durability=%s | keys=%d | clients=%d | cmds=%d | cache_hit=%.1f%% | pages(r/w)=%d/%d\n",
			snap.Version, snap.Durability, snap.Keys, snap.ConnectedClients,
			snap.TotalCommandsProcessed, snap.CacheHitRatePct, snap.PagesRead, snap.PagesWritten)
	case ".query":
		sql := strings.TrimSpace(strings.TrimPrefix(line, parts[0]))
		if sql == "" {
			sql = "SELECT * FROM * LIMIT 25"
		}
		runREPLQuery(sql, *cfg, *jsonMode, out, out)
	case ".cluster":
		topo, err := tower.FetchTopology(*cfg)
		if err != nil {
			fmt.Fprintf(out, "error: %v\n", err)
			return false
		}
		fmt.Fprintf(out, "Topology epoch=%d scheme=%s (%d slots) partitions=%d rf=%d nodes=%d\n",
			topo.TopologyEpoch, topo.Scheme, topo.Slots, len(topo.Partitions), topo.RF, len(topo.Nodes))
		for _, n := range topo.Nodes {
			status := "dead"
			if n.Alive {
				status = "alive"
			}
			fmt.Fprintf(out, "  node %-2d  %s:%d (repl=%d cores=%d)  %s\n",
				n.NodeID, n.Host, n.ClientPort, n.ReplPort, n.OwnerCores, status)
		}
		for _, p := range topo.Partitions {
			fmt.Fprintf(out, "  part %-2d  slots=%d-%d  primary=%d:%d  epoch=%d  isr=%v  replicas=%v\n",
				p.PartitionID, p.SlotStart, p.SlotEnd, p.PrimaryNode, p.OwnerCore, p.Epoch, p.ISR, p.Replicas)
		}
	default:
		fmt.Fprintf(out, "unknown dot-command %q (type .help)\n", cmd)
	}
	_ = time.Now()
	return false
}

func runREPLQuery(sql string, cfg resp.Config, jsonMode bool, out io.Writer, errOut io.Writer) {
	snap, err := query.ScanLive(cfg, 250_000)
	if err != nil {
		fmt.Fprintf(errOut, "query scan error: %v\n", err)
		return
	}
	res, err := query.Execute(sql, snap, false, false)
	if err != nil {
		fmt.Fprintf(errOut, "query error: %v\n", err)
		return
	}
	if jsonMode {
		enc, _ := json.MarshalIndent(res, "", "  ")
		fmt.Fprintln(out, string(enc))
		return
	}
	tw := tabwriter.NewWriter(out, 2, 4, 2, ' ', 0)
	headers := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		headers[i] = strings.ToUpper(c.Name)
	}
	fmt.Fprintln(tw, strings.Join(headers, "\t"))
	for _, row := range res.Rows {
		cells := make([]string, len(row))
		for i, cell := range row {
			if cell == nil {
				cells[i] = "NULL"
			} else {
				cells[i] = fmt.Sprint(cell)
			}
		}
		fmt.Fprintln(tw, strings.Join(cells, "\t"))
	}
	_ = tw.Flush()
	fmt.Fprintf(out, "(%d rows, %d scanned across %d node(s), %.2f ms)\n",
		res.ReturnedRows, res.TotalScanned, len(res.NodesQueried), res.ElapsedMs+res.ScanMs)
}
