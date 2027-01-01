// SPDX-License-Identifier: BUSL-1.1
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/towerdb/tower-cli/internal/query"
	"github.com/towerdb/tower-cli/internal/repl"
	"github.com/towerdb/tower-cli/internal/resp"
	"github.com/towerdb/tower-cli/internal/server"
	"github.com/towerdb/tower-cli/internal/tower"
	"github.com/towerdb/tower-cli/ui"
)

const version = "1.0.0-rc1"

type globalOpts struct {
	host           string
	port           int
	user           string
	password       string
	profile        string
	tlsCA          string
	tlsCert        string
	tlsKey         string
	tlsServerName  string
	clusterRouting bool
	readOnly       bool
	jsonOutput     bool
	timeoutMs      int

	hostSet     bool
	portSet     bool
	userSet     bool
	passwordSet bool
	tlsSet      bool
	clusterSet  bool
	readOnlySet bool
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(argv []string) error {
	opts, rest, err := parseGlobalFlags(argv)
	if err != nil {
		return err
	}

	if len(rest) == 0 {
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return repl.Run(repl.Options{Config: cfg, JSONMode: opts.jsonOutput})
	}

	cmd := strings.ToLower(rest[0])
	args := rest[1:]

	switch cmd {
	case "help", "-h", "--help":
		printUsage()
		return nil
	case "version", "--version":
		if opts.jsonOutput {
			return printJSON(map[string]any{"version": version})
		}
		fmt.Printf("tower %s\n", version)
		return nil
	case "profile", "profiles":
		return runProfile(opts, args)
	case "ui":
		return runUI(opts, args)
	case "repl":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return repl.Run(repl.Options{Config: cfg, JSONMode: opts.jsonOutput})
	case "ping":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		cmdArgs := append([]string{"PING"}, args...)
		return runExec(cfg, opts.jsonOutput, cmdArgs)
	case "exec":
		if len(args) == 0 {
			return errors.New("usage: tower exec <COMMAND> [args...]")
		}
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return runExec(cfg, opts.jsonOutput, args)
	case "info":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return runInfo(cfg, opts.jsonOutput, args)
	case "config":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		pattern := "*"
		if len(args) > 0 {
			pattern = args[0]
		}
		return runConfig(cfg, opts.jsonOutput, pattern)
	case "cluster":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return runCluster(cfg, opts.jsonOutput, args)
	case "query", "q":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return runQuery(cfg, opts.jsonOutput, args)
	case "namespaces", "ns":
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return runQuery(cfg, opts.jsonOutput, []string{"SHOW NAMESPACES"})
	case "describe", "desc":
		if len(args) != 1 {
			return errors.New("usage: tower describe <namespace>")
		}
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		return runQuery(cfg, opts.jsonOutput, []string{"DESCRIBE " + args[0]})
	case "backup":
		if len(args) != 1 {
			return errors.New("usage: tower backup <OUT_FILE>")
		}
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		res, err := tower.ExportBackup(cfg)
		if err != nil {
			return err
		}
		if err := tower.WriteFileFsync(args[0], res.Archive); err != nil {
			return err
		}
		if opts.jsonOutput {
			return printJSON(map[string]any{
				"ok": true, "file": args[0], "frames": res.Frames, "records": res.Records, "bytes": res.Bytes,
			})
		}
		fmt.Printf("backup ok file=%s frames=%d records=%d bytes=%d\n", args[0], res.Frames, res.Records, res.Bytes)
		return nil
	case "restore":
		if len(args) != 1 {
			return errors.New("usage: tower restore <IN_FILE>")
		}
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(args[0])
		if err != nil {
			return err
		}
		res, err := tower.ImportBackup(cfg, data)
		if err != nil {
			return err
		}
		if opts.jsonOutput {
			return printJSON(map[string]any{
				"ok": true, "file": args[0], "frames": res.Frames, "records": res.Records,
			})
		}
		fmt.Printf("restore ok file=%s frames=%d records=%d\n", args[0], res.Frames, res.Records)
		return nil
	case "maintenance", "maint":
		if len(args) < 1 {
			return errors.New("usage: tower maintenance <commit|checkpoint [routing-key]|tls-reload>")
		}
		cfg, _, err := resolveConfig(opts)
		if err != nil {
			return err
		}
		routingKey := ""
		if len(args) > 1 {
			routingKey = args[1]
		}
		reply, err := tower.RunMaintenance(cfg, strings.ToLower(args[0]), routingKey)
		if err != nil {
			return err
		}
		if opts.jsonOutput {
			return printJSON(map[string]any{"ok": true, "action": args[0], "reply": reply})
		}
		fmt.Printf("%s: %s\n", args[0], reply)
		return nil
	default:
		// Direct KV / AdTech / Redis command passthrough (e.g. `tower get k`, `tower set k v EX 60`, `tower getmeta k`)
		if isDirectCommand(strings.ToUpper(rest[0])) {
			cfg, _, err := resolveConfig(opts)
			if err != nil {
				return err
			}
			return runExec(cfg, opts.jsonOutput, rest)
		}
		return fmt.Errorf("unknown subcommand %q (run 'tower help')", rest[0])
	}
}

func isDirectCommand(op string) bool {
	switch op {
	case "GET", "SET", "DEL", "UNLINK", "EXISTS", "MGET", "MSET", "MSETNX",
		"INCR", "DECR", "EXPIRE", "PEXPIRE", "TTL", "PTTL", "DBSIZE",
		"GETMETA", "CAS", "INCRLIMIT", "TOUCHTTL", "TOWER.MGETPTTL",
		"COMMAND", "HELLO", "TOWER.COMMIT", "TOWER.CHECKPOINT", "TOWER.TLS.RELOAD",
		"TOWER.REPL.STATS":
		return true
	}
	return strings.HasPrefix(op, "G0.") || strings.HasPrefix(op, "TOWER.")
}

func parseGlobalFlags(argv []string) (globalOpts, []string, error) {
	opts := globalOpts{
		host:      envOr("TOWER_HOST", "127.0.0.1"),
		port:      envIntOr("TOWER_PORT", 6380),
		user:      os.Getenv("TOWER_USER"),
		password:  os.Getenv("TOWER_PASSWORD"),
		tlsCA:     os.Getenv("TOWER_TLS_CA"),
		tlsCert:   os.Getenv("TOWER_TLS_CERT"),
		tlsKey:    os.Getenv("TOWER_TLS_KEY"),
		timeoutMs: 5000,
	}

	i := 0
	for i < len(argv) {
		a := argv[i]
		if !strings.HasPrefix(a, "-") || a == "-" {
			break
		}
		if a == "--" {
			i++
			break
		}
		nextVal := func() (string, error) {
			if i+1 >= len(argv) {
				return "", fmt.Errorf("flag %s requires a value", a)
			}
			i++
			return argv[i], nil
		}
		switch a {
		case "-h", "--host":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.host = v
			opts.hostSet = true
		case "-p", "--port":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			p, err := strconv.Atoi(v)
			if err != nil || p <= 0 || p > 65535 {
				return opts, nil, fmt.Errorf("invalid port %q", v)
			}
			opts.port = p
			opts.portSet = true
		case "-u", "--user":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.user = v
			opts.userSet = true
		case "-a", "--password":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.password = v
			opts.passwordSet = true
		case "--profile":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.profile = v
		case "--tls-ca":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.tlsCA = v
			opts.tlsSet = true
		case "--tls-cert":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.tlsCert = v
			opts.tlsSet = true
		case "--tls-key":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.tlsKey = v
			opts.tlsSet = true
		case "--tls-server-name":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			opts.tlsServerName = v
			opts.tlsSet = true
		case "--cluster", "-c":
			opts.clusterRouting = true
			opts.clusterSet = true
		case "--readonly":
			opts.readOnly = true
			opts.readOnlySet = true
		case "--json":
			opts.jsonOutput = true
		case "--timeout":
			v, err := nextVal()
			if err != nil {
				return opts, nil, err
			}
			ms, err := strconv.Atoi(v)
			if err != nil || ms <= 0 {
				return opts, nil, fmt.Errorf("invalid timeout ms %q", v)
			}
			opts.timeoutMs = ms
		case "--help", "--version":
			return opts, argv[i:], nil
		default:
			return opts, nil, fmt.Errorf("unknown flag %q (run 'tower help')", a)
		}
		i++
	}
	return opts, argv[i:], nil
}

func resolveConfig(opts globalOpts) (resp.Config, string, error) {
	cfg := resp.Config{
		Host:           opts.host,
		Port:           opts.port,
		User:           opts.user,
		Password:       opts.password,
		TLSCA:          opts.tlsCA,
		TLSCert:        opts.tlsCert,
		TLSKey:         opts.tlsKey,
		TLSServerName:  opts.tlsServerName,
		Timeout:        time.Duration(opts.timeoutMs) * time.Millisecond,
		ClusterRouting: opts.clusterRouting,
		ReadOnly:       opts.readOnly,
	}

	activeProfile := ""
	store, err := tower.LoadProfiles()
	if err == nil {
		targetProfile := opts.profile
		if targetProfile == "" && !opts.hostSet && !opts.portSet && store.Default != "" {
			targetProfile = store.Default
		}
		if targetProfile != "" {
			p, ok := store.Profiles[targetProfile]
			if !ok {
				if opts.profile != "" {
					return cfg, "", fmt.Errorf("profile %q not found", opts.profile)
				}
			} else {
				activeProfile = targetProfile
				cfg = p.ToConfig(time.Duration(opts.timeoutMs) * time.Millisecond)
				if opts.hostSet {
					cfg.Host = opts.host
				}
				if opts.portSet {
					cfg.Port = opts.port
				}
				if opts.userSet {
					cfg.User = opts.user
				}
				if opts.passwordSet {
					cfg.Password = opts.password
				}
				if opts.tlsSet {
					if opts.tlsCA != "" {
						cfg.TLSCA = opts.tlsCA
					}
					if opts.tlsCert != "" {
						cfg.TLSCert = opts.tlsCert
					}
					if opts.tlsKey != "" {
						cfg.TLSKey = opts.tlsKey
					}
					if opts.tlsServerName != "" {
						cfg.TLSServerName = opts.tlsServerName
					}
				}
				if opts.clusterSet {
					cfg.ClusterRouting = opts.clusterRouting
				}
				if opts.readOnlySet {
					cfg.ReadOnly = opts.readOnly
				}
			}
		}
	}
	return cfg, activeProfile, nil
}

func runExec(cfg resp.Config, jsonOut bool, args []string) error {
	res, err := resp.DoRouted(cfg, args...)
	if err != nil {
		return err
	}
	if jsonOut {
		return printJSON(map[string]any{
			"ok":         !res.Value.IsError(),
			"result":     res.Value.ToNative(),
			"kind":       res.Value.Kind,
			"latency_ms": res.LatencyMs,
			"endpoint":   res.Endpoint,
			"redirected": res.Redirected,
			"redirect":   res.Redirect,
		})
	}
	if res.Redirected {
		fmt.Fprintf(os.Stderr, "-> Redirected (%s)\n", res.Redirect)
	}
	fmt.Println(resp.FormatCLI(res.Value, 0))
	if res.Value.IsError() {
		return errors.New(res.Value.Str)
	}
	return nil
}

func runInfo(cfg resp.Config, jsonOut bool, args []string) error {
	watch := false
	intervalSec := 2
	section := ""
	raw := false

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--watch", "-w":
			watch = true
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				if n, err := strconv.Atoi(args[i+1]); err == nil && n > 0 {
					intervalSec = n
					i++
				}
			}
		case "--section", "-s":
			if i+1 >= len(args) {
				return errors.New("--section requires a name")
			}
			i++
			section = strings.ToLower(args[i])
		case "--raw":
			raw = true
		default:
			section = strings.ToLower(args[i])
		}
	}

	renderOnce := func() error {
		c, err := resp.Dial(cfg)
		if err != nil {
			return err
		}
		snap, err := tower.FetchInfo(c)
		_ = c.Close()
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(snap)
		}
		if raw {
			fmt.Print(snap.Raw)
			return nil
		}
		if section != "" {
			for _, sec := range snap.Sections {
				if strings.EqualFold(sec.Name, section) {
					fmt.Printf("# %s\n", sec.Name)
					for _, k := range sec.Order {
						fmt.Printf("  %-34s %s\n", k, sec.Fields[k])
					}
					return nil
				}
			}
			return fmt.Errorf("section %q not found", section)
		}

		fmt.Printf("TowerDB %s  (%s)\n", snap.Version, cfg.Address())
		tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintf(tw, "  Durability:\t%s\tClients:\t%d\n", snap.Durability, snap.ConnectedClients)
		fmt.Fprintf(tw, "  Keys:\t%d\tCommands:\t%d (rejected=%d)\n", snap.Keys, snap.TotalCommandsProcessed, snap.RejectedCommands)
		fmt.Fprintf(tw, "  Logical Bytes:\t%s\tRefusals:\tstorage=%d key_limit=%d\n", formatBytes(snap.LogicalBytes), snap.StorageRefusals, snap.KeyLimitRefusals)
		fmt.Fprintf(tw, "  Cache:\t%d MiB (hit=%.1f%%, hits=%d, misses=%d)\tPages R/W:\t%d / %d\n",
			snap.CacheMiB, snap.CacheHitRatePct, snap.CachePageHits, snap.CachePageMisses, snap.PagesRead, snap.PagesWritten)
		fmt.Fprintf(tw, "  Commits:\t%d\tCheckpoints:\t%d\n", snap.CommitGenerations, snap.Checkpoints)
		if snap.ReplEnabled {
			fmt.Fprintf(tw, "  Replication:\trole=%s epoch=%d isr=%d\tLSN:\tlast=%d durable=%d committed=%d\n",
				snap.ReplRole, snap.ReplEpoch, snap.ReplISRSize, snap.ReplLastLSN, snap.ReplDurableLSN, snap.ReplCommittedLSN)
		}
		if snap.ClusterEnabled {
			fmt.Fprintf(tw, "  Cluster:\tnode=%d epoch=%d leader=%v raft=%v\tTopology:\tnodes=%d parts=%d (%s)\n",
				snap.ClusterNodeID, snap.ClusterTopologyEpoch, snap.ClusterG0Leader, snap.ClusterG0Raft,
				snap.ClusterKnownNodes, snap.ClusterPartitions, snap.ClusterSlotScheme)
		}
		_ = tw.Flush()

		if len(snap.Namespaces) > 0 {
			fmt.Println("\nNamespaces:")
			ntw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
			fmt.Fprintln(ntw, "  NAME\tDURABILITY\tFLUSH_MS\tDEFAULT_TTL_MS")
			for _, ns := range snap.Namespaces {
				fmt.Fprintf(ntw, "  %s\t%s\t%d\t%d\n", ns.Name, ns.Durability, ns.FlushIntervalMs, ns.DefaultTTLMs)
			}
			_ = ntw.Flush()
		}
		if len(snap.Reactors) > 0 {
			fmt.Println("\nReactors:")
			rtw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
			fmt.Fprintln(rtw, "  OWNER\tCPU\tKEYS\tACCEPTED\tFORWARDED\tREFUSALS")
			for _, r := range snap.Reactors {
				cpu := "-"
				if r.CPU >= 0 {
					cpu = strconv.FormatInt(r.CPU, 10)
				}
				fmt.Fprintf(rtw, "  %d\t%s\t%d\t%d\t%d\t%d\n", r.Index, cpu, r.Keys, r.Accepted, r.Forwarded, r.Refusals)
			}
			_ = rtw.Flush()
		}
		return nil
	}

	if !watch {
		return renderOnce()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for {
		fmt.Print("\033[H\033[2J")
		fmt.Printf("[%s] watching every %ds (Ctrl+C to stop)\n\n", time.Now().Format("15:04:05"), intervalSec)
		if err := renderOnce(); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Duration(intervalSec) * time.Second):
		}
	}
}

func runQuery(cfg resp.Config, jsonOut bool, args []string) error {
	csvOut := false
	showProfile := false
	maxRecords := 250_000
	var sqlParts []string

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--csv":
			csvOut = true
		case "--profile":
			showProfile = true
		case "--refresh":
			// CLI runs a fresh scan per invocation already
		case "--max-records":
			if i+1 >= len(args) {
				return errors.New("--max-records requires an integer")
			}
			i++
			n, err := strconv.Atoi(args[i])
			if err != nil || n <= 0 {
				return fmt.Errorf("invalid --max-records %q", args[i])
			}
			maxRecords = n
		default:
			sqlParts = append(sqlParts, args[i])
		}
	}

	snap, err := query.ScanLive(cfg, maxRecords)
	if err != nil {
		return err
	}

	if showProfile && len(sqlParts) == 0 {
		if jsonOut {
			return printJSON(snap.Profile)
		}
		p := snap.Profile
		fmt.Printf("Dataset Profile (%d keys, %s, scanned %d node(s) in %.2f ms)\n",
			p.TotalKeys, formatBytes(p.TotalBytes), len(p.NodesQueried), snap.ScanMs)
		fmt.Printf("  Expiring: %d  |  Persistent: %d\n\n", p.ExpiringKeys, p.PersistentKeys)
		tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAMESPACE\tKEYS\tBYTES")
		for _, ns := range p.Namespaces {
			fmt.Fprintf(tw, "%s\t%d\t%s\n", ns.Label, ns.Count, formatBytes(ns.Bytes))
		}
		_ = tw.Flush()
		if len(p.JSONPaths) > 0 {
			fmt.Printf("\nDiscovered JSON paths: %s\n", strings.Join(p.JSONPaths, ", "))
		}
		return nil
	}

	sql := strings.TrimSpace(strings.Join(sqlParts, " "))
	if sql == "" {
		sql = "SELECT * FROM * LIMIT 50"
	}

	res, err := query.Execute(sql, snap, false, showProfile)
	if err != nil {
		return err
	}
	if jsonOut {
		return printJSON(res)
	}
	if csvOut {
		b, err := res.ToCSV()
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(b)
		return err
	}

	tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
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
				s := fmt.Sprint(cell)
				if len(s) > 80 {
					s = s[:77] + "..."
				}
				cells[i] = s
			}
		}
		fmt.Fprintln(tw, strings.Join(cells, "\t"))
	}
	_ = tw.Flush()
	fmt.Printf("\n(%d row(s) returned, %d matched / %d scanned across %d node(s) in %.2f ms + %.2f ms scan)\n",
		res.ReturnedRows, res.TotalMatched, res.TotalScanned, len(res.NodesQueried), res.ElapsedMs, res.ScanMs)
	return nil
}

func runConfig(cfg resp.Config, jsonOut bool, pattern string) error {
	c, err := resp.Dial(cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	conf, err := tower.FetchConfig(c, pattern)
	if err != nil {
		return err
	}
	if jsonOut {
		return printJSON(conf)
	}
	keys := make([]string, 0, len(conf))
	for k := range conf {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	for _, k := range keys {
		fmt.Fprintf(tw, "%s\t%s\n", k, conf[k])
	}
	return tw.Flush()
}

func runCluster(cfg resp.Config, jsonOut bool, args []string) error {
	if len(args) == 0 {
		args = []string{"status"}
	}
	sub := strings.ToLower(args[0])
	rest := args[1:]

	switch sub {
	case "status":
		topo, err := tower.FetchTopology(cfg)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(topo)
		}
		alive := 0
		for _, n := range topo.Nodes {
			if n.Alive {
				alive++
			}
		}
		fmt.Printf("Cluster Status (epoch=%d, scheme=%s, slots=%d, partitions=%d, rf=%d, nodes=%d/%d alive)\n\n",
			topo.TopologyEpoch, topo.Scheme, topo.Slots, len(topo.Partitions), topo.RF, alive, len(topo.Nodes))

		tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NODE\tENDPOINT\tREPL_PORT\tCORES\tSTATUS")
		for _, n := range topo.Nodes {
			st := "DEAD"
			if n.Alive {
				st = "ALIVE"
			}
			fmt.Fprintf(tw, "%d\t%s:%d\t%d\t%d\t%s\n", n.NodeID, n.Host, n.ClientPort, n.ReplPort, n.OwnerCores, st)
		}
		_ = tw.Flush()

		fmt.Println("\nPartitions:")
		ptw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintln(ptw, "PID\tSLOTS\tPRIMARY\tEPOCH\tISR\tREPLICAS")
		for _, p := range topo.Partitions {
			fmt.Fprintf(ptw, "%d\t%d-%d\t%d:%d\t%d\t%v\t%v\n",
				p.PartitionID, p.SlotStart, p.SlotEnd, p.PrimaryNode, p.OwnerCore, p.Epoch, p.ISR, p.Replicas)
		}
		return ptw.Flush()

	case "info":
		return runExec(cfg, jsonOut, []string{"CLUSTER", "INFO"})
	case "nodes":
		return runExec(cfg, jsonOut, []string{"CLUSTER", "NODES"})
	case "slots":
		return runExec(cfg, jsonOut, []string{"CLUSTER", "SLOTS"})
	case "keyslot":
		if len(rest) != 1 {
			return errors.New("usage: tower cluster keyslot <KEY>")
		}
		return runExec(cfg, jsonOut, []string{"CLUSTER", "KEYSLOT", rest[0]})
	case "add-replica":
		if len(rest) != 2 {
			return errors.New("usage: tower cluster add-replica <PID> <NODE_ID>")
		}
		pid, err := parseUint32(rest[0], "PID")
		if err != nil {
			return err
		}
		nid, err := strconv.Atoi(rest[1])
		if err != nil {
			return fmt.Errorf("invalid NODE_ID: %s", rest[1])
		}
		reply, err := tower.ClusterAddReplica(cfg, pid, nid)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "partition_id": pid, "node_id": nid, "reply": reply})
		}
		fmt.Printf("add-replica part=%d node=%d reply=%s\n", pid, nid, reply)
		return nil
	case "remove-replica":
		if len(rest) != 2 {
			return errors.New("usage: tower cluster remove-replica <PID> <NODE_ID>")
		}
		pid, err := parseUint32(rest[0], "PID")
		if err != nil {
			return err
		}
		nid, err := strconv.Atoi(rest[1])
		if err != nil {
			return fmt.Errorf("invalid NODE_ID: %s", rest[1])
		}
		reply, err := tower.ClusterRemoveReplica(cfg, pid, nid)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "partition_id": pid, "node_id": nid, "reply": reply})
		}
		fmt.Printf("remove-replica part=%d node=%d reply=%s\n", pid, nid, reply)
		return nil
	case "rebalance":
		if len(rest) < 2 || len(rest) > 4 {
			return errors.New("usage: tower cluster rebalance <PID> <NEW_PRIMARY> [OWNER_CORE] [FORCE]")
		}
		pid, err := parseUint32(rest[0], "PID")
		if err != nil {
			return err
		}
		np, err := strconv.Atoi(rest[1])
		if err != nil {
			return fmt.Errorf("invalid NEW_PRIMARY: %s", rest[1])
		}
		var core uint32
		force := false
		for _, tok := range rest[2:] {
			if strings.EqualFold(tok, "FORCE") || tok == "--force" {
				force = true
			} else {
				c, err := parseUint32(tok, "OWNER_CORE")
				if err != nil {
					return err
				}
				core = c
			}
		}
		epoch, err := tower.ClusterRebalance(cfg, pid, np, core, force)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "partition_id": pid, "new_primary": np, "owner_core": core, "epoch": epoch})
		}
		fmt.Printf("rebalance part=%d primary=%d:%d epoch=%s\n", pid, np, core, epoch)
		return nil
	case "failover":
		if len(rest) < 2 || len(rest) > 3 {
			return errors.New("usage: tower cluster failover <PID> <NEW_PRIMARY> [NOW_MS|FORCE]")
		}
		pid, err := parseUint32(rest[0], "PID")
		if err != nil {
			return err
		}
		np, err := strconv.Atoi(rest[1])
		if err != nil {
			return fmt.Errorf("invalid NEW_PRIMARY: %s", rest[1])
		}
		force := false
		var nowMs uint64
		if len(rest) == 3 {
			if strings.EqualFold(rest[2], "FORCE") || rest[2] == "--force" {
				force = true
			} else {
				v, err := strconv.ParseUint(rest[2], 10, 64)
				if err != nil {
					return fmt.Errorf("invalid failover option: %s", rest[2])
				}
				nowMs = v
			}
		}
		epoch, err := tower.ClusterFailover(cfg, pid, np, force, nowMs)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "partition_id": pid, "new_primary": np, "epoch": epoch})
		}
		fmt.Printf("failover part=%d primary=%d epoch=%s\n", pid, np, epoch)
		return nil
	case "drain":
		if len(rest) != 1 {
			return errors.New("usage: tower cluster drain <NODE_ID>")
		}
		nid, err := strconv.Atoi(rest[0])
		if err != nil {
			return fmt.Errorf("invalid NODE_ID: %s", rest[0])
		}
		moves, err := tower.ClusterDrain(cfg, nid)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "node_id": nid, "moved": len(moves), "moves": moves})
		}
		if len(moves) == 0 {
			fmt.Printf("drain node=%d moved=0\n", nid)
			return nil
		}
		for _, m := range moves {
			fmt.Printf("drained part=%d from=%d to=%d epoch=%s\n", m.PartitionID, m.FromNode, m.ToNode, m.Epoch)
		}
		return nil
	case "split":
		if len(rest) < 1 || len(rest) > 2 {
			return errors.New("usage: tower cluster split <SRC_PID> [SPLIT_SLOT]")
		}
		pid, err := parseUint32(rest[0], "SRC_PID")
		if err != nil {
			return err
		}
		var splitSlot *uint32
		if len(rest) == 2 {
			s, err := parseUint32(rest[1], "SPLIT_SLOT")
			if err != nil {
				return err
			}
			splitSlot = &s
		}
		newPart, err := tower.ClusterSplit(cfg, pid, splitSlot)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "src_partition": pid, "new_partition": newPart})
		}
		fmt.Printf("split src_part=%d new_part=%s\n", pid, newPart)
		return nil
	case "migrate-slots":
		if len(rest) != 4 {
			return errors.New("usage: tower cluster migrate-slots <SRC_PID> <DST_PID> <SLOT_LO> <SLOT_HI>")
		}
		src, err := parseUint32(rest[0], "SRC_PID")
		if err != nil {
			return err
		}
		dst, err := parseUint32(rest[1], "DST_PID")
		if err != nil {
			return err
		}
		lo, err := parseUint32(rest[2], "SLOT_LO")
		if err != nil {
			return err
		}
		hi, err := parseUint32(rest[3], "SLOT_HI")
		if err != nil {
			return err
		}
		res, err := tower.ClusterMigrateSlots(cfg, src, dst, lo, hi)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(res)
		}
		fmt.Printf("migrate-slots src_part=%d dst_part=%d slots=%d-%d frames=%d imported=%d pruned=%d\n",
			res.SrcPartition, res.DstPartition, res.SlotLo, res.SlotHi, res.Frames, res.Imported, res.Pruned)
		return nil
	case "configure-ns":
		if len(rest) != 4 {
			return errors.New("usage: tower cluster configure-ns <NAME> <durable|periodic|async> <FLUSH_MS> <DEFAULT_TTL_MS>")
		}
		flushMs, err := strconv.ParseUint(rest[2], 10, 64)
		if err != nil {
			return fmt.Errorf("invalid FLUSH_MS: %s", rest[2])
		}
		ttlMs, err := strconv.ParseUint(rest[3], 10, 64)
		if err != nil {
			return fmt.Errorf("invalid DEFAULT_TTL_MS: %s", rest[3])
		}
		reply, err := tower.ClusterConfigureNamespace(cfg, rest[0], rest[1], flushMs, ttlMs)
		if err != nil {
			return err
		}
		if jsonOut {
			return printJSON(map[string]any{"ok": true, "name": rest[0], "durability": rest[1], "flush_interval_ms": flushMs, "default_ttl_ms": ttlMs, "reply": reply})
		}
		fmt.Printf("configure-ns name=%s durability=%s flush_ms=%d default_ttl_ms=%d reply=%s\n", rest[0], rest[1], flushMs, ttlMs, reply)
		return nil
	default:
		return fmt.Errorf("unknown cluster subcommand %q", sub)
	}
}

func runProfile(opts globalOpts, args []string) error {
	store, err := tower.LoadProfiles()
	if err != nil {
		return err
	}
	if len(args) == 0 {
		args = []string{"list"}
	}
	sub := strings.ToLower(args[0])
	rest := args[1:]

	switch sub {
	case "list", "ls":
		list := store.ListPublic()
		if opts.jsonOutput {
			return printJSON(map[string]any{"profiles": list, "default": store.Default, "path": tower.ProfilesPath()})
		}
		if len(list) == 0 {
			fmt.Println("No saved profiles. Add one with: tower profile add <name> --host 127.0.0.1 --port 6380")
			return nil
		}
		tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "DEFAULT\tNAME\tENDPOINT\tAUTH\tTLS\tCLUSTER")
		for _, p := range list {
			def := ""
			if p.IsDefault {
				def = "*"
			}
			auth := "-"
			if p.User != "" {
				auth = p.User
			} else if p.HasPassword {
				auth = "(password)"
			}
			tls := "tcp"
			if p.TLSEnabled {
				tls = "tls1.3"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s:%d\t%s\t%s\t%v\n", def, p.Name, p.Host, p.Port, auth, tls, p.ClusterRouting)
		}
		return tw.Flush()

	case "add", "set":
		if len(rest) < 1 {
			return errors.New("usage: tower profile add <NAME> [--host H] [--port P] [--user U] [--password PW] [--tls-ca ...] [--tls-cert ...] [--tls-key ...] [--cluster] [--default]")
		}
		name := rest[0]
		p := tower.Profile{
			Name:           name,
			Host:           opts.host,
			Port:           opts.port,
			User:           opts.user,
			Password:       opts.password,
			TLSCA:          opts.tlsCA,
			TLSCert:        opts.tlsCert,
			TLSKey:         opts.tlsKey,
			TLSServerName:  opts.tlsServerName,
			ClusterRouting: opts.clusterRouting,
			ReadOnly:       opts.readOnly,
		}
		setDefault := false
		for i := 1; i < len(rest); i++ {
			next := func() (string, error) {
				if i+1 >= len(rest) {
					return "", fmt.Errorf("flag %s requires a value", rest[i])
				}
				i++
				return rest[i], nil
			}
			switch rest[i] {
			case "-h", "--host":
				v, err := next()
				if err != nil {
					return err
				}
				p.Host = v
			case "-p", "--port":
				v, err := next()
				if err != nil {
					return err
				}
				port, err := strconv.Atoi(v)
				if err != nil || port <= 0 || port > 65535 {
					return fmt.Errorf("invalid port %q", v)
				}
				p.Port = port
			case "-u", "--user":
				v, err := next()
				if err != nil {
					return err
				}
				p.User = v
			case "-a", "--password":
				v, err := next()
				if err != nil {
					return err
				}
				p.Password = v
			case "--tls-ca":
				v, err := next()
				if err != nil {
					return err
				}
				p.TLSCA = v
			case "--tls-cert":
				v, err := next()
				if err != nil {
					return err
				}
				p.TLSCert = v
			case "--tls-key":
				v, err := next()
				if err != nil {
					return err
				}
				p.TLSKey = v
			case "--description":
				v, err := next()
				if err != nil {
					return err
				}
				p.Description = v
			case "--cluster":
				p.ClusterRouting = true
			case "--readonly":
				p.ReadOnly = true
			case "--default":
				setDefault = true
			default:
				return fmt.Errorf("unknown profile add option %q", rest[i])
			}
		}
		store.Profiles[name] = p
		if setDefault || store.Default == "" {
			store.Default = name
		}
		if err := store.Save(); err != nil {
			return err
		}
		if opts.jsonOutput {
			return printJSON(map[string]any{"ok": true, "name": name, "default": store.Default})
		}
		fmt.Printf("saved profile %q (%s:%d)\n", name, p.Host, p.Port)
		return nil

	case "use", "default":
		if len(rest) != 1 {
			return errors.New("usage: tower profile use <NAME>")
		}
		if _, ok := store.Profiles[rest[0]]; !ok {
			return fmt.Errorf("profile %q not found", rest[0])
		}
		store.Default = rest[0]
		if err := store.Save(); err != nil {
			return err
		}
		fmt.Printf("default profile set to %q\n", rest[0])
		return nil

	case "remove", "rm", "delete":
		if len(rest) != 1 {
			return errors.New("usage: tower profile remove <NAME>")
		}
		if _, ok := store.Profiles[rest[0]]; !ok {
			return fmt.Errorf("profile %q not found", rest[0])
		}
		delete(store.Profiles, rest[0])
		if store.Default == rest[0] {
			store.Default = ""
		}
		if err := store.Save(); err != nil {
			return err
		}
		fmt.Printf("removed profile %q\n", rest[0])
		return nil

	case "show":
		if len(rest) != 1 {
			return errors.New("usage: tower profile show <NAME>")
		}
		for _, p := range store.ListPublic() {
			if p.Name == rest[0] {
				return printJSON(p)
			}
		}
		return fmt.Errorf("profile %q not found", rest[0])
	default:
		return fmt.Errorf("unknown profile subcommand %q", sub)
	}
}

func runUI(opts globalOpts, args []string) error {
	listen := "127.0.0.1:8080"
	openBrowser := false

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--listen", "-l":
			if i+1 >= len(args) {
				return errors.New("--listen requires host:port")
			}
			i++
			listen = args[i]
		case "--open":
			openBrowser = true
		default:
			return fmt.Errorf("unknown ui flag %q", args[i])
		}
	}

	cfg, activeProfile, err := resolveConfig(opts)
	if err != nil {
		return err
	}
	assets, err := ui.Assets()
	if err != nil {
		return fmt.Errorf("load embedded UI assets: %w", err)
	}

	studio := server.New(cfg, activeProfile, assets)
	httpServer := &http.Server{
		Addr:              listen,
		Handler:           studio.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	url := "http://" + listen
	if strings.HasPrefix(listen, ":") {
		url = "http://127.0.0.1" + listen
	}
	fmt.Printf("TowerDB Studio listening on %s (target: %s)\n", url, cfg.Address())

	if openBrowser {
		go openURL(url)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return httpServer.Shutdown(shutCtx)
	}
}

func openURL(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", url)
	case "linux":
		cmd = exec.Command("xdg-open", url)
	case "windows":
		cmd = exec.Command("cmd", "/c", "start", url)
	default:
		return
	}
	_ = cmd.Start()
}

func parseUint32(s, label string) (uint32, error) {
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %s", label, s)
	}
	return uint32(v), nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func printUsage() {
	fmt.Print(`tower — Unified CLI & Studio UI for TowerDB

Usage:
  tower [global flags] [subcommand] [args...]

Global Flags:
  -h, --host HOST          Target host (default: 127.0.0.1 or $TOWER_HOST)
  -p, --port PORT          Target port (default: 6380 or $TOWER_PORT)
  -u, --user USER          ACL username for 2-arg AUTH (or $TOWER_USER)
  -a, --password PASS      Password for AUTH (or $TOWER_PASSWORD)
      --profile NAME       Load saved connection profile
      --tls-ca FILE        TLS 1.3 CA certificate path
      --tls-cert FILE      Client mTLS certificate path
      --tls-key FILE       Client mTLS private key path
  -c, --cluster            Auto-follow -MOVED / -ASK / -TRYAGAIN cluster redirects
      --readonly           Enable READONLY replica reads
      --json               Emit machine-readable JSON output
      --timeout MS         Socket timeout in milliseconds (default: 5000)

Subcommands:
  repl                     Start interactive RESP REPL (also default when no subcommand is given)
  ui [--listen ADDR] [--open]
                           Launch the embedded TowerDB Studio Web UI (default: 127.0.0.1:8080)
  ping [msg]               Ping the target TowerDB node
  exec <CMD> [args...]     Execute any raw RESP command
  info [--watch [sec]] [--section NAME] [--raw]
                           Show structured server, storage, namespace, reactor, and cluster telemetry
  query "<SQL>" [--csv] [--profile] [--max-records N]
                           Run SQL-like TowerQL queries (SELECT/SHOW/DESCRIBE/WHERE/GROUP BY/JSON $.path) across live records
  namespaces               List all configured & live namespaces (alias for SHOW NAMESPACES)
  describe <namespace>     Inspect inferred JSON field schema & stats for a namespace (alias for DESCRIBE)
  config [pattern]         Run CONFIG GET <pattern>
  cluster <subcommand>     Cluster topology & admin:
                             status | info | nodes | slots | keyslot <key>
                             add-replica <pid> <node> | remove-replica <pid> <node>
                             rebalance <pid> <node> [core] [FORCE]
                             failover <pid> <node> [now_ms|FORCE]
                             drain <node> | split <src_pid> [slot]
                             migrate-slots <src_pid> <dst_pid> <lo> <hi>
  backup <out-file>        Online TOWER.BACKUP.EXPORT -> fsync'd TWRBAK01 archive
  restore <in-file>        Validate & restore TWRBAK01 archive via TOWER.BACKUP.IMPORT
  maintenance <action>     Run commit | checkpoint [routing-key] | tls-reload
  profile <subcommand>     Manage saved profiles: list | add | use | remove | show
  <KV/AdTech cmd> ...      Direct passthrough for GET, SET, DEL, MGET, GETMETA, CAS, INCRLIMIT, TOUCHTTL, etc.
`)
}
