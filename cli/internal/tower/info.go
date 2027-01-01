// SPDX-License-Identifier: BUSL-1.1
package tower

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/towerdb/tower-cli/internal/resp"
)

// NamespacePolicy represents one parsed namespace_<name> line from INFO.
type NamespacePolicy struct {
	Name            string `json:"name"`
	Durability      string `json:"durability"`
	FlushIntervalMs int64  `json:"flush_interval_ms"`
	DefaultTTLMs    int64  `json:"default_ttl_ms"`
}

// ReactorMetrics groups per-reactor counters (reactor_N_*).
type ReactorMetrics struct {
	Index    int               `json:"index"`
	Fields   map[string]string `json:"fields"`
	CPU      int64             `json:"cpu"`
	Keys     int64             `json:"keys"`
	Accepted int64             `json:"accepted"`
	Forwarded int64            `json:"forwarded"`
	Refusals int64             `json:"storage_refusals"`
}

// InfoSection is one "# Section" block from INFO.
type InfoSection struct {
	Name   string            `json:"name"`
	Fields map[string]string `json:"fields"`
	Order  []string          `json:"order"`
}

// InfoSnapshot holds structured TowerDB INFO telemetry.
type InfoSnapshot struct {
	Raw        string            `json:"raw"`
	Fields     map[string]string `json:"fields"`
	Sections   []InfoSection     `json:"sections"`
	Namespaces []NamespacePolicy `json:"namespaces"`
	Reactors   []ReactorMetrics  `json:"reactors"`

	// Derived high-level KPIs
	Version                 string  `json:"version"`
	Durability              string  `json:"durability"`
	ReadOnly                bool    `json:"read_only"`
	RecoveryID              string  `json:"recovery_id,omitempty"`
	NativeMTLS              bool    `json:"native_mtls"`
	ClusterEnabled          bool    `json:"cluster_enabled"`
	ClusterNodeID           int64   `json:"cluster_node_id"`
	ClusterG0Voter          int64   `json:"cluster_g0_voter"`
	ClusterG0Leader         bool    `json:"cluster_g0_leader"`
	ClusterG0Raft           bool    `json:"cluster_g0_raft"`
	ClusterAutoFailover     bool    `json:"cluster_auto_failover"`
	ClusterTopologyEpoch    int64   `json:"cluster_topology_epoch"`
	ClusterKnownNodes       int64   `json:"cluster_known_nodes"`
	ClusterPartitions       int64   `json:"cluster_partitions"`
	ClusterSlotScheme       string  `json:"cluster_slot_scheme,omitempty"`
	ConnectedClients        int64   `json:"connected_clients"`
	TotalCommandsProcessed  int64   `json:"total_commands_processed"`
	RejectedCommands        int64   `json:"rejected_commands"`
	StorageRefusals         int64   `json:"storage_refusals"`
	KeyLimitRefusals        int64   `json:"key_limit_refusals"`
	Keys                    int64   `json:"keys"`
	KeyLimitPerShard        int64   `json:"key_limit_per_shard"`
	LogicalBytes            int64   `json:"logical_bytes"`
	CacheMiB                int64   `json:"cache_mib"`
	CachePageHits           int64   `json:"cache_page_hits"`
	CachePageMisses         int64   `json:"cache_page_misses"`
	CacheHitRatePct         float64 `json:"cache_hit_rate_pct"`
	PagesRead               int64   `json:"pages_read"`
	PagesWritten            int64   `json:"pages_written"`
	CommitGenerations       int64   `json:"commit_generations"`
	Checkpoints             int64   `json:"checkpoints"`
	RingEnabled             bool    `json:"ring_enabled"`
	ReactorEnabled          bool    `json:"reactor_enabled"`
	Shards                  int64   `json:"shards"`
	ReactorQueueDepth       int64   `json:"reactor_queue_depth"`
	ReactorQueuePeak        int64   `json:"reactor_queue_peak"`
	HardwareCRC32C          bool    `json:"hardware_crc32c"`
	ReplEnabled             bool    `json:"repl_enabled"`
	ReplRole                string  `json:"repl_role,omitempty"`
	ReplEpoch               int64   `json:"repl_epoch"`
	ReplLastLSN             int64   `json:"repl_last_lsn"`
	ReplDurableLSN          int64   `json:"repl_durable_lsn"`
	ReplCommittedLSN        int64   `json:"repl_committed_lsn"`
	ReplISRSize             int64   `json:"repl_isr_size"`
	ReplConnectedPeers      int64   `json:"repl_connected_peers"`
	ReplTransportTLS        bool    `json:"repl_transport_tls"`
}

// ParseInfo parses raw TowerDB INFO output into structured fields, sections, namespaces, and reactors.
func ParseInfo(raw string) InfoSnapshot {
	snap := InfoSnapshot{
		Raw:        raw,
		Fields:     make(map[string]string),
		Sections:   []InfoSection{},
		Namespaces: []NamespacePolicy{},
		Reactors:   []ReactorMetrics{},
	}

	curSection := InfoSection{Name: "General", Fields: make(map[string]string), Order: []string{}}
	hasGeneral := false
	reactorMap := make(map[int]*ReactorMetrics)

	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			if len(curSection.Order) > 0 || hasGeneral {
				snap.Sections = append(snap.Sections, curSection)
			}
			name := strings.TrimSpace(strings.TrimPrefix(line, "#"))
			if name == "" {
				name = "General"
			}
			curSection = InfoSection{Name: name, Fields: make(map[string]string), Order: []string{}}
			hasGeneral = true
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		snap.Fields[k] = v
		curSection.Fields[k] = v
		curSection.Order = append(curSection.Order, k)

		if strings.HasPrefix(k, "namespace_") {
			ns := parseNamespaceLine(strings.TrimPrefix(k, "namespace_"), v)
			snap.Namespaces = append(snap.Namespaces, ns)
		} else if strings.HasPrefix(k, "reactor_") {
			if idx, metric, ok := parseReactorMetricKey(k); ok {
				rm := reactorMap[idx]
				if rm == nil {
					rm = &ReactorMetrics{Index: idx, Fields: make(map[string]string), CPU: -1}
					reactorMap[idx] = rm
				}
				rm.Fields[metric] = v
				switch metric {
				case "cpu":
					rm.CPU = atoi64(v)
				case "keys":
					rm.Keys = atoi64(v)
				case "accepted":
					rm.Accepted = atoi64(v)
				case "forwarded":
					rm.Forwarded = atoi64(v)
				case "storage_refusals":
					rm.Refusals = atoi64(v)
				}
			}
		}
	}
	if len(curSection.Order) > 0 {
		snap.Sections = append(snap.Sections, curSection)
	}

	sort.Slice(snap.Namespaces, func(i, j int) bool {
		return snap.Namespaces[i].Name < snap.Namespaces[j].Name
	})

	if len(reactorMap) > 0 {
		indices := make([]int, 0, len(reactorMap))
		for idx := range reactorMap {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		for _, idx := range indices {
			snap.Reactors = append(snap.Reactors, *reactorMap[idx])
		}
	}

	f := snap.Fields
	snap.Version = f["towerdb_version"]
	snap.Durability = f["durability"]
	snap.ReadOnly = f["read_only"] == "1"
	snap.RecoveryID = f["recovery_id"]
	snap.NativeMTLS = f["native_mtls"] == "1"
	snap.ClusterEnabled = f["cluster_enabled"] == "1"
	snap.ClusterNodeID = atoi64(f["cluster_node_id"])
	snap.ClusterG0Voter = atoi64(f["cluster_g0_voter"])
	snap.ClusterG0Leader = f["cluster_g0_leader"] == "1"
	snap.ClusterG0Raft = f["cluster_g0_raft"] == "1"
	snap.ClusterAutoFailover = f["cluster_auto_failover"] == "1"
	snap.ClusterTopologyEpoch = atoi64(f["cluster_topology_epoch"])
	snap.ClusterKnownNodes = atoi64(f["cluster_known_nodes"])
	snap.ClusterPartitions = atoi64(f["cluster_partitions"])
	snap.ClusterSlotScheme = f["cluster_slot_scheme"]
	snap.ConnectedClients = atoi64(f["connected_clients"])
	snap.TotalCommandsProcessed = atoi64(f["total_commands_processed"])
	snap.RejectedCommands = atoi64(f["rejected_commands"])
	snap.StorageRefusals = atoi64(f["storage_refusals"])
	snap.KeyLimitRefusals = atoi64(f["key_limit_refusals"])
	snap.Keys = atoi64(f["keys"])
	snap.KeyLimitPerShard = atoi64(f["key_limit_per_shard"])
	snap.LogicalBytes = atoi64(f["logical_bytes"])
	snap.CacheMiB = atoi64(f["cache_mib"])
	snap.CachePageHits = atoi64(f["cache_page_hits"])
	snap.CachePageMisses = atoi64(f["cache_page_misses"])
	if totalCache := snap.CachePageHits + snap.CachePageMisses; totalCache > 0 {
		snap.CacheHitRatePct = float64(snap.CachePageHits) * 100.0 / float64(totalCache)
	}
	snap.PagesRead = atoi64(f["pages_read"])
	snap.PagesWritten = atoi64(f["pages_written"])
	snap.CommitGenerations = atoi64(f["commit_generations"])
	snap.Checkpoints = atoi64(f["checkpoints"])
	snap.RingEnabled = f["ring"] == "1"
	snap.ReactorEnabled = f["reactor"] == "1"
	snap.Shards = atoi64(f["shards"])
	if snap.Shards == 0 && len(snap.Reactors) > 0 {
		snap.Shards = int64(len(snap.Reactors))
	}
	snap.ReactorQueueDepth = atoi64(f["reactor_queue_depth"])
	snap.ReactorQueuePeak = atoi64(f["reactor_queue_peak"])
	snap.HardwareCRC32C = f["hardware_crc32c"] == "1"
	snap.ReplEnabled = f["repl_enabled"] == "1"
	snap.ReplRole = f["repl_role"]
	snap.ReplEpoch = atoi64(f["repl_epoch"])
	snap.ReplLastLSN = atoi64(f["repl_last_lsn"])
	snap.ReplDurableLSN = atoi64(f["repl_durable_lsn"])
	snap.ReplCommittedLSN = atoi64(f["repl_committed_lsn"])
	snap.ReplISRSize = atoi64(f["repl_isr_size"])
	snap.ReplConnectedPeers = atoi64(f["repl_connected_peers"])
	snap.ReplTransportTLS = f["repl_transport_tls"] == "1"

	return snap
}

func parseNamespaceLine(name, value string) NamespacePolicy {
	ns := NamespacePolicy{Name: name}
	for _, part := range strings.Split(value, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "durability":
			ns.Durability = v
		case "flush_interval_ms":
			ns.FlushIntervalMs = atoi64(v)
		case "default_ttl_ms":
			ns.DefaultTTLMs = atoi64(v)
		}
	}
	return ns
}

func parseReactorMetricKey(k string) (int, string, bool) {
	rest := strings.TrimPrefix(k, "reactor_")
	idxStr, metric, ok := strings.Cut(rest, "_")
	if !ok || idxStr == "" || metric == "" {
		return 0, "", false
	}
	idx, err := strconv.Atoi(idxStr)
	if err != nil || idx < 0 {
		return 0, "", false
	}
	return idx, metric, true
}

func atoi64(s string) int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return n
}

// FetchInfo connects and parses INFO from a TowerDB node.
func FetchInfo(c *resp.Client) (InfoSnapshot, error) {
	val, err := c.Do("INFO")
	if err != nil {
		return InfoSnapshot{}, err
	}
	if val.IsError() {
		return InfoSnapshot{}, fmt.Errorf("INFO failed: %s", val.Str)
	}
	return ParseInfo(val.Str), nil
}

// FetchConfig runs CONFIG GET <pattern> and returns an ordered key-value map.
func FetchConfig(c *resp.Client, pattern string) (map[string]string, error) {
	if pattern == "" {
		pattern = "*"
	}
	val, err := c.Do("CONFIG", "GET", pattern)
	if err != nil {
		return nil, err
	}
	if val.IsError() {
		return nil, fmt.Errorf("CONFIG GET failed: %s", val.Str)
	}
	out := make(map[string]string)
	for i := 0; i+1 < len(val.Array); i += 2 {
		out[val.Array[i].PlainString()] = val.Array[i+1].PlainString()
	}
	return out, nil
}
