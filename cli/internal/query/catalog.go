// SPDX-License-Identifier: BUSL-1.1
package query

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/towerdb/tower-cli/internal/tower"
)

// FieldSchema describes an inferred JSON field inside a namespace.
type FieldSchema struct {
	Path          string   `json:"path"`
	Types         []string `json:"types"`
	Count         int64    `json:"count"`
	PresencePct   float64  `json:"presence_pct"`
	DistinctCount int      `json:"distinct_count"`
	SampleValues  []string `json:"sample_values"`
	MinNum        *float64 `json:"min_num,omitempty"`
	MaxNum        *float64 `json:"max_num,omitempty"`
}

// NamespaceSummary merges configured policy metadata with live key statistics and inferred schema.
type NamespaceSummary struct {
	Name            string        `json:"name"`
	Configured      bool          `json:"configured"`
	Durability      string        `json:"durability,omitempty"`
	FlushIntervalMs int64         `json:"flush_interval_ms"`
	DefaultTTLMs    int64         `json:"default_ttl_ms"`
	Keys            int64         `json:"keys"`
	Bytes           int64         `json:"bytes"`
	AvgBytes        float64       `json:"avg_bytes"`
	ExpiringKeys    int64         `json:"expiring_keys"`
	PersistentKeys  int64         `json:"persistent_keys"`
	ValueTypes      []BucketCount `json:"value_types"`
	Fields          []FieldSchema `json:"fields"`
}

// DatabaseSummary describes the logical TowerDB database (db0).
type DatabaseSummary struct {
	Name           string `json:"name"`
	Index          int    `json:"index"`
	Mode           string `json:"mode"`
	Durability     string `json:"durability"`
	Keys           int64  `json:"keys"`
	Bytes          int64  `json:"bytes"`
	NamespaceCount int    `json:"namespace_count"`
	Shards         int64  `json:"shards"`
	Partitions     int    `json:"partitions"`
	Nodes          int    `json:"nodes"`
}

// Catalog represents the complete database/namespace/schema catalog.
type Catalog struct {
	Database     DatabaseSummary    `json:"database"`
	Namespaces   []NamespaceSummary `json:"namespaces"`
	NodesQueried []string           `json:"nodes_queried"`
	ScannedAtMs  int64              `json:"scanned_at_ms"`
	Truncated    bool               `json:"truncated"`
}

// BuildCatalog combines live scanned records with server INFO / Group 0 namespace policies.
func BuildCatalog(snap *Snapshot, info *tower.InfoSnapshot, topo *tower.G0Topology) *Catalog {
	type fieldAcc struct {
		types    map[string]struct{}
		count    int64
		distinct map[string]struct{}
		samples  []string
		hasNum   bool
		minNum   float64
		maxNum   float64
	}
	type nsAcc struct {
		summary    NamespaceSummary
		typeCounts map[string]int64
		fields     map[string]*fieldAcc
		jsonCount  int64
	}

	nsMap := make(map[string]*nsAcc)
	getNS := func(name string) *nsAcc {
		a := nsMap[name]
		if a == nil {
			a = &nsAcc{
				summary: NamespaceSummary{
					Name:       name,
					ValueTypes: []BucketCount{},
					Fields:     []FieldSchema{},
				},
				typeCounts: make(map[string]int64),
				fields:     make(map[string]*fieldAcc),
			}
			nsMap[name] = a
		}
		return a
	}

	// Merge configured policies from INFO and G0.TOPOLOGY first so empty configured namespaces still appear.
	if info != nil {
		for _, p := range info.Namespaces {
			a := getNS(p.Name)
			a.summary.Configured = true
			a.summary.Durability = p.Durability
			a.summary.FlushIntervalMs = p.FlushIntervalMs
			a.summary.DefaultTTLMs = p.DefaultTTLMs
		}
	}
	if topo != nil {
		for _, p := range topo.Namespaces {
			a := getNS(p.Name)
			a.summary.Configured = true
			a.summary.Durability = p.Durability
			a.summary.FlushIntervalMs = p.FlushIntervalMs
			a.summary.DefaultTTLMs = p.DefaultTTLMs
		}
	}

	var totalBytes int64
	for i := range snap.Records {
		r := &snap.Records[i]
		totalBytes += r.Bytes
		nsName := r.Namespace
		if nsName == "" {
			nsName = "(default)"
		}
		a := getNS(nsName)
		a.summary.Keys++
		a.summary.Bytes += r.Bytes
		if r.TTLMs < 0 {
			a.summary.PersistentKeys++
		} else {
			a.summary.ExpiringKeys++
		}
		a.typeCounts[r.ValueType]++

		if r.ValueType == "json" && a.jsonCount < 2000 {
			a.jsonCount++
			if parsed := r.ParsedJSON(); parsed != nil {
				inspectJSONObject("$", parsed, 0, func(path, typ string, val any) {
					fa := a.fields[path]
					if fa == nil {
						fa = &fieldAcc{
							types:    make(map[string]struct{}),
							distinct: make(map[string]struct{}),
						}
						a.fields[path] = fa
					}
					fa.types[typ] = struct{}{}
					fa.count++
					sval := formatSampleValue(val)
					if len(fa.distinct) < 500 {
						fa.distinct[sval] = struct{}{}
					}
					if len(fa.samples) < 3 && !sliceContains(fa.samples, sval) {
						fa.samples = append(fa.samples, sval)
					}
					if f, ok := val.(float64); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
						if !fa.hasNum {
							fa.hasNum = true
							fa.minNum = f
							fa.maxNum = f
						} else {
							if f < fa.minNum {
								fa.minNum = f
							}
							if f > fa.maxNum {
								fa.maxNum = f
							}
						}
					}
				})
			}
		}
	}

	namespaces := make([]NamespaceSummary, 0, len(nsMap))
	for _, a := range nsMap {
		if a.summary.Keys > 0 {
			a.summary.AvgBytes = math.Round((float64(a.summary.Bytes)/float64(a.summary.Keys))*100) / 100
		}
		for vt, cnt := range a.typeCounts {
			a.summary.ValueTypes = append(a.summary.ValueTypes, BucketCount{Label: vt, Count: cnt})
		}
		sort.Slice(a.summary.ValueTypes, func(i, j int) bool {
			return a.summary.ValueTypes[i].Count > a.summary.ValueTypes[j].Count
		})

		denom := a.summary.Keys
		if a.jsonCount > 0 && a.jsonCount < denom {
			// If >2000 records, presence_pct is computed over the sampled JSON records.
			denom = a.jsonCount
		}
		for path, fa := range a.fields {
			types := make([]string, 0, len(fa.types))
			for t := range fa.types {
				types = append(types, t)
			}
			sort.Strings(types)
			pct := 0.0
			if denom > 0 {
				pct = math.Round((float64(fa.count)*100.0/float64(denom))*10) / 10
				if pct > 100 {
					pct = 100
				}
			}
			fs := FieldSchema{
				Path:          path,
				Types:         types,
				Count:         fa.count,
				PresencePct:   pct,
				DistinctCount: len(fa.distinct),
				SampleValues:  fa.samples,
			}
			if fa.hasNum {
				mn, mx := fa.minNum, fa.maxNum
				fs.MinNum = &mn
				fs.MaxNum = &mx
			}
			a.summary.Fields = append(a.summary.Fields, fs)
		}
		sort.Slice(a.summary.Fields, func(i, j int) bool {
			if a.summary.Fields[i].Count != a.summary.Fields[j].Count {
				return a.summary.Fields[i].Count > a.summary.Fields[j].Count
			}
			return a.summary.Fields[i].Path < a.summary.Fields[j].Path
		})

		namespaces = append(namespaces, a.summary)
	}

	sort.Slice(namespaces, func(i, j int) bool {
		if namespaces[i].Keys != namespaces[j].Keys {
			return namespaces[i].Keys > namespaces[j].Keys
		}
		return namespaces[i].Name < namespaces[j].Name
	})

	mode := "standalone"
	durability := "unknown"
	var shards int64 = 1
	partitions := 0
	nodes := len(snap.NodesQueried)
	if info != nil {
		if info.ClusterEnabled {
			mode = "cluster"
		}
		if info.Durability != "" {
			durability = info.Durability
		}
		if info.Shards > 0 {
			shards = info.Shards
		}
		if info.ClusterPartitions > 0 {
			partitions = int(info.ClusterPartitions)
		}
		if info.ClusterKnownNodes > 0 {
			nodes = int(info.ClusterKnownNodes)
		}
	}
	if topo != nil {
		partitions = len(topo.Partitions)
		nodes = len(topo.Nodes)
	}

	nodesQueried := snap.NodesQueried
	if nodesQueried == nil {
		nodesQueried = []string{}
	}

	return &Catalog{
		Database: DatabaseSummary{
			Name:           "db0",
			Index:          0,
			Mode:           mode,
			Durability:     durability,
			Keys:           int64(len(snap.Records)),
			Bytes:          totalBytes,
			NamespaceCount: len(namespaces),
			Shards:         shards,
			Partitions:     partitions,
			Nodes:          nodes,
		},
		Namespaces:   namespaces,
		NodesQueried: nodesQueried,
		ScannedAtMs:  snap.ScannedAt.UnixMilli(),
		Truncated:    snap.Truncated,
	}
}

func inspectJSONObject(prefix string, v any, depth int, emit func(path, typ string, val any)) {
	if depth > 2 {
		return
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return
	}
	for k, child := range obj {
		if strings.ContainsAny(k, " .[]\"'") {
			continue
		}
		p := prefix + "." + k
		switch cv := child.(type) {
		case nil:
			emit(p, "null", nil)
		case bool:
			emit(p, "boolean", cv)
		case float64:
			emit(p, "number", cv)
		case string:
			emit(p, "string", cv)
		case []any:
			emit(p, "array", cv)
		case map[string]any:
			emit(p, "object", cv)
			inspectJSONObject(p, cv, depth+1, emit)
		}
	}
}

func formatSampleValue(v any) string {
	if v == nil {
		return "null"
	}
	switch x := v.(type) {
	case []any:
		return fmt.Sprintf("[%d items]", len(x))
	case map[string]any:
		return fmt.Sprintf("{%d keys}", len(x))
	default:
		s := fmt.Sprint(x)
		if len(s) > 36 {
			return s[:33] + "..."
		}
		return s
	}
}

func sliceContains(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

// TryExecuteMetadata handles SHOW DATABASES, SHOW NAMESPACES / SHOW TABLES, SHOW PARTITIONS, and DESCRIBE <namespace>.
func TryExecuteMetadata(sql string, snap *Snapshot, info *tower.InfoSnapshot, topo *tower.G0Topology, cached bool, includeProfile bool) (*Result, bool, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return nil, false, nil
	}
	kw := strings.ToUpper(fields[0])
	if kw != "SHOW" && kw != "DESCRIBE" && kw != "DESC" {
		return nil, false, nil
	}

	cat := BuildCatalog(snap, info, topo)
	makeResult := func(cols []ColumnMeta, rows [][]any) *Result {
		if rows == nil {
			rows = [][]any{}
		}
		nodes := snap.NodesQueried
		if nodes == nil {
			nodes = []string{}
		}
		res := &Result{
			SQL:            trimmed,
			Columns:        cols,
			Rows:           rows,
			TotalScanned:   len(snap.Records),
			TotalMatched:   len(rows),
			ReturnedRows:   len(rows),
			Truncated:      snap.Truncated,
			NodesQueried:   nodes,
			ElapsedMs:      0.1,
			ScanMs:         snap.ScanMs,
			Cached:         cached,
			SuggestedChart: suggestChart(cols, rows),
		}
		if includeProfile {
			p := snap.Profile
			res.Profile = &p
		}
		return res
	}

	if kw == "SHOW" {
		if len(fields) < 2 {
			return nil, true, fmt.Errorf("usage: SHOW <DATABASES | NAMESPACES | TABLES | PARTITIONS>")
		}
		target := strings.ToUpper(fields[1])
		switch target {
		case "DATABASES", "DBS":
			db := cat.Database
			cols := []ColumnMeta{
				{Name: "database", Type: "string"},
				{Name: "mode", Type: "string"},
				{Name: "durability", Type: "string"},
				{Name: "keys", Type: "number"},
				{Name: "bytes", Type: "number"},
				{Name: "namespaces", Type: "number"},
				{Name: "nodes", Type: "number"},
				{Name: "partitions", Type: "number"},
			}
			rows := [][]any{{db.Name, db.Mode, db.Durability, db.Keys, db.Bytes, int64(db.NamespaceCount), int64(db.Nodes), int64(db.Partitions)}}
			return makeResult(cols, rows), true, nil

		case "NAMESPACES", "TABLES", "COLLECTIONS":
			cols := []ColumnMeta{
				{Name: "namespace", Type: "string"},
				{Name: "keys", Type: "number"},
				{Name: "bytes", Type: "number"},
				{Name: "avg_bytes", Type: "number"},
				{Name: "configured", Type: "boolean"},
				{Name: "durability", Type: "string"},
				{Name: "default_ttl_ms", Type: "number"},
				{Name: "json_fields", Type: "number"},
			}
			rows := make([][]any, 0, len(cat.Namespaces))
			for _, ns := range cat.Namespaces {
				dur := ns.Durability
				if dur == "" {
					dur = "(default)"
				}
				rows = append(rows, []any{
					ns.Name, ns.Keys, ns.Bytes, ns.AvgBytes,
					ns.Configured, dur, ns.DefaultTTLMs, int64(len(ns.Fields)),
				})
			}
			return makeResult(cols, rows), true, nil

		case "PARTITIONS":
			cols := []ColumnMeta{
				{Name: "partition", Type: "number"},
				{Name: "slots", Type: "string"},
				{Name: "primary_node", Type: "number"},
				{Name: "keys", Type: "number"},
				{Name: "bytes", Type: "number"},
			}
			partKeys := make(map[int64]int64)
			partBytes := make(map[int64]int64)
			for i := range snap.Records {
				r := &snap.Records[i]
				partKeys[r.Partition]++
				partBytes[r.Partition] += r.Bytes
			}
			var rows [][]any
			if topo != nil && len(topo.Partitions) > 0 {
				for _, p := range topo.Partitions {
					pid := int64(p.PartitionID)
					rows = append(rows, []any{
						pid, fmt.Sprintf("%d-%d", p.SlotStart, p.SlotEnd), int64(p.PrimaryNode),
						partKeys[pid], partBytes[pid],
					})
				}
			} else {
				rows = append(rows, []any{int64(0), "0-16383", int64(0), int64(len(snap.Records)), cat.Database.Bytes})
			}
			return makeResult(cols, rows), true, nil

		default:
			return nil, true, fmt.Errorf("unsupported SHOW target %q (try DATABASES, NAMESPACES, TABLES, or PARTITIONS)", fields[1])
		}
	}

	// DESCRIBE / DESC <namespace>
	if len(fields) < 2 {
		return nil, true, fmt.Errorf("usage: DESCRIBE <namespace>")
	}
	nsTarget := strings.Trim(fields[1], `"'`+"`")
	var found *NamespaceSummary
	for i := range cat.Namespaces {
		if strings.EqualFold(cat.Namespaces[i].Name, nsTarget) {
			found = &cat.Namespaces[i]
			break
		}
	}
	if found == nil {
		return nil, true, fmt.Errorf("namespace %q not found", nsTarget)
	}

	cols := []ColumnMeta{
		{Name: "field", Type: "string"},
		{Name: "kind", Type: "string"},
		{Name: "types", Type: "string"},
		{Name: "presence_pct", Type: "number"},
		{Name: "distinct", Type: "number"},
		{Name: "samples", Type: "string"},
	}
	rows := [][]any{
		{"key", "builtin", "string", 100.0, found.Keys, fmt.Sprintf("%s:*", found.Name)},
		{"value", "builtin", "string/json", 100.0, found.Keys, ""},
		{"bytes", "builtin", "number", 100.0, int64(0), fmt.Sprintf("avg %.1f B", found.AvgBytes)},
		{"ttl_sec", "builtin", "number", 100.0, int64(0), fmt.Sprintf("%d expiring / %d persistent", found.ExpiringKeys, found.PersistentKeys)},
	}
	for _, f := range found.Fields {
		rows = append(rows, []any{
			f.Path,
			"json_field",
			strings.Join(f.Types, " | "),
			f.PresencePct,
			int64(f.DistinctCount),
			strings.Join(f.SampleValues, ", "),
		})
	}
	return makeResult(cols, rows), true, nil
}
