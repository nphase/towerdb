// SPDX-License-Identifier: BUSL-1.1
package query

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/towerdb/tower-cli/internal/resp"
	"github.com/towerdb/tower-cli/internal/tower"
)

// LiveRecord represents one decoded, enriched live record scanned from TowerDB.
type LiveRecord struct {
	Key       string `json:"key"`
	Value     string `json:"value"`
	Namespace string `json:"namespace"`
	ValueType string `json:"value_type"`
	Bytes     int64  `json:"bytes"`
	KeyBytes  int64  `json:"key_bytes"`
	ExpiresMs uint64 `json:"expires_ms"`
	TTLMs     int64  `json:"ttl_ms"`
	TTLSec    float64 `json:"ttl_sec"`
	Slot      int64  `json:"slot"`
	Partition int64  `json:"partition"`
	NodeID    int64  `json:"node"`

	jsonParsed bool
	jsonObj    any
}

// ParsedJSON lazily parses Value as JSON if it looks like a JSON object/array.
func (r *LiveRecord) ParsedJSON() any {
	if r.jsonParsed {
		return r.jsonObj
	}
	r.jsonParsed = true
	if r.ValueType != "json" {
		return nil
	}
	var out any
	if err := json.Unmarshal([]byte(r.Value), &out); err == nil {
		r.jsonObj = out
	}
	return r.jsonObj
}

// ExtractJSONPath resolves a path like "$.tier" or "$.user.scores[0]".
func (r *LiveRecord) ExtractJSONPath(path string) (any, bool) {
	root := r.ParsedJSON()
	if root == nil {
		return nil, false
	}
	p := strings.TrimPrefix(path, "$")
	p = strings.TrimPrefix(p, ".")
	if p == "" {
		return root, true
	}

	cur := root
	for len(p) > 0 {
		// Parse next segment (field name or [index])
		if p[0] == '[' {
			end := strings.IndexByte(p, ']')
			if end < 0 {
				return nil, false
			}
			idxStr := strings.TrimSpace(p[1:end])
			p = strings.TrimPrefix(p[end+1:], ".")
			arr, ok := cur.([]any)
			if !ok {
				return nil, false
			}
			idx, err := strconv.Atoi(idxStr)
			if err != nil || idx < 0 || idx >= len(arr) {
				return nil, false
			}
			cur = arr[idx]
			continue
		}

		// Field segment up to next '.' or '['
		stop := len(p)
		for i := 0; i < len(p); i++ {
			if p[i] == '.' || p[i] == '[' {
				stop = i
				break
			}
		}
		seg := p[:stop]
		p = p[stop:]
		p = strings.TrimPrefix(p, ".")

		obj, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := obj[seg]
		if !exists {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

// BucketCount represents one histogram or facet bucket.
type BucketCount struct {
	Label string `json:"label"`
	Count int64  `json:"count"`
	Bytes int64  `json:"bytes,omitempty"`
}

// DatasetProfile summarizes the live dataset for visual facets and autocomplete.
type DatasetProfile struct {
	TotalKeys       int64         `json:"total_keys"`
	TotalBytes      int64         `json:"total_bytes"`
	ExpiringKeys    int64         `json:"expiring_keys"`
	PersistentKeys  int64         `json:"persistent_keys"`
	Namespaces      []BucketCount `json:"namespaces"`
	ValueTypes      []BucketCount `json:"value_types"`
	TTLBuckets      []BucketCount `json:"ttl_buckets"`
	SizeBuckets     []BucketCount `json:"size_buckets"`
	JSONPaths       []string      `json:"json_paths"`
	NodesQueried    []string      `json:"nodes_queried"`
	Truncated       bool          `json:"truncated"`
	ScannedAtMs     int64         `json:"scanned_at_ms"`
}

// BuildProfile computes facets, histograms, and discovered JSON paths over records.
func BuildProfile(records []LiveRecord, nodes []string, truncated bool, scannedAtMs int64) DatasetProfile {
	nsCounts := make(map[string]*BucketCount)
	typeCounts := make(map[string]int64)
	ttlBuckets := []BucketCount{
		{Label: "Persistent"},
		{Label: "< 1m"},
		{Label: "1m - 1h"},
		{Label: "1h - 24h"},
		{Label: "> 24h"},
	}
	sizeBuckets := []BucketCount{
		{Label: "0 - 64 B"},
		{Label: "64 - 256 B"},
		{Label: "256 B - 1 KiB"},
		{Label: "1 - 4 KiB"},
		{Label: "4 - 8 KiB"},
	}
	pathCounts := make(map[string]int)

	var totalBytes, expiring, persistent int64
	for i := range records {
		r := &records[i]
		totalBytes += r.Bytes

		nsName := r.Namespace
		if nsName == "" {
			nsName = "(default)"
		}
		b := nsCounts[nsName]
		if b == nil {
			b = &BucketCount{Label: nsName}
			nsCounts[nsName] = b
		}
		b.Count++
		b.Bytes += r.Bytes

		typeCounts[r.ValueType]++

		if r.TTLMs < 0 {
			persistent++
			ttlBuckets[0].Count++
		} else {
			expiring++
			switch {
			case r.TTLMs < 60_000:
				ttlBuckets[1].Count++
			case r.TTLMs < 3_600_000:
				ttlBuckets[2].Count++
			case r.TTLMs < 86_400_000:
				ttlBuckets[3].Count++
			default:
				ttlBuckets[4].Count++
			}
		}

		switch {
		case r.Bytes <= 64:
			sizeBuckets[0].Count++
		case r.Bytes <= 256:
			sizeBuckets[1].Count++
		case r.Bytes <= 1024:
			sizeBuckets[2].Count++
		case r.Bytes <= 4096:
			sizeBuckets[3].Count++
		default:
			sizeBuckets[4].Count++
		}

		// Discover JSON paths on up to first 2,000 JSON records
		if r.ValueType == "json" && len(pathCounts) < 64 && i < 2000 {
			if parsed := r.ParsedJSON(); parsed != nil {
				collectJSONPaths("$", parsed, 0, pathCounts)
			}
		}
	}

	namespaces := make([]BucketCount, 0, len(nsCounts))
	for _, b := range nsCounts {
		namespaces = append(namespaces, *b)
	}
	sort.Slice(namespaces, func(i, j int) bool {
		if namespaces[i].Count != namespaces[j].Count {
			return namespaces[i].Count > namespaces[j].Count
		}
		return namespaces[i].Label < namespaces[j].Label
	})

	valueTypes := make([]BucketCount, 0, len(typeCounts))
	for k, c := range typeCounts {
		valueTypes = append(valueTypes, BucketCount{Label: k, Count: c})
	}
	sort.Slice(valueTypes, func(i, j int) bool { return valueTypes[i].Count > valueTypes[j].Count })

	paths := make([]string, 0, len(pathCounts))
	for p := range pathCounts {
		paths = append(paths, p)
	}
	sort.Slice(paths, func(i, j int) bool {
		if pathCounts[paths[i]] != pathCounts[paths[j]] {
			return pathCounts[paths[i]] > pathCounts[paths[j]]
		}
		return paths[i] < paths[j]
	})
	if len(paths) > 32 {
		paths = paths[:32]
	}

	if nodes == nil {
		nodes = []string{}
	}
	return DatasetProfile{
		TotalKeys:      int64(len(records)),
		TotalBytes:     totalBytes,
		ExpiringKeys:   expiring,
		PersistentKeys: persistent,
		Namespaces:     namespaces,
		ValueTypes:     valueTypes,
		TTLBuckets:     ttlBuckets,
		SizeBuckets:    sizeBuckets,
		JSONPaths:      paths,
		NodesQueried:   nodes,
		Truncated:      truncated,
		ScannedAtMs:    scannedAtMs,
	}
}

func collectJSONPaths(prefix string, v any, depth int, counts map[string]int) {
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
		counts[p]++
		if _, isObj := child.(map[string]any); isObj {
			collectJSONPaths(p, child, depth+1, counts)
		}
	}
}

// DecodeLiveChunkRecords validates a TWRLIVE1 frame and decodes its live records.
func DecodeLiveChunkRecords(frame []byte, nowMs uint64, nodeID int64) ([]LiveRecord, error) {
	count, err := tower.ValidateLiveChunk(frame)
	if err != nil {
		return nil, err
	}
	const headerBytes = 37
	const trailerBytes = 12
	body := frame[:len(frame)-trailerBytes]
	partID := int64(binary.LittleEndian.Uint32(body[8:12]))

	records := make([]LiveRecord, 0, count)
	off := headerBytes
	for i := 0; i < count; i++ {
		expires := binary.LittleEndian.Uint64(body[off : off+8])
		klen := int(binary.LittleEndian.Uint16(body[off+8 : off+10]))
		vlen := int(binary.LittleEndian.Uint32(body[off+10 : off+14]))
		off += 14
		key := string(body[off : off+klen])
		off += klen
		val := string(body[off : off+vlen])
		off += vlen

		if expires > 0 && expires <= nowMs {
			continue
		}
		ttlMs := int64(-1)
		ttlSec := -1.0
		if expires > 0 {
			ttlMs = int64(expires - nowMs)
			ttlSec = float64(ttlMs) / 1000.0
		}

		ns := ""
		if idx := strings.IndexByte(key, ':'); idx > 0 {
			ns = key[:idx]
		}

		records = append(records, LiveRecord{
			Key:       key,
			Value:     val,
			Namespace: ns,
			ValueType: classifyValue(val),
			Bytes:     int64(len(val)),
			KeyBytes:  int64(len(key)),
			ExpiresMs: expires,
			TTLMs:     ttlMs,
			TTLSec:    ttlSec,
			Slot:      int64(CRC16Slot(key)),
			Partition: partID,
			NodeID:    nodeID,
		})
	}
	return records, nil
}

func classifyValue(v string) string {
	trimmed := strings.TrimSpace(v)
	if len(trimmed) > 0 && ((trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}') ||
		(trimmed[0] == '[' && trimmed[len(trimmed)-1] == ']')) {
		if json.Valid([]byte(trimmed)) {
			return "json"
		}
	}
	if trimmed == "true" || trimmed == "false" {
		return "bool"
	}
	if len(trimmed) > 0 {
		if _, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
			return "int"
		}
		if _, err := strconv.ParseFloat(trimmed, 64); err == nil {
			return "float"
		}
	}
	if !utf8.ValidString(v) {
		return "binary"
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x20 && v[i] != '\n' && v[i] != '\r' && v[i] != '\t' {
			return "binary"
		}
	}
	return "string"
}

// CRC16Slot computes the standard Redis Cluster / TowerDB CRC16-XMODEM slot (0..16383) honoring {hash_tag}.
func CRC16Slot(key string) uint16 {
	s := key
	if open := strings.IndexByte(key, '{'); open >= 0 {
		if closeIdx := strings.IndexByte(key[open+1:], '}'); closeIdx > 0 {
			s = key[open+1 : open+1+closeIdx]
		}
	}
	var crc uint16
	for i := 0; i < len(s); i++ {
		crc ^= uint16(s[i]) << 8
		for b := 0; b < 8; b++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc & 16383
}

// Snapshot holds a cached live scan of a standalone node or cluster.
type Snapshot struct {
	Endpoint     string
	Records      []LiveRecord
	NodesQueried []string
	Truncated    bool
	ScannedAt    time.Time
	ScanMs       float64
	Profile      DatasetProfile
	Info         *tower.InfoSnapshot
	Topology     *tower.G0Topology
}

// SnapshotCache caches recent live scans so rapid UI filtering & re-charting are instant.
type SnapshotCache struct {
	mu      sync.RWMutex
	ttl     time.Duration
	entries map[string]*Snapshot
}

// NewSnapshotCache creates a snapshot cache with the given TTL.
func NewSnapshotCache(ttl time.Duration) *SnapshotCache {
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	return &SnapshotCache{
		ttl:     ttl,
		entries: make(map[string]*Snapshot),
	}
}

// Invalidate clears all cached snapshots (called after writes or policy changes).
func (c *SnapshotCache) Invalidate() {
	c.mu.Lock()
	c.entries = make(map[string]*Snapshot)
	c.mu.Unlock()
}

// GetOrScan returns a fresh or cached Snapshot of live records from TowerDB.
func (c *SnapshotCache) GetOrScan(cfg resp.Config, maxRecords int, forceRefresh bool) (*Snapshot, bool, error) {
	if maxRecords <= 0 {
		maxRecords = 250_000
	}
	cacheKey := fmt.Sprintf("%s|%s|%v|%d", cfg.Address(), cfg.User, cfg.TLSEnabled(), maxRecords)

	if !forceRefresh {
		c.mu.RLock()
		snap, ok := c.entries[cacheKey]
		c.mu.RUnlock()
		if ok && time.Since(snap.ScannedAt) < c.ttl {
			return snap, true, nil
		}
	}

	snap, err := ScanLive(cfg, maxRecords)
	if err != nil {
		return nil, false, err
	}

	c.mu.Lock()
	c.entries[cacheKey] = snap
	c.mu.Unlock()
	return snap, false, nil
}

// ScanLive scans live records across a standalone TowerDB node or fans out across all primary nodes in cluster mode.
func ScanLive(cfg resp.Config, maxRecords int) (*Snapshot, error) {
	if maxRecords <= 0 {
		maxRecords = 250_000
	}
	start := time.Now()
	nowMs := uint64(start.UnixMilli())

	conn, err := resp.Dial(cfg)
	if err != nil {
		return nil, err
	}
	info, err := tower.FetchInfo(conn)
	_ = conn.Close()
	if err != nil {
		return nil, err
	}

	type target struct {
		nodeID int64
		host   string
		port   int
		slots  map[int64]uint32 // nil for standalone
	}

	var targets []target
	var topo *tower.G0Topology

	if info.ClusterEnabled {
		topo, err = tower.FetchTopology(cfg)
		if err != nil {
			return nil, fmt.Errorf("fetch cluster topology for query fan-out: %w", err)
		}
		primaryNodes := make(map[int]*tower.G0Node)
		for _, p := range topo.Partitions {
			if n, ok := topo.NodeByID(p.PrimaryNode); ok && n.Alive {
				primaryNodes[n.NodeID] = n
			}
		}
		ids := make([]int, 0, len(primaryNodes))
		for id := range primaryNodes {
			ids = append(ids, id)
		}
		sort.Ints(ids)
		for _, id := range ids {
			n := primaryNodes[id]
			targets = append(targets, target{
				nodeID: int64(n.NodeID),
				host:   n.Host,
				port:   n.ClientPort,
			})
		}
	}

	if len(targets) == 0 {
		targets = append(targets, target{
			nodeID: info.ClusterNodeID,
			host:   cfg.Host,
			port:   cfg.Port,
		})
	}

	type scanRes struct {
		endpoint string
		records  []LiveRecord
		err      error
	}

	results := make([]scanRes, len(targets))
	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, t target) {
			defer wg.Done()
			tcfg := cfg.WithEndpoint(t.host, t.port)
			recs, err := exportNodeRecords(tcfg, nowMs, t.nodeID)
			results[idx] = scanRes{
				endpoint: tcfg.Address(),
				records:  recs,
				err:      err,
			}
		}(i, tgt)
	}
	wg.Wait()

	var all []LiveRecord
	nodesQueried := make([]string, 0, len(targets))
	seen := make(map[string]struct{})
	truncated := false

	// Build slot -> primary partition/node map for cluster deduplication (so replicas don't double-count keys).
	var slotOwnerNode map[int64]int64
	var slotPartID map[int64]int64
	if topo != nil && len(topo.Partitions) > 0 {
		slotOwnerNode = make(map[int64]int64, topo.Slots)
		slotPartID = make(map[int64]int64, topo.Slots)
		for _, p := range topo.Partitions {
			for s := int64(p.SlotStart); s <= int64(p.SlotEnd); s++ {
				slotOwnerNode[s] = int64(p.PrimaryNode)
				slotPartID[s] = int64(p.PartitionID)
			}
		}
	}

	for _, res := range results {
		if res.err != nil {
			return nil, fmt.Errorf("scan %s: %w", res.endpoint, res.err)
		}
		nodesQueried = append(nodesQueried, res.endpoint)
		for _, r := range res.records {
			if slotOwnerNode != nil {
				if owner, ok := slotOwnerNode[r.Slot]; ok && owner != r.NodeID {
					continue
				}
				if pid, ok := slotPartID[r.Slot]; ok {
					r.Partition = pid
				}
			}
			if _, dup := seen[r.Key]; dup {
				continue
			}
			seen[r.Key] = struct{}{}
			if len(all) >= maxRecords {
				truncated = true
				break
			}
			all = append(all, r)
		}
	}

	elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
	scannedAt := time.Now()
	profile := BuildProfile(all, nodesQueried, truncated, scannedAt.UnixMilli())

	infoCopy := info
	return &Snapshot{
		Endpoint:     cfg.Address(),
		Records:      all,
		NodesQueried: nodesQueried,
		Truncated:    truncated,
		ScannedAt:    scannedAt,
		ScanMs:       elapsedMs,
		Profile:      profile,
		Info:         &infoCopy,
		Topology:     topo,
	}, nil
}

func exportNodeRecords(cfg resp.Config, nowMs uint64, nodeID int64) ([]LiveRecord, error) {
	c, err := resp.Dial(cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	val, err := c.Do("TOWER.BACKUP.EXPORT")
	if err != nil {
		return nil, err
	}
	if val.IsError() {
		return nil, errors.New(val.Str)
	}
	if val.Kind != resp.KindArray {
		return nil, fmt.Errorf("unexpected TOWER.BACKUP.EXPORT reply kind: %s", val.Kind)
	}
	var out []LiveRecord
	for _, item := range val.Array {
		if item.Kind != resp.KindBulkString {
			continue
		}
		recs, err := DecodeLiveChunkRecords([]byte(item.Str), nowMs, nodeID)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}
