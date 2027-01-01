// SPDX-License-Identifier: BUSL-1.1
package tower

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/towerdb/tower-cli/internal/resp"
)

// G0Node represents a node entry from G0.TOPOLOGY.
type G0Node struct {
	NodeID      int    `json:"node_id"`
	Host        string `json:"host"`
	ClientPort  int    `json:"client_port"`
	ReplPort    int    `json:"repl_port"`
	OwnerCores  uint32 `json:"owner_cores"`
	Alive       bool   `json:"alive"`
	HeartbeatMs uint64 `json:"heartbeat_ms"`
}

// G0Partition represents a partition entry from G0.TOPOLOGY.
type G0Partition struct {
	PartitionID  uint32 `json:"partition_id"`
	SlotStart    uint16 `json:"slot_start"`
	SlotEnd      uint16 `json:"slot_end"`
	Epoch        uint64 `json:"epoch"`
	PrimaryNode  int    `json:"primary_node"`
	OwnerCore    uint32 `json:"owner_core"`
	Replicas     []int  `json:"replicas"`
	ISR          []int  `json:"isr"`
	LeaseUntilMs uint64 `json:"lease_until_ms"`
}

// G0Topology represents the complete parsed output of G0.TOPOLOGY.
type G0Topology struct {
	TopologyEpoch  uint64            `json:"topology_epoch"`
	Scheme         string            `json:"scheme"`
	Slots          uint32            `json:"slots"`
	PartitionCount uint32            `json:"partition_count"`
	RF             uint32            `json:"rf"`
	Nodes          []G0Node          `json:"nodes"`
	Namespaces     []NamespacePolicy `json:"namespaces"`
	Partitions     []G0Partition     `json:"partitions"`
}

// NodeByID finds a node in the topology.
func (t *G0Topology) NodeByID(id int) (*G0Node, bool) {
	for i := range t.Nodes {
		if t.Nodes[i].NodeID == id {
			return &t.Nodes[i], true
		}
	}
	return nil, false
}

// ClusterInfo represents parsed CLUSTER INFO fields.
type ClusterInfo struct {
	State         string            `json:"state"`
	SlotsAssigned int64             `json:"slots_assigned"`
	SlotsOK       int64             `json:"slots_ok"`
	SlotsPFail    int64             `json:"slots_pfail"`
	SlotsFail     int64             `json:"slots_fail"`
	KnownNodes    int64             `json:"known_nodes"`
	Size          int64             `json:"size"`
	CurrentEpoch  int64             `json:"current_epoch"`
	MyEpoch       int64             `json:"my_epoch"`
	Raw           map[string]string `json:"raw"`
}

// ClusterNode represents one line of CLUSTER NODES.
type ClusterNode struct {
	ID         string   `json:"id"`
	Endpoint   string   `json:"endpoint"`
	Flags      []string `json:"flags"`
	MasterID   string   `json:"master_id"`
	LastPongMs int64    `json:"last_pong_ms"`
	Epoch      int64    `json:"epoch"`
	LinkState  string   `json:"link_state"`
	SlotRanges []string `json:"slot_ranges"`
}

// ParseG0Topology parses the bulk string returned by G0.TOPOLOGY.
func ParseG0Topology(text string) (*G0Topology, error) {
	topo := &G0Topology{
		Nodes:      []G0Node{},
		Namespaces: []NamespacePolicy{},
		Partitions: []G0Partition{},
	}
	sawHeader := false
	for _, rawLine := range strings.Split(text, "\n") {
		line := strings.TrimSpace(strings.TrimSuffix(rawLine, "\r"))
		if line == "" {
			continue
		}
		kv := parseSpaceKV(line)
		switch {
		case strings.HasPrefix(line, "topology_epoch="):
			sawHeader = true
			topo.TopologyEpoch = atou64(kv["topology_epoch"])
			topo.Scheme = kv["scheme"]
			topo.Slots = uint32(atou64(kv["slots"]))
			topo.PartitionCount = uint32(atou64(kv["partitions"]))
			topo.RF = uint32(atou64(kv["rf"]))
		case strings.HasPrefix(line, "node="):
			n := G0Node{
				NodeID:      int(atoi64(kv["node"])),
				Host:        kv["host"],
				ClientPort:  int(atoi64(kv["client_port"])),
				ReplPort:    int(atoi64(kv["repl_port"])),
				OwnerCores:  uint32(atou64(kv["cores"])),
				Alive:       kv["alive"] == "1",
				HeartbeatMs: atou64(kv["heartbeat_ms"]),
			}
			topo.Nodes = append(topo.Nodes, n)
		case strings.HasPrefix(line, "ns="):
			ns := NamespacePolicy{
				Name:            kv["ns"],
				Durability:      kv["durability"],
				FlushIntervalMs: atoi64(kv["flush_ms"]),
				DefaultTTLMs:    atoi64(kv["default_ttl_ms"]),
			}
			topo.Namespaces = append(topo.Namespaces, ns)
		case strings.HasPrefix(line, "part="):
			p := G0Partition{
				PartitionID:  uint32(atou64(kv["part"])),
				Epoch:        atou64(kv["epoch"]),
				Replicas:     parseIntCSV(kv["replicas"]),
				ISR:          parseIntCSV(kv["isr"]),
				LeaseUntilMs: atou64(kv["lease_until"]),
			}
			if lo, hi, ok := strings.Cut(kv["slots"], "-"); ok {
				p.SlotStart = uint16(atou64(lo))
				p.SlotEnd = uint16(atou64(hi))
			}
			if pn, oc, ok := strings.Cut(kv["primary"], ":"); ok {
				p.PrimaryNode = int(atoi64(pn))
				p.OwnerCore = uint32(atou64(oc))
			} else {
				p.PrimaryNode = int(atoi64(kv["primary"]))
			}
			topo.Partitions = append(topo.Partitions, p)
		}
	}
	if !sawHeader {
		return nil, errors.New("invalid G0.TOPOLOGY response")
	}
	sort.Slice(topo.Nodes, func(i, j int) bool { return topo.Nodes[i].NodeID < topo.Nodes[j].NodeID })
	sort.Slice(topo.Partitions, func(i, j int) bool { return topo.Partitions[i].PartitionID < topo.Partitions[j].PartitionID })
	return topo, nil
}

// ParseClusterInfo parses CLUSTER INFO output.
func ParseClusterInfo(text string) ClusterInfo {
	raw := make(map[string]string)
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if k, v, ok := strings.Cut(line, ":"); ok {
			raw[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return ClusterInfo{
		State:         raw["cluster_state"],
		SlotsAssigned: atoi64(raw["cluster_slots_assigned"]),
		SlotsOK:       atoi64(raw["cluster_slots_ok"]),
		SlotsPFail:    atoi64(raw["cluster_slots_pfail"]),
		SlotsFail:     atoi64(raw["cluster_slots_fail"]),
		KnownNodes:    atoi64(raw["cluster_known_nodes"]),
		Size:          atoi64(raw["cluster_size"]),
		CurrentEpoch:  atoi64(raw["cluster_current_epoch"]),
		MyEpoch:       atoi64(raw["cluster_my_epoch"]),
		Raw:           raw,
	}
}

// ParseClusterNodes parses CLUSTER NODES output.
func ParseClusterNodes(text string) []ClusterNode {
	out := []ClusterNode{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		node := ClusterNode{
			ID:         fields[0],
			Endpoint:   fields[1],
			Flags:      strings.Split(fields[2], ","),
			MasterID:   fields[3],
			LastPongMs: atoi64(fields[5]),
			Epoch:      atoi64(fields[6]),
			LinkState:  fields[7],
		}
		if len(fields) > 8 {
			node.SlotRanges = fields[8:]
		}
		out = append(out, node)
	}
	return out
}

func parseSpaceKV(line string) map[string]string {
	kv := make(map[string]string)
	for _, tok := range strings.Fields(line) {
		if k, v, ok := strings.Cut(tok, "="); ok {
			kv[k] = v
		}
	}
	return kv
}

func parseIntCSV(csv string) []int {
	if csv == "" {
		return []int{}
	}
	parts := strings.Split(csv, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		if n, err := strconv.Atoi(p); err == nil {
			out = append(out, n)
		}
	}
	return out
}

func atou64(s string) uint64 {
	n, _ := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
	return n
}

// CallG0 sends a Group 0 control-plane command with TRYAGAIN retries (matching cluster_admin.hpp).
func CallG0(cfg resp.Config, args ...string) (resp.Value, error) {
	var last resp.Value
	for attempt := 0; attempt < 8; attempt++ {
		c, err := resp.Dial(cfg)
		if err != nil {
			return resp.Value{}, err
		}
		val, err := c.Do(args...)
		_ = c.Close()
		if err != nil {
			return resp.Value{}, err
		}
		last = val
		if val.IsError() && strings.HasPrefix(val.Str, "TRYAGAIN") {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		return val, nil
	}
	return last, nil
}

// FetchTopology calls G0.TOPOLOGY and parses the result.
func FetchTopology(cfg resp.Config) (*G0Topology, error) {
	val, err := CallG0(cfg, "G0.TOPOLOGY")
	if err != nil {
		return nil, err
	}
	if val.IsError() {
		return nil, fmt.Errorf("G0.TOPOLOGY failed: %s", val.Str)
	}
	if val.Kind != resp.KindBulkString {
		return nil, fmt.Errorf("unexpected G0.TOPOLOGY reply kind: %s", val.Kind)
	}
	return ParseG0Topology(val.Str)
}

// ClusterAddReplica adds a replica node to a partition.
func ClusterAddReplica(cfg resp.Config, pid uint32, nodeID int) (string, error) {
	if nodeID <= 0 {
		return "", errors.New("node_id must be > 0")
	}
	val, err := CallG0(cfg, "G0.ADD_REPLICA", strconv.FormatUint(uint64(pid), 10), strconv.Itoa(nodeID))
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("G0.ADD_REPLICA failed: %s", val.Str)
	}
	return val.PlainString(), nil
}

// ClusterRemoveReplica removes a replica node from a partition.
func ClusterRemoveReplica(cfg resp.Config, pid uint32, nodeID int) (string, error) {
	if nodeID <= 0 {
		return "", errors.New("node_id must be > 0")
	}
	val, err := CallG0(cfg, "G0.REMOVE_REPLICA", strconv.FormatUint(uint64(pid), 10), strconv.Itoa(nodeID))
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("G0.REMOVE_REPLICA failed: %s", val.Str)
	}
	return val.PlainString(), nil
}

// ClusterRebalance transfers partition primary ownership.
func ClusterRebalance(cfg resp.Config, pid uint32, newPrimary int, ownerCore uint32, force bool) (string, error) {
	if newPrimary <= 0 {
		return "", errors.New("new_primary must be > 0")
	}
	args := []string{
		"G0.REBALANCE",
		strconv.FormatUint(uint64(pid), 10),
		strconv.Itoa(newPrimary),
		strconv.FormatUint(uint64(ownerCore), 10),
	}
	if force {
		args = append(args, "FORCE")
	}
	val, err := CallG0(cfg, args...)
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("G0.REBALANCE failed: %s", val.Str)
	}
	return val.PlainString(), nil
}

// ClusterFailover triggers a G0.FAILOVER for a partition.
func ClusterFailover(cfg resp.Config, pid uint32, newPrimary int, force bool, nowMs uint64) (string, error) {
	if newPrimary <= 0 {
		return "", errors.New("new_primary must be > 0")
	}
	args := []string{
		"G0.FAILOVER",
		strconv.FormatUint(uint64(pid), 10),
		strconv.Itoa(newPrimary),
	}
	if force {
		args = append(args, "FORCE")
	} else {
		if nowMs == 0 {
			nowMs = uint64(time.Now().UnixMilli())
		}
		args = append(args, strconv.FormatUint(nowMs, 10))
	}
	val, err := CallG0(cfg, args...)
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("G0.FAILOVER failed: %s", val.Str)
	}
	return val.PlainString(), nil
}

// ClusterSplit splits an existing partition at an optional slot boundary.
func ClusterSplit(cfg resp.Config, srcPID uint32, splitSlot *uint32) (string, error) {
	args := []string{"G0.SPLIT_PARTITION", strconv.FormatUint(uint64(srcPID), 10)}
	if splitSlot != nil {
		args = append(args, strconv.FormatUint(uint64(*splitSlot), 10))
	}
	val, err := CallG0(cfg, args...)
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("G0.SPLIT_PARTITION failed: %s", val.Str)
	}
	return val.PlainString(), nil
}

// ClusterConfigureNamespace creates or updates a Group 0 namespace policy via G0.CONFIGURE_NS.
func ClusterConfigureNamespace(cfg resp.Config, name, durability string, flushIntervalMs, defaultTTLMs uint64) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", errors.New("namespace name is required")
	}
	dur := strings.ToLower(strings.TrimSpace(durability))
	if dur != "durable" && dur != "periodic" && dur != "async" {
		return "", fmt.Errorf("invalid durability %q (must be durable, periodic, or async)", durability)
	}
	val, err := CallG0(cfg,
		"G0.CONFIGURE_NS",
		name,
		dur,
		strconv.FormatUint(flushIntervalMs, 10),
		strconv.FormatUint(defaultTTLMs, 10),
	)
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("G0.CONFIGURE_NS failed: %s", val.Str)
	}
	return val.PlainString(), nil
}

// DrainMove describes one partition moved during ClusterDrain.
type DrainMove struct {
	PartitionID uint32 `json:"partition_id"`
	FromNode    int    `json:"from_node"`
	ToNode      int    `json:"to_node"`
	Epoch       string `json:"epoch"`
}

// PickDrainTarget picks the lowest-ID alive ISR backup other than drainNode.
func PickDrainTarget(topo *G0Topology, part G0Partition, drainNode int) int {
	best := 0
	for _, cand := range part.ISR {
		if cand == drainNode {
			continue
		}
		n, ok := topo.NodeByID(cand)
		if ok && n.Alive {
			if best == 0 || cand < best {
				best = cand
			}
		}
	}
	return best
}

// ClusterDrain hands off all primary partitions owned by drainNode to alive ISR backups.
func ClusterDrain(cfg resp.Config, drainNode int) ([]DrainMove, error) {
	if drainNode <= 0 {
		return nil, errors.New("node_id must be > 0")
	}
	topo, err := FetchTopology(cfg)
	if err != nil {
		return nil, err
	}
	type planItem struct {
		pid    uint32
		target int
	}
	var plans []planItem
	for _, p := range topo.Partitions {
		if p.PrimaryNode != drainNode {
			continue
		}
		target := PickDrainTarget(topo, p, drainNode)
		if target == 0 {
			return nil, fmt.Errorf("drain aborted: partition %d has no eligible alive ISR backup (primary=%d)", p.PartitionID, drainNode)
		}
		plans = append(plans, planItem{pid: p.PartitionID, target: target})
	}
	moves := make([]DrainMove, 0, len(plans))
	for _, pl := range plans {
		epoch, err := ClusterRebalance(cfg, pl.pid, pl.target, 0, false)
		if err != nil {
			return moves, err
		}
		moves = append(moves, DrainMove{
			PartitionID: pl.pid,
			FromNode:    drainNode,
			ToNode:      pl.target,
			Epoch:       epoch,
		})
	}
	return moves, nil
}

// MigrateSlotsResult summarizes a live slot migration.
type MigrateSlotsResult struct {
	SrcPartition uint32 `json:"src_partition"`
	DstPartition uint32 `json:"dst_partition"`
	SlotLo       uint32 `json:"slot_lo"`
	SlotHi       uint32 `json:"slot_hi"`
	Frames       int    `json:"frames"`
	Imported     int64  `json:"imported"`
	Pruned       int64  `json:"pruned"`
}

// ClusterMigrateSlots performs the full online 5-step slot migration matching towerctl cluster migrate-slots.
func ClusterMigrateSlots(cfg resp.Config, srcPID, dstPID, slotLo, slotHi uint32) (*MigrateSlotsResult, error) {
	if srcPID == dstPID {
		return nil, errors.New("src_pid and dst_pid must be different")
	}
	if slotLo > slotHi {
		return nil, errors.New("slot_lo must be <= slot_hi")
	}
	topo, err := FetchTopology(cfg)
	if err != nil {
		return nil, err
	}
	maxSlots := topo.Slots
	if maxSlots == 0 {
		maxSlots = 16384
	}
	if slotHi >= maxSlots {
		return nil, fmt.Errorf("slot_hi %d out of range (max %d)", slotHi, maxSlots-1)
	}
	var srcPart, dstPart *G0Partition
	for i := range topo.Partitions {
		if topo.Partitions[i].PartitionID == srcPID {
			srcPart = &topo.Partitions[i]
		}
		if topo.Partitions[i].PartitionID == dstPID {
			dstPart = &topo.Partitions[i]
		}
	}
	if srcPart == nil {
		return nil, fmt.Errorf("source partition %d not found", srcPID)
	}
	if dstPart == nil {
		return nil, fmt.Errorf("destination partition %d not found", dstPID)
	}
	srcNode, ok := topo.NodeByID(srcPart.PrimaryNode)
	if !ok || !srcNode.Alive {
		return nil, fmt.Errorf("source primary node unavailable for partition %d", srcPID)
	}
	dstNode, ok := topo.NodeByID(dstPart.PrimaryNode)
	if !ok || !dstNode.Alive {
		return nil, fmt.Errorf("destination primary node unavailable for partition %d", dstPID)
	}

	dstPIDStr := strconv.FormatUint(uint64(dstPID), 10)
	markedEnd := slotLo
	rollback := func() {
		for s := slotLo; s < markedEnd; s++ {
			_, _ = CallG0(cfg, "G0.CLEAR_MIGRATING", strconv.FormatUint(uint64(s), 10))
		}
	}

	// 1. Mark migrating
	for s := slotLo; s <= slotHi; s++ {
		val, err := CallG0(cfg, "G0.SET_MIGRATING", strconv.FormatUint(uint64(s), 10), dstPIDStr)
		if err != nil || val.IsError() {
			rollback()
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("G0.SET_MIGRATING slot %d failed: %s", s, val.Str)
		}
		markedEnd = s + 1
	}

	// 2. Export live keys from source primary
	srcConn, err := resp.Dial(cfg.WithEndpoint(srcNode.Host, srcNode.ClientPort))
	if err != nil {
		rollback()
		return nil, fmt.Errorf("connect src node %d: %w", srcNode.NodeID, err)
	}
	defer srcConn.Close()

	exp, err := srcConn.Do("TOWER.SLOT.EXPORT",
		strconv.FormatUint(uint64(slotLo), 10),
		strconv.FormatUint(uint64(slotHi), 10),
		strconv.FormatUint(uint64(srcPID), 10),
	)
	if err != nil || exp.IsError() || exp.Kind != resp.KindArray {
		rollback()
		if err != nil {
			return nil, err
		}
		if exp.IsError() {
			return nil, fmt.Errorf("TOWER.SLOT.EXPORT failed: %s", exp.Str)
		}
		return nil, fmt.Errorf("unexpected TOWER.SLOT.EXPORT reply kind: %s", exp.Kind)
	}

	// 3. Import frames on destination primary
	dstConn, err := resp.Dial(cfg.WithEndpoint(dstNode.Host, dstNode.ClientPort))
	if err != nil {
		rollback()
		return nil, fmt.Errorf("connect dst node %d: %w", dstNode.NodeID, err)
	}
	defer dstConn.Close()

	var imported int64
	for _, item := range exp.Array {
		if item.Kind != resp.KindBulkString {
			rollback()
			return nil, errors.New("unexpected frame entry in TOWER.SLOT.EXPORT")
		}
		imp, err := dstConn.Do("TOWER.BACKUP.IMPORT", item.Str)
		if err != nil || imp.IsError() || imp.Kind != resp.KindInteger {
			rollback()
			if err != nil {
				return nil, err
			}
			if imp.IsError() {
				return nil, fmt.Errorf("TOWER.BACKUP.IMPORT failed: %s", imp.Str)
			}
			return nil, fmt.Errorf("unexpected TOWER.BACKUP.IMPORT reply kind: %s", imp.Kind)
		}
		imported += imp.Int
	}

	// 4. Clear migrating state
	for s := slotLo; s <= slotHi; s++ {
		val, err := CallG0(cfg, "G0.CLEAR_MIGRATING", strconv.FormatUint(uint64(s), 10))
		if err != nil || val.IsError() {
			if err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("G0.CLEAR_MIGRATING slot %d failed: %s", s, val.Str)
		}
	}

	// 5. Prune migrated keys on source primary
	pr, err := srcConn.Do("TOWER.SLOT.PRUNE",
		strconv.FormatUint(uint64(slotLo), 10),
		strconv.FormatUint(uint64(slotHi), 10),
		strconv.FormatUint(uint64(srcPID), 10),
	)
	if err != nil || pr.IsError() || pr.Kind != resp.KindInteger {
		if err != nil {
			return nil, err
		}
		if pr.IsError() {
			return nil, fmt.Errorf("TOWER.SLOT.PRUNE failed: %s", pr.Str)
		}
		return nil, fmt.Errorf("unexpected TOWER.SLOT.PRUNE reply kind: %s", pr.Kind)
	}

	return &MigrateSlotsResult{
		SrcPartition: srcPID,
		DstPartition: dstPID,
		SlotLo:       slotLo,
		SlotHi:       slotHi,
		Frames:       len(exp.Array),
		Imported:     imported,
		Pruned:       pr.Int,
	}, nil
}
