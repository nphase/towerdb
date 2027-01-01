// SPDX-License-Identifier: BUSL-1.1
package tower

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"

	"github.com/towerdb/tower-cli/internal/resp"
)

const (
	BackupMagic    = "TWRBAK01"
	LiveChunkMagic = "TWRLIVE1"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// ValidateLiveChunk verifies TWRLIVE1 header, CRC32C checksum, and record framing.
func ValidateLiveChunk(frame []byte) (int, error) {
	const headerBytes = 37
	const trailerBytes = 12
	if len(frame) < headerBytes+trailerBytes {
		return 0, errors.New("truncated TWRLIVE1 frame")
	}
	if string(frame[:8]) != LiveChunkMagic {
		return 0, errors.New("invalid TWRLIVE1 frame magic")
	}
	// Trailer is [crc32c:4][hash_key:8]. Verify CRC32C over body before trailer.
	bodyLen := len(frame) - trailerBytes
	body := frame[:bodyLen]
	expectedCRC := binary.LittleEndian.Uint32(frame[bodyLen : bodyLen+4])
	if got := crc32.Checksum(body, crc32cTable); got != expectedCRC {
		return 0, fmt.Errorf("TWRLIVE1 CRC32C mismatch: got %08x want %08x", got, expectedCRC)
	}
	finalFlag := body[32]
	if finalFlag > 1 {
		return 0, errors.New("invalid TWRLIVE1 final flag")
	}
	count := int(binary.LittleEndian.Uint32(body[33:37]))
	if count > 262144 {
		return 0, errors.New("TWRLIVE1 record count exceeds limit")
	}
	off := headerBytes
	for i := 0; i < count; i++ {
		if off+14 > bodyLen {
			return 0, errors.New("truncated record header in TWRLIVE1 frame")
		}
		klen := int(binary.LittleEndian.Uint16(body[off+8 : off+10]))
		vlen := int(binary.LittleEndian.Uint32(body[off+10 : off+14]))
		off += 14
		if klen > 256 || vlen > 8192 || off+klen+vlen > bodyLen {
			return 0, errors.New("corrupt record bounds in TWRLIVE1 frame")
		}
		off += klen + vlen
	}
	if off != bodyLen {
		return 0, errors.New("trailing bytes in TWRLIVE1 frame")
	}
	return count, nil
}

// EncodeBackupArchive packs TWRLIVE1 frames into a TWRBAK01 archive.
func EncodeBackupArchive(frames [][]byte) ([]byte, int, error) {
	var buf bytes.Buffer
	buf.WriteString(BackupMagic)
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], uint32(len(frames)))
	buf.Write(u32[:])

	totalRecords := 0
	for i, f := range frames {
		n, err := ValidateLiveChunk(f)
		if err != nil {
			return nil, 0, fmt.Errorf("frame %d: %w", i, err)
		}
		totalRecords += n
		binary.LittleEndian.PutUint32(u32[:], uint32(len(f)))
		buf.Write(u32[:])
		buf.Write(f)
	}
	return buf.Bytes(), totalRecords, nil
}

// DecodeBackupArchive unpacks and validates a TWRBAK01 archive into TWRLIVE1 frames.
func DecodeBackupArchive(data []byte) ([][]byte, int, error) {
	if len(data) < 12 {
		return nil, 0, errors.New("truncated TWRBAK01 backup archive")
	}
	if string(data[:8]) != BackupMagic {
		return nil, 0, errors.New("invalid TWRBAK01 backup magic")
	}
	count := int(binary.LittleEndian.Uint32(data[8:12]))
	off := 12
	frames := make([][]byte, 0, count)
	totalRecords := 0
	for i := 0; i < count; i++ {
		if off+4 > len(data) {
			return nil, 0, errors.New("truncated frame length in TWRBAK01 backup")
		}
		flen := int(binary.LittleEndian.Uint32(data[off : off+4]))
		off += 4
		if off+flen > len(data) {
			return nil, 0, errors.New("truncated frame payload in TWRBAK01 backup")
		}
		frame := data[off : off+flen]
		off += flen
		n, err := ValidateLiveChunk(frame)
		if err != nil {
			return nil, 0, fmt.Errorf("frame %d: %w", i, err)
		}
		totalRecords += n
		frames = append(frames, frame)
	}
	if off != len(data) {
		return nil, 0, errors.New("trailing bytes in TWRBAK01 backup archive")
	}
	return frames, totalRecords, nil
}

// BackupResult summarizes an online backup export.
type BackupResult struct {
	Archive []byte `json:"-"`
	Frames  int    `json:"frames"`
	Records int    `json:"records"`
	Bytes   int    `json:"bytes"`
}

// ExportBackup runs TOWER.BACKUP.EXPORT and returns a validated TWRBAK01 archive.
func ExportBackup(cfg resp.Config) (*BackupResult, error) {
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
		return nil, fmt.Errorf("TOWER.BACKUP.EXPORT failed: %s", val.Str)
	}
	if val.Kind != resp.KindArray {
		return nil, fmt.Errorf("unexpected TOWER.BACKUP.EXPORT reply kind: %s", val.Kind)
	}
	frames := make([][]byte, 0, len(val.Array))
	for _, item := range val.Array {
		if item.Kind != resp.KindBulkString {
			return nil, errors.New("unexpected frame entry in TOWER.BACKUP.EXPORT")
		}
		frames = append(frames, []byte(item.Str))
	}
	archive, records, err := EncodeBackupArchive(frames)
	if err != nil {
		return nil, err
	}
	return &BackupResult{
		Archive: archive,
		Frames:  len(frames),
		Records: records,
		Bytes:   len(archive),
	}, nil
}

// WriteFileFsync writes data to path and fsyncs the file descriptor.
func WriteFileFsync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// RestoreResult summarizes an online backup restore.
type RestoreResult struct {
	Frames  int   `json:"frames"`
	Records int64 `json:"records"`
}

// ImportBackup validates a TWRBAK01 archive and restores it via TOWER.BACKUP.IMPORT.
func ImportBackup(cfg resp.Config, archive []byte) (*RestoreResult, error) {
	frames, _, err := DecodeBackupArchive(archive)
	if err != nil {
		return nil, err
	}
	c, err := resp.Dial(cfg)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	var total int64
	for _, frame := range frames {
		val, err := c.Do("TOWER.BACKUP.IMPORT", string(frame))
		if err != nil {
			return nil, err
		}
		if val.IsError() {
			return nil, fmt.Errorf("TOWER.BACKUP.IMPORT failed: %s", val.Str)
		}
		if val.Kind != resp.KindInteger {
			return nil, fmt.Errorf("unexpected TOWER.BACKUP.IMPORT reply kind: %s", val.Kind)
		}
		total += val.Int
	}
	return &RestoreResult{Frames: len(frames), Records: total}, nil
}

// RunMaintenance executes TOWER.COMMIT, TOWER.CHECKPOINT [routing-key], or TOWER.TLS.RELOAD.
func RunMaintenance(cfg resp.Config, action string, routingKey string) (string, error) {
	c, err := resp.Dial(cfg)
	if err != nil {
		return "", err
	}
	defer c.Close()

	var args []string
	switch action {
	case "commit":
		args = []string{"TOWER.COMMIT"}
	case "checkpoint":
		if routingKey != "" {
			args = []string{"TOWER.CHECKPOINT", routingKey}
		} else {
			args = []string{"TOWER.CHECKPOINT"}
		}
	case "tls-reload":
		args = []string{"TOWER.TLS.RELOAD"}
	default:
		return "", fmt.Errorf("unknown maintenance action: %s", action)
	}
	val, err := c.Do(args...)
	if err != nil {
		return "", err
	}
	if val.IsError() {
		return "", fmt.Errorf("%s failed: %s", args[0], val.Str)
	}
	return val.PlainString(), nil
}

// CommandSpec describes a TowerDB RESP command for CLI REPL and Web UI autocomplete.
type CommandSpec struct {
	Name        string `json:"name"`
	Syntax      string `json:"syntax"`
	Category    string `json:"category"`
	Description string `json:"description"`
}

// CommandCatalog lists all supported TowerDB RESP commands.
var CommandCatalog = []CommandSpec{
	// Core KV
	{Name: "GET", Syntax: "GET key", Category: "kv", Description: "Fetch value for key"},
	{Name: "SET", Syntax: "SET key value [NX|XX] [EX s | PX ms | KEEPTTL]", Category: "kv", Description: "Store value with optional condition and TTL"},
	{Name: "DEL", Syntax: "DEL key [key ...]", Category: "kv", Description: "Delete one or more keys"},
	{Name: "UNLINK", Syntax: "UNLINK key [key ...]", Category: "kv", Description: "Delete one or more keys"},
	{Name: "EXISTS", Syntax: "EXISTS key [key ...]", Category: "kv", Description: "Count existing keys"},
	{Name: "MGET", Syntax: "MGET key [key ...]", Category: "kv", Description: "Fetch multiple keys (same owner/slot)"},
	{Name: "MSET", Syntax: "MSET key value [key value ...]", Category: "kv", Description: "Set multiple key-value pairs atomically"},
	{Name: "MSETNX", Syntax: "MSETNX key value [key value ...]", Category: "kv", Description: "Set multiple keys only if none exist"},
	{Name: "INCR", Syntax: "INCR key", Category: "kv", Description: "Increment integer value by 1"},
	{Name: "DECR", Syntax: "DECR key", Category: "kv", Description: "Decrement integer value by 1"},
	{Name: "EXPIRE", Syntax: "EXPIRE key seconds", Category: "kv", Description: "Set key expiration in seconds"},
	{Name: "PEXPIRE", Syntax: "PEXPIRE key milliseconds", Category: "kv", Description: "Set key expiration in milliseconds"},
	{Name: "TTL", Syntax: "TTL key", Category: "kv", Description: "Get remaining TTL in seconds"},
	{Name: "PTTL", Syntax: "PTTL key", Category: "kv", Description: "Get remaining TTL in milliseconds"},
	{Name: "DBSIZE", Syntax: "DBSIZE", Category: "kv", Description: "Approximate live key count across shards"},

	// AdTech Primitives
	{Name: "GETMETA", Syntax: "GETMETA key", Category: "adtech", Description: "Single-lookup [value, pttl_ms, version, value_bytes]"},
	{Name: "CAS", Syntax: "CAS key expected_version new_value [EX s | PX ms]", Category: "adtech", Description: "Optimistic compare-and-swap by 64-bit record version (0 = create)"},
	{Name: "INCRLIMIT", Syntax: "INCRLIMIT key delta limit [EX s | PX ms]", Category: "adtech", Description: "Atomic bounded counter returning [allowed, new_val, remaining]"},
	{Name: "TOUCHTTL", Syntax: "TOUCHTTL key (EX s | PX ms)", Category: "adtech", Description: "Refresh TTL on a live key preserving its binary payload"},
	{Name: "TOWER.MGETPTTL", Syntax: "TOWER.MGETPTTL key [key ...]", Category: "adtech", Description: "Fetch up to 7 (value, pttl) pairs from one snapshot"},

	// Server & Connection
	{Name: "PING", Syntax: "PING [message]", Category: "server", Description: "Test connectivity and latency"},
	{Name: "INFO", Syntax: "INFO", Category: "server", Description: "Retrieve full server, storage, replication, and cluster telemetry"},
	{Name: "CONFIG GET", Syntax: "CONFIG GET pattern", Category: "server", Description: "Inspect runtime configuration parameters"},
	{Name: "COMMAND", Syntax: "COMMAND [COUNT|DOCS]", Category: "server", Description: "List supported Redis/TowerDB commands"},
	{Name: "AUTH", Syntax: "AUTH [username] password", Category: "server", Description: "Authenticate connection (1-arg password or 2-arg ACL)"},
	{Name: "HELLO", Syntax: "HELLO [2|3]", Category: "server", Description: "Negotiate RESP2 or RESP3 protocol version"},
	{Name: "READONLY", Syntax: "READONLY", Category: "cluster", Description: "Allow local reads on replica nodes"},
	{Name: "READWRITE", Syntax: "READWRITE", Category: "cluster", Description: "Restore strict primary routing"},

	// Cluster Discovery
	{Name: "CLUSTER INFO", Syntax: "CLUSTER INFO", Category: "cluster", Description: "Cluster health, slots, known nodes, and epoch"},
	{Name: "CLUSTER NODES", Syntax: "CLUSTER NODES", Category: "cluster", Description: "List cluster nodes, roles, flags, and slot ranges"},
	{Name: "CLUSTER SLOTS", Syntax: "CLUSTER SLOTS", Category: "cluster", Description: "Slot range to primary/replica endpoint mapping"},
	{Name: "CLUSTER KEYSLOT", Syntax: "CLUSTER KEYSLOT key", Category: "cluster", Description: "Compute hash slot for key (honors {hash_tag})"},
	{Name: "CLUSTER MYID", Syntax: "CLUSTER MYID", Category: "cluster", Description: "Return this node's 40-char cluster ID"},

	// Group 0 Control Plane
	{Name: "G0.TOPOLOGY", Syntax: "G0.TOPOLOGY", Category: "g0", Description: "Inspect full Group 0 nodes, namespaces, partitions, and ISR"},
	{Name: "G0.REBALANCE", Syntax: "G0.REBALANCE pid new_primary [owner_core] [FORCE]", Category: "g0", Description: "Move partition primary ownership"},
	{Name: "G0.FAILOVER", Syntax: "G0.FAILOVER pid new_primary [now_ms|FORCE]", Category: "g0", Description: "Promote an ISR replica to partition primary"},
	{Name: "G0.ADD_REPLICA", Syntax: "G0.ADD_REPLICA pid node_id", Category: "g0", Description: "Add replica node to partition"},
	{Name: "G0.REMOVE_REPLICA", Syntax: "G0.REMOVE_REPLICA pid node_id", Category: "g0", Description: "Remove replica node from partition"},
	{Name: "G0.SPLIT_PARTITION", Syntax: "G0.SPLIT_PARTITION src_pid [split_slot]", Category: "g0", Description: "Split a partition into two slot ranges"},

	// Maintenance & Backup
	{Name: "TOWER.COMMIT", Syntax: "TOWER.COMMIT", Category: "maintenance", Description: "Force a storage durability commit (single-shard)"},
	{Name: "TOWER.CHECKPOINT", Syntax: "TOWER.CHECKPOINT [routing-key]", Category: "maintenance", Description: "Queue a bank copy or circular-log checkpoint"},
	{Name: "TOWER.TLS.RELOAD", Syntax: "TOWER.TLS.RELOAD", Category: "maintenance", Description: "Zero-downtime atomic TLS certificate hot-reload"},
	{Name: "TOWER.BACKUP.EXPORT", Syntax: "TOWER.BACKUP.EXPORT", Category: "maintenance", Description: "Export live records as checksummed TWRLIVE1 frames"},
	{Name: "TOWER.REPL.STATS", Syntax: "TOWER.REPL.STATS [routing-key]", Category: "maintenance", Description: "Inspect primary-backup replication statistics"},
}
