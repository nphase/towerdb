// SPDX-License-Identifier: BUSL-1.1
package tower

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func TestParseInfo(t *testing.T) {
	raw := "# Server\r\n" +
		"towerdb_version:0.1\r\n" +
		"durability:durable\r\n" +
		"connected_clients:12\r\n" +
		"total_commands_processed:100500\r\n" +
		"rejected_commands:2\r\n" +
		"storage_refusals:1\r\n" +
		"keys:4200\r\n" +
		"logical_bytes:1048576\r\n" +
		"cache_mib:64\r\n" +
		"cache_page_hits:900\r\n" +
		"cache_page_misses:100\r\n" +
		"pages_read:1500\r\n" +
		"pages_written:250\r\n" +
		"reactor_0_cpu:2\r\n" +
		"reactor_0_keys:2100\r\n" +
		"reactor_0_accepted:6\r\n" +
		"reactor_1_cpu:3\r\n" +
		"reactor_1_keys:2100\r\n" +
		"reactor_1_accepted:6\r\n" +
		"# Cluster\r\n" +
		"cluster_enabled:1\r\n" +
		"cluster_node_id:2\r\n" +
		"cluster_g0_leader:1\r\n" +
		"cluster_topology_epoch:9\r\n" +
		"cluster_known_nodes:3\r\n" +
		"cluster_partitions:6\r\n" +
		"cluster_slot_scheme:crc16_16384\r\n" +
		"namespaces:2\r\n" +
		"namespace_profiles:durability=periodic,flush_interval_ms=10,default_ttl_ms=86400000\r\n" +
		"namespace_caps:durability=durable,flush_interval_ms=0,default_ttl_ms=3600000\r\n"

	snap := ParseInfo(raw)
	if snap.Keys != 4200 || snap.CacheHitRatePct != 90.0 {
		t.Fatalf("unexpected KPI parse: keys=%d hit=%.2f", snap.Keys, snap.CacheHitRatePct)
	}
	if len(snap.Reactors) != 2 || snap.Reactors[0].CPU != 2 || snap.Reactors[1].Keys != 2100 {
		t.Fatalf("unexpected reactors: %+v", snap.Reactors)
	}
	if len(snap.Namespaces) != 2 || snap.Namespaces[0].Name != "caps" || snap.Namespaces[1].Name != "profiles" {
		t.Fatalf("unexpected namespaces: %+v", snap.Namespaces)
	}
	if !snap.ClusterEnabled || !snap.ClusterG0Leader || snap.ClusterTopologyEpoch != 9 {
		t.Fatalf("unexpected cluster fields: %+v", snap)
	}
}

func TestParseG0TopologyAndDrainPick(t *testing.T) {
	raw := "topology_epoch=7 scheme=crc16_16384 slots=16384 partitions=2 rf=3 nodes=3 namespaces=1\n" +
		"node=1 host=127.0.0.1 client_port=6381 repl_port=16381 cores=2 alive=1 heartbeat_ms=1000\n" +
		"node=2 host=127.0.0.1 client_port=6382 repl_port=16382 cores=2 alive=1 heartbeat_ms=1001\n" +
		"node=3 host=127.0.0.1 client_port=6383 repl_port=16383 cores=2 alive=0 heartbeat_ms=500\n" +
		"ns=profiles durability=periodic flush_ms=10 default_ttl_ms=60000\n" +
		"part=0 slots=0-8191 epoch=3 primary=1:0 replicas=1,2,3 isr=1,2,3 lease_until=9999\n" +
		"part=1 slots=8192-16383 epoch=4 primary=2:1 replicas=2,3,1 isr=2,1 lease_until=9999\n"

	topo, err := ParseG0Topology(raw)
	if err != nil {
		t.Fatalf("parse topology failed: %v", err)
	}
	if topo.TopologyEpoch != 7 || topo.Slots != 16384 || len(topo.Nodes) != 3 || len(topo.Partitions) != 2 {
		t.Fatalf("unexpected topology header/counts: %+v", topo)
	}
	if target := PickDrainTarget(topo, topo.Partitions[0], 1); target != 2 {
		t.Fatalf("expected drain target 2, got %d", target)
	}
	if target := PickDrainTarget(topo, topo.Partitions[1], 2); target != 1 {
		t.Fatalf("expected drain target 1, got %d", target)
	}
}

func TestBackupArchiveRoundTripAndValidation(t *testing.T) {
	// Build a valid synthetic TWRLIVE1 frame with 1 record
	var body bytes.Buffer
	body.WriteString(LiveChunkMagic)
	_ = binary.Write(&body, binary.LittleEndian, uint32(0)) // partition_id
	_ = binary.Write(&body, binary.LittleEndian, uint64(1)) // epoch
	_ = binary.Write(&body, binary.LittleEndian, uint64(5)) // base_lsn
	_ = binary.Write(&body, binary.LittleEndian, uint32(0)) // chunk_index
	body.WriteByte(1)                                       // final_chunk
	_ = binary.Write(&body, binary.LittleEndian, uint32(1)) // record count
	// Record: [expires:8][klen:2][vlen:4][key][val]
	_ = binary.Write(&body, binary.LittleEndian, uint64(0))
	_ = binary.Write(&body, binary.LittleEndian, uint16(3))
	_ = binary.Write(&body, binary.LittleEndian, uint32(5))
	body.WriteString("foo")
	body.WriteString("hello")

	crc := crc32.Checksum(body.Bytes(), crc32cTable)
	var frame bytes.Buffer
	frame.Write(body.Bytes())
	_ = binary.Write(&frame, binary.LittleEndian, crc)
	_ = binary.Write(&frame, binary.LittleEndian, uint64(0x123456789abcdef0)) // synthetic hash_key

	archive, records, err := EncodeBackupArchive([][]byte{frame.Bytes()})
	if err != nil {
		t.Fatalf("EncodeBackupArchive failed: %v", err)
	}
	if records != 1 {
		t.Fatalf("expected 1 record, got %d", records)
	}

	frames, decRecords, err := DecodeBackupArchive(archive)
	if err != nil {
		t.Fatalf("DecodeBackupArchive failed: %v", err)
	}
	if len(frames) != 1 || decRecords != 1 {
		t.Fatalf("unexpected decode result: frames=%d records=%d", len(frames), decRecords)
	}

	// Corrupt a byte inside payload and ensure CRC32C catches it
	bad := append([]byte(nil), archive...)
	bad[len(bad)-15] ^= 0xff
	if _, _, err := DecodeBackupArchive(bad); err == nil {
		t.Fatal("expected CRC32C validation error on corrupted archive")
	}
}

func TestProfileStore(t *testing.T) {
	t.Setenv("TOWER_CONFIG_DIR", t.TempDir())
	store, err := LoadProfiles()
	if err != nil {
		t.Fatalf("LoadProfiles failed: %v", err)
	}
	store.Profiles["local"] = Profile{Name: "local", Host: "127.0.0.1", Port: 6380, Password: "secret"}
	store.Default = "local"
	if err := store.Save(); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	reloaded, err := LoadProfiles()
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	pub := reloaded.ListPublic()
	if len(pub) != 1 || !pub[0].HasPassword || !pub[0].IsDefault {
		t.Fatalf("unexpected public profiles: %+v", pub)
	}
}
