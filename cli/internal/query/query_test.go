// SPDX-License-Identifier: BUSL-1.1
package query

import (
	"strings"
	"testing"
	"time"
)

func sampleSnapshot() *Snapshot {
	records := []LiveRecord{
		{Key: "profiles:1", Value: `{"tier":"gold","score":92,"tags":["vip","us"]}`, Namespace: "profiles", ValueType: "json", Bytes: 45, TTLMs: 60000, TTLSec: 60, Slot: int64(CRC16Slot("profiles:1")), NodeID: 1},
		{Key: "profiles:2", Value: `{"tier":"gold","score":78,"tags":["eu"]}`, Namespace: "profiles", ValueType: "json", Bytes: 39, TTLMs: 120000, TTLSec: 120, Slot: int64(CRC16Slot("profiles:2")), NodeID: 2},
		{Key: "profiles:3", Value: `{"tier":"silver","score":55,"tags":["us"]}`, Namespace: "profiles", ValueType: "json", Bytes: 41, TTLMs: -1, TTLSec: -1, Slot: int64(CRC16Slot("profiles:3")), NodeID: 3},
		{Key: "caps:u1", Value: "4", Namespace: "caps", ValueType: "int", Bytes: 1, TTLMs: 30000, TTLSec: 30, Slot: int64(CRC16Slot("caps:u1")), NodeID: 1},
		{Key: "caps:u2", Value: "9", Namespace: "caps", ValueType: "int", Bytes: 1, TTLMs: 45000, TTLSec: 45, Slot: int64(CRC16Slot("caps:u2")), NodeID: 2},
		{Key: "rawkey", Value: "hello-world", Namespace: "", ValueType: "string", Bytes: 11, TTLMs: -1, TTLSec: -1, Slot: int64(CRC16Slot("rawkey")), NodeID: 1},
	}
	now := time.Now()
	return &Snapshot{
		Endpoint:     "127.0.0.1:6380",
		Records:      records,
		NodesQueried: []string{"127.0.0.1:6381", "127.0.0.1:6382", "127.0.0.1:6383"},
		ScannedAt:    now,
		ScanMs:       1.5,
		Profile:      BuildProfile(records, []string{"127.0.0.1:6381", "127.0.0.1:6382", "127.0.0.1:6383"}, false, now.UnixMilli()),
	}
}

func TestQueryJSONPathAndFiltering(t *testing.T) {
	snap := sampleSnapshot()
	res, err := Execute(
		"SELECT key, $.tier AS tier, $.score AS score, $.tags[0] AS primary_tag FROM profiles WHERE $.tier = 'gold' AND $.score > 80 ORDER BY $.score DESC",
		snap, false, true,
	)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.ReturnedRows != 1 {
		t.Fatalf("expected 1 row, got %d: %+v", res.ReturnedRows, res.Rows)
	}
	if res.Rows[0][0] != "profiles:1" || res.Rows[0][1] != "gold" || res.Rows[0][3] != "vip" {
		t.Fatalf("unexpected row: %+v", res.Rows[0])
	}
	if res.Profile == nil || len(res.Profile.JSONPaths) == 0 {
		t.Fatalf("expected discovered json paths in profile: %+v", res.Profile)
	}
}

func TestQueryGroupByAggregatesAndHaving(t *testing.T) {
	snap := sampleSnapshot()
	res, err := Execute(
		"SELECT $.tier AS tier, COUNT(*) AS cnt, AVG($.score) AS avg_score, P95($.score) AS p95_score FROM * WHERE $.tier IS NOT NULL GROUP BY $.tier HAVING COUNT(*) >= 1 ORDER BY cnt DESC, tier ASC",
		snap, false, false,
	)
	if err != nil {
		t.Fatalf("Execute group by failed: %v", err)
	}
	if res.ReturnedRows != 2 {
		t.Fatalf("expected 2 groups, got %d: %+v", res.ReturnedRows, res.Rows)
	}
	if res.Rows[0][0] != "gold" || res.Rows[0][1] != int64(2) || res.Rows[0][2] != int64(85) {
		t.Fatalf("unexpected gold group: %+v", res.Rows[0])
	}
	if res.Rows[1][0] != "silver" || res.Rows[1][1] != int64(1) {
		t.Fatalf("unexpected silver group: %+v", res.Rows[1])
	}
	if res.SuggestedChart.Type == "table" {
		t.Fatalf("expected visual chart suggestion for grouped query, got %+v", res.SuggestedChart)
	}
}

func TestQueryLikeRegexInAndCSV(t *testing.T) {
	snap := sampleSnapshot()
	res, err := Execute(
		"SELECT key, namespace, value FROM * WHERE key LIKE 'caps:%' OR namespace IN ('profiles') AND key =~ 'profiles:[12]' ORDER BY key ASC",
		snap, false, false,
	)
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.ReturnedRows != 4 {
		t.Fatalf("expected 4 rows, got %d: %+v", res.ReturnedRows, res.Rows)
	}

	csvBytes, err := res.ToCSV()
	if err != nil {
		t.Fatalf("ToCSV failed: %v", err)
	}
	csvStr := string(csvBytes)
	if !strings.HasPrefix(csvStr, "key,namespace,value\n") || !strings.Contains(csvStr, "caps:u1,caps,4") {
		t.Fatalf("unexpected CSV output:\n%s", csvStr)
	}
}

func TestCRC16SlotWithHashTag(t *testing.T) {
	s1 := CRC16Slot("profiles:{user42}:a")
	s2 := CRC16Slot("caps:{user42}:b")
	if s1 != s2 {
		t.Fatalf("expected identical slots for shared hash tag, got %d != %d", s1, s2)
	}
	// Standard Redis Cluster test vector: CRC16("123456789") & 16383 == 0x31C3 & 0x3FFF == 12739
	if got := CRC16Slot("123456789"); got != (0x31C3 & 16383) {
		t.Fatalf("CRC16Slot('123456789') = %d, want %d", got, 0x31C3&16383)
	}
}

func TestCatalogAndMetadataQueries(t *testing.T) {
	snap := sampleSnapshot()
	cat := BuildCatalog(snap, nil, nil)
	if cat.Database.Name != "db0" || cat.Database.Keys != 6 || len(cat.Namespaces) != 3 {
		t.Fatalf("unexpected catalog: %+v", cat)
	}

	// SHOW DATABASES
	dbRes, err := Execute("SHOW DATABASES", snap, false, false)
	if err != nil || dbRes.ReturnedRows != 1 || dbRes.Rows[0][0] != "db0" {
		t.Fatalf("SHOW DATABASES failed: res=%+v err=%v", dbRes, err)
	}

	// SHOW NAMESPACES / SHOW TABLES
	nsRes, err := Execute("SHOW NAMESPACES", snap, false, false)
	if err != nil || nsRes.ReturnedRows != 3 {
		t.Fatalf("SHOW NAMESPACES failed: res=%+v err=%v", nsRes, err)
	}
	tblRes, err := Execute("SHOW TABLES", snap, false, false)
	if err != nil || tblRes.ReturnedRows != 3 {
		t.Fatalf("SHOW TABLES failed: res=%+v err=%v", tblRes, err)
	}

	// DESCRIBE profiles
	descRes, err := Execute("DESCRIBE profiles", snap, false, false)
	if err != nil || descRes.ReturnedRows < 6 {
		t.Fatalf("DESCRIBE profiles failed: res=%+v err=%v", descRes, err)
	}
}
