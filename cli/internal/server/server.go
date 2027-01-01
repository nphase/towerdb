// SPDX-License-Identifier: BUSL-1.1
package server

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/towerdb/tower-cli/internal/query"
	"github.com/towerdb/tower-cli/internal/resp"
	"github.com/towerdb/tower-cli/internal/tower"
)

// Server serves the TowerDB Studio HTTP/SSE API and embedded SPA assets.
type Server struct {
	mu            sync.RWMutex
	cfg           resp.Config
	activeProfile string
	assets        fs.FS
	mux           *http.ServeMux
	qcache        *query.SnapshotCache
}

// New creates a new Studio HTTP server.
func New(initialCfg resp.Config, activeProfile string, assets fs.FS) *Server {
	if initialCfg.Host == "" {
		initialCfg.Host = "127.0.0.1"
	}
	if initialCfg.Port == 0 {
		initialCfg.Port = 6380
	}
	if initialCfg.Timeout <= 0 {
		initialCfg.Timeout = 5 * time.Second
	}
	s := &Server{
		cfg:           initialCfg,
		activeProfile: activeProfile,
		assets:        assets,
		mux:           http.NewServeMux(),
		qcache:        query.NewSnapshotCache(5 * time.Second),
	}
	s.routes()
	return s
}

// Handler returns the http.Handler for the server.
func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) currentConfig() (resp.Config, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg, s.activeProfile
}

func (s *Server) setConfig(cfg resp.Config, profile string) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	s.activeProfile = profile
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/health", s.handleHealth)
	s.mux.HandleFunc("GET /api/commands", s.handleCommands)
	s.mux.HandleFunc("GET /api/connection", s.handleGetConnection)
	s.mux.HandleFunc("POST /api/connection", s.handleSetConnection)
	s.mux.HandleFunc("POST /api/connection/test", s.handleTestConnection)

	s.mux.HandleFunc("GET /api/profiles", s.handleListProfiles)
	s.mux.HandleFunc("POST /api/profiles", s.handleSaveProfile)
	s.mux.HandleFunc("DELETE /api/profiles/{name}", s.handleDeleteProfile)
	s.mux.HandleFunc("POST /api/profiles/{name}/default", s.handleSetDefaultProfile)
	s.mux.HandleFunc("POST /api/profiles/{name}/activate", s.handleActivateProfile)

	s.mux.HandleFunc("GET /api/snapshot", s.handleSnapshot)
	s.mux.HandleFunc("GET /api/stream", s.handleStream)
	s.mux.HandleFunc("POST /api/exec", s.handleExec)

	s.mux.HandleFunc("POST /api/query", s.handleQuery)
	s.mux.HandleFunc("GET /api/query/profile", s.handleQueryProfile)
	s.mux.HandleFunc("POST /api/query/export", s.handleQueryExport)

	s.mux.HandleFunc("GET /api/catalog", s.handleCatalog)
	s.mux.HandleFunc("POST /api/catalog/namespace-policy", s.handleCatalogConfigureNS)
	s.mux.HandleFunc("POST /api/catalog/record", s.handleCatalogPutRecord)
	s.mux.HandleFunc("DELETE /api/catalog/record", s.handleCatalogDeleteRecord)
	s.mux.HandleFunc("POST /api/catalog/record/touch-ttl", s.handleCatalogTouchTTL)

	s.mux.HandleFunc("POST /api/cluster/rebalance", s.handleClusterRebalance)
	s.mux.HandleFunc("POST /api/cluster/failover", s.handleClusterFailover)
	s.mux.HandleFunc("POST /api/cluster/drain", s.handleClusterDrain)
	s.mux.HandleFunc("POST /api/cluster/add-replica", s.handleClusterAddReplica)
	s.mux.HandleFunc("POST /api/cluster/remove-replica", s.handleClusterRemoveReplica)
	s.mux.HandleFunc("POST /api/cluster/split", s.handleClusterSplit)
	s.mux.HandleFunc("POST /api/cluster/migrate-slots", s.handleClusterMigrateSlots)

	s.mux.HandleFunc("POST /api/maintenance/commit", s.handleMaintenanceCommit)
	s.mux.HandleFunc("POST /api/maintenance/checkpoint", s.handleMaintenanceCheckpoint)
	s.mux.HandleFunc("POST /api/maintenance/tls-reload", s.handleMaintenanceTLSReload)
	s.mux.HandleFunc("GET /api/backup/export", s.handleBackupExport)
	s.mux.HandleFunc("POST /api/backup/import", s.handleBackupImport)

	s.mux.HandleFunc("/", s.handleSPA)
}

func (s *Server) handleSPA(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeError(w, http.StatusNotFound, "unknown API route")
		return
	}
	if s.assets == nil {
		writeError(w, http.StatusNotFound, "UI assets unavailable")
		return
	}

	cleaned := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
	if cleaned == "" || cleaned == "." {
		cleaned = "index.html"
	}

	if f, err := s.assets.Open(cleaned); err == nil {
		defer f.Close()
		if stat, err := f.Stat(); err == nil && !stat.IsDir() {
			http.FileServer(http.FS(s.assets)).ServeHTTP(w, r)
			return
		}
	}

	// SPA fallback to index.html
	data, err := fs.ReadFile(s.assets, "index.html")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "index.html missing")
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	cfg, profile := s.currentConfig()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"endpoint":       cfg.Address(),
		"active_profile": profile,
	})
}

func (s *Server) handleCommands(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"commands": tower.CommandCatalog,
	})
}

type connectionDTO struct {
	Host           string `json:"host"`
	Port           int    `json:"port"`
	User           string `json:"user,omitempty"`
	Password       string `json:"password,omitempty"`
	HasPassword    bool   `json:"has_password"`
	TLSCA          string `json:"tls_ca,omitempty"`
	TLSCert        string `json:"tls_cert,omitempty"`
	TLSKey         string `json:"tls_key,omitempty"`
	TLSServerName  string `json:"tls_server_name,omitempty"`
	TLSEnabled     bool   `json:"tls_enabled"`
	ClusterRouting bool   `json:"cluster_routing"`
	ReadOnly       bool   `json:"read_only"`
	ActiveProfile  string `json:"active_profile,omitempty"`
}

func (s *Server) handleGetConnection(w http.ResponseWriter, r *http.Request) {
	cfg, profile := s.currentConfig()
	writeJSON(w, http.StatusOK, connectionDTO{
		Host:           cfg.Host,
		Port:           cfg.Port,
		User:           cfg.User,
		HasPassword:    cfg.Password != "",
		TLSCA:          cfg.TLSCA,
		TLSCert:        cfg.TLSCert,
		TLSKey:         cfg.TLSKey,
		TLSServerName:  cfg.TLSServerName,
		TLSEnabled:     cfg.TLSEnabled(),
		ClusterRouting: cfg.ClusterRouting,
		ReadOnly:       cfg.ReadOnly,
		ActiveProfile:  profile,
	})
}

func (s *Server) handleSetConnection(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Host           string  `json:"host"`
		Port           int     `json:"port"`
		User           string  `json:"user"`
		Password       *string `json:"password"`
		TLSCA          string  `json:"tls_ca"`
		TLSCert        string  `json:"tls_cert"`
		TLSKey         string  `json:"tls_key"`
		TLSServerName  string  `json:"tls_server_name"`
		ClusterRouting bool    `json:"cluster_routing"`
		ReadOnly       bool    `json:"read_only"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Host == "" {
		req.Host = "127.0.0.1"
	}
	if req.Port <= 0 || req.Port > 65535 {
		writeError(w, http.StatusBadRequest, "port must be 1..65535")
		return
	}
	cur, _ := s.currentConfig()
	pw := cur.Password
	if req.Password != nil {
		pw = *req.Password
	}
	next := resp.Config{
		Host:           req.Host,
		Port:           req.Port,
		User:           req.User,
		Password:       pw,
		TLSCA:          req.TLSCA,
		TLSCert:        req.TLSCert,
		TLSKey:         req.TLSKey,
		TLSServerName:  req.TLSServerName,
		Timeout:        5 * time.Second,
		ClusterRouting: req.ClusterRouting,
		ReadOnly:       req.ReadOnly,
	}
	s.setConfig(next, "")
	s.handleGetConnection(w, r)
}

func (s *Server) handleTestConnection(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Host          string  `json:"host"`
		Port          int     `json:"port"`
		User          string  `json:"user"`
		Password      *string `json:"password"`
		TLSCA         string  `json:"tls_ca"`
		TLSCert       string  `json:"tls_cert"`
		TLSKey        string  `json:"tls_key"`
		TLSServerName string  `json:"tls_server_name"`
		ProfileName   string  `json:"profile_name"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	var cfg resp.Config
	if req.ProfileName != "" {
		store, err := tower.LoadProfiles()
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		p, ok := store.Profiles[req.ProfileName]
		if !ok {
			writeError(w, http.StatusNotFound, "profile not found")
			return
		}
		cfg = p.ToConfig(4 * time.Second)
	} else {
		if req.Host == "" {
			req.Host = "127.0.0.1"
		}
		if req.Port <= 0 || req.Port > 65535 {
			writeError(w, http.StatusBadRequest, "port must be 1..65535")
			return
		}
		pw := ""
		if req.Password != nil {
			pw = *req.Password
		}
		cfg = resp.Config{
			Host:          req.Host,
			Port:          req.Port,
			User:          req.User,
			Password:      pw,
			TLSCA:         req.TLSCA,
			TLSCert:       req.TLSCert,
			TLSKey:        req.TLSKey,
			TLSServerName: req.TLSServerName,
			Timeout:       4 * time.Second,
		}
	}

	start := time.Now()
	c, err := resp.Dial(cfg)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         false,
			"error":      err.Error(),
			"latency_ms": float64(time.Since(start).Microseconds()) / 1000.0,
		})
		return
	}
	defer c.Close()

	val, err := c.Do("PING")
	lat := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": err.Error(), "latency_ms": lat})
		return
	}
	info, _ := tower.FetchInfo(c)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":              !val.IsError(),
		"reply":           val.PlainString(),
		"latency_ms":      lat,
		"version":         info.Version,
		"durability":      info.Durability,
		"cluster_enabled": info.ClusterEnabled,
		"read_only":       info.ReadOnly,
	})
}

func (s *Server) handleListProfiles(w http.ResponseWriter, r *http.Request) {
	store, err := tower.LoadProfiles()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	_, active := s.currentConfig()
	writeJSON(w, http.StatusOK, map[string]any{
		"profiles":       store.ListPublic(),
		"default":        store.Default,
		"active_profile": active,
		"path":           tower.ProfilesPath(),
	})
}

func (s *Server) handleSaveProfile(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name           string  `json:"name"`
		Host           string  `json:"host"`
		Port           int     `json:"port"`
		User           string  `json:"user"`
		Password       *string `json:"password"`
		TLSCA          string  `json:"tls_ca"`
		TLSCert        string  `json:"tls_cert"`
		TLSKey         string  `json:"tls_key"`
		TLSServerName  string  `json:"tls_server_name"`
		ClusterRouting bool    `json:"cluster_routing"`
		ReadOnly       bool    `json:"read_only"`
		Description    string  `json:"description"`
		SetDefault     bool    `json:"set_default"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || strings.ContainsAny(req.Name, "/\\") {
		writeError(w, http.StatusBadRequest, "invalid profile name")
		return
	}
	if req.Host == "" {
		req.Host = "127.0.0.1"
	}
	if req.Port <= 0 || req.Port > 65535 {
		writeError(w, http.StatusBadRequest, "port must be 1..65535")
		return
	}

	store, err := tower.LoadProfiles()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	pw := ""
	if existing, ok := store.Profiles[req.Name]; ok {
		pw = existing.Password
	}
	if req.Password != nil {
		pw = *req.Password
	}

	store.Profiles[req.Name] = tower.Profile{
		Name:           req.Name,
		Host:           req.Host,
		Port:           req.Port,
		User:           req.User,
		Password:       pw,
		TLSCA:          req.TLSCA,
		TLSCert:        req.TLSCert,
		TLSKey:         req.TLSKey,
		TLSServerName:  req.TLSServerName,
		ClusterRouting: req.ClusterRouting,
		ReadOnly:       req.ReadOnly,
		Description:    req.Description,
	}
	if req.SetDefault || store.Default == "" {
		store.Default = req.Name
	}
	if err := store.Save(); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.handleListProfiles(w, r)
}

func (s *Server) handleDeleteProfile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	store, err := tower.LoadProfiles()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if _, ok := store.Profiles[name]; !ok {
		writeError(w, http.StatusNotFound, "profile not found")
		return
	}
	delete(store.Profiles, name)
	if store.Default == name {
		store.Default = ""
	}
	if err := store.Save(); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.handleListProfiles(w, r)
}

func (s *Server) handleSetDefaultProfile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	store, err := tower.LoadProfiles()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if _, ok := store.Profiles[name]; !ok {
		writeError(w, http.StatusNotFound, "profile not found")
		return
	}
	store.Default = name
	if err := store.Save(); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.handleListProfiles(w, r)
}

func (s *Server) handleActivateProfile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	store, err := tower.LoadProfiles()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	p, ok := store.Profiles[name]
	if !ok {
		writeError(w, http.StatusNotFound, "profile not found")
		return
	}
	s.setConfig(p.ToConfig(5*time.Second), name)
	s.handleGetConnection(w, r)
}

// SnapshotPayload is returned by /api/snapshot and streamed over /api/stream.
type SnapshotPayload struct {
	TimestampMs   int64                `json:"timestamp_ms"`
	Connected     bool                 `json:"connected"`
	Endpoint      string               `json:"endpoint"`
	ActiveProfile string               `json:"active_profile,omitempty"`
	TLSEnabled    bool                 `json:"tls_enabled"`
	LatencyMs     float64              `json:"latency_ms"`
	Error         string               `json:"error,omitempty"`
	Info          *tower.InfoSnapshot  `json:"info,omitempty"`
	Config        map[string]string    `json:"config,omitempty"`
	ClusterInfo   *tower.ClusterInfo   `json:"cluster_info,omitempty"`
	ClusterNodes  []tower.ClusterNode  `json:"cluster_nodes,omitempty"`
	Topology      *tower.G0Topology    `json:"topology,omitempty"`
}

func (s *Server) collectSnapshot(includeConfig bool) SnapshotPayload {
	cfg, profile := s.currentConfig()
	now := time.Now()
	payload := SnapshotPayload{
		TimestampMs:   now.UnixMilli(),
		Endpoint:      cfg.Address(),
		ActiveProfile: profile,
		TLSEnabled:    cfg.TLSEnabled(),
	}

	c, err := resp.Dial(cfg)
	if err != nil {
		payload.Error = err.Error()
		payload.LatencyMs = float64(time.Since(now).Microseconds()) / 1000.0
		return payload
	}
	defer c.Close()

	info, err := tower.FetchInfo(c)
	payload.LatencyMs = float64(time.Since(now).Microseconds()) / 1000.0
	if err != nil {
		payload.Error = err.Error()
		return payload
	}
	payload.Connected = true
	payload.Info = &info

	if includeConfig {
		if conf, err := tower.FetchConfig(c, "*"); err == nil {
			payload.Config = conf
		}
	}

	if info.ClusterEnabled {
		if ciVal, err := c.Do("CLUSTER", "INFO"); err == nil && !ciVal.IsError() {
			ci := tower.ParseClusterInfo(ciVal.Str)
			payload.ClusterInfo = &ci
		}
		if cnVal, err := c.Do("CLUSTER", "NODES"); err == nil && !cnVal.IsError() {
			payload.ClusterNodes = tower.ParseClusterNodes(cnVal.Str)
		}
		if topoVal, err := c.Do("G0.TOPOLOGY"); err == nil && !topoVal.IsError() && topoVal.Kind == resp.KindBulkString {
			if topo, err := tower.ParseG0Topology(topoVal.Str); err == nil {
				payload.Topology = topo
			}
		}
	}

	return payload
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.collectSnapshot(true))
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	intervalMs := 1500
	if q := r.URL.Query().Get("interval"); q != "" {
		if n, err := strconv.Atoi(q); err == nil {
			if n < 500 {
				n = 500
			}
			if n > 10000 {
				n = 10000
			}
			intervalMs = n
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	send := func(includeConfig bool) bool {
		snap := s.collectSnapshot(includeConfig)
		b, err := json.Marshal(snap)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", b); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !send(true) {
		return
	}

	ticker := time.NewTicker(time.Duration(intervalMs) * time.Millisecond)
	defer ticker.Stop()

	tickCount := 0
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			tickCount++
			if !send(tickCount%5 == 0) {
				return
			}
		}
	}
}

func (s *Server) handleExec(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Command        string   `json:"command"`
		Args           []string `json:"args"`
		ClusterRouting *bool    `json:"cluster_routing"`
		ReadOnly       *bool    `json:"read_only"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	args := req.Args
	if len(args) == 0 && strings.TrimSpace(req.Command) != "" {
		parsed, err := resp.SplitCommand(req.Command)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		args = parsed
	}
	if len(args) == 0 {
		writeError(w, http.StatusBadRequest, "command is empty")
		return
	}

	cfg, _ := s.currentConfig()
	if req.ClusterRouting != nil {
		cfg.ClusterRouting = *req.ClusterRouting
	}
	if req.ReadOnly != nil {
		cfg.ReadOnly = *req.ReadOnly
	}

	res, err := resp.DoRouted(cfg, args...)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":         false,
			"error":      err.Error(),
			"endpoint":   res.Endpoint,
			"redirected": res.Redirected,
			"redirect":   res.Redirect,
		})
		return
	}

	annotation := decodeAdTechAnnotation(strings.ToUpper(args[0]), res.Value)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         !res.Value.IsError(),
		"args":       args,
		"value":      res.Value,
		"native":     res.Value.ToNative(),
		"formatted":  resp.FormatCLI(res.Value, 0),
		"latency_ms": res.LatencyMs,
		"endpoint":   res.Endpoint,
		"redirected": res.Redirected,
		"redirect":   res.Redirect,
		"attempts":   res.Attempts,
		"annotation": annotation,
	})
}

func decodeAdTechAnnotation(op string, v resp.Value) map[string]any {
	if v.Kind != resp.KindArray {
		return nil
	}
	switch op {
	case "GETMETA":
		if len(v.Array) == 4 {
			return map[string]any{
				"type":        "GETMETA",
				"value":       v.Array[0].Str,
				"pttl_ms":     v.Array[1].Int,
				"version":     v.Array[2].Str,
				"value_bytes": v.Array[3].Int,
			}
		}
	case "INCRLIMIT":
		if len(v.Array) == 3 {
			return map[string]any{
				"type":      "INCRLIMIT",
				"allowed":   v.Array[0].Int == 1,
				"new_value": v.Array[1].Int,
				"remaining": v.Array[2].Int,
			}
		}
	case "CAS":
		if len(v.Array) == 2 {
			return map[string]any{
				"type":    "CAS",
				"swapped": v.Array[0].Int == 1,
				"version": v.Array[1].Str,
			}
		}
	}
	return nil
}

func (s *Server) handleClusterRebalance(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PartitionID uint32 `json:"partition_id"`
		NewPrimary  int    `json:"new_primary"`
		OwnerCore   uint32 `json:"owner_core"`
		Force       bool   `json:"force"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	epoch, err := tower.ClusterRebalance(cfg, req.PartitionID, req.NewPrimary, req.OwnerCore, req.Force)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"partition_id": req.PartitionID,
		"new_primary":  req.NewPrimary,
		"owner_core":   req.OwnerCore,
		"epoch":        epoch,
	})
}

func (s *Server) handleClusterFailover(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PartitionID uint32 `json:"partition_id"`
		NewPrimary  int    `json:"new_primary"`
		Force       bool   `json:"force"`
		NowMs       uint64 `json:"now_ms"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	epoch, err := tower.ClusterFailover(cfg, req.PartitionID, req.NewPrimary, req.Force, req.NowMs)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":           true,
		"partition_id": req.PartitionID,
		"new_primary":  req.NewPrimary,
		"epoch":        epoch,
	})
}

func (s *Server) handleClusterDrain(w http.ResponseWriter, r *http.Request) {
	var req struct {
		NodeID int `json:"node_id"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	moves, err := tower.ClusterDrain(cfg, req.NodeID)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"node_id": req.NodeID,
		"moved":   len(moves),
		"moves":   moves,
	})
}

func (s *Server) handleClusterAddReplica(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PartitionID uint32 `json:"partition_id"`
		NodeID      int    `json:"node_id"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	reply, err := tower.ClusterAddReplica(cfg, req.PartitionID, req.NodeID)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "reply": reply})
}

func (s *Server) handleClusterRemoveReplica(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PartitionID uint32 `json:"partition_id"`
		NodeID      int    `json:"node_id"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	reply, err := tower.ClusterRemoveReplica(cfg, req.PartitionID, req.NodeID)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "reply": reply})
}

func (s *Server) handleClusterSplit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SrcPartition uint32  `json:"src_partition"`
		SplitSlot    *uint32 `json:"split_slot"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	newPart, err := tower.ClusterSplit(cfg, req.SrcPartition, req.SplitSlot)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "new_partition": newPart})
}

func (s *Server) handleClusterMigrateSlots(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SrcPartition uint32 `json:"src_partition"`
		DstPartition uint32 `json:"dst_partition"`
		SlotLo       uint32 `json:"slot_lo"`
		SlotHi       uint32 `json:"slot_hi"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	res, err := tower.ClusterMigrateSlots(cfg, req.SrcPartition, req.DstPartition, req.SlotLo, req.SlotHi)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": res})
}

func (s *Server) handleMaintenanceCommit(w http.ResponseWriter, r *http.Request) {
	cfg, _ := s.currentConfig()
	reply, err := tower.RunMaintenance(cfg, "commit", "")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "reply": reply})
}

func (s *Server) handleMaintenanceCheckpoint(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RoutingKey string `json:"routing_key"`
	}
	_ = decodeJSON(r, &req)
	cfg, _ := s.currentConfig()
	reply, err := tower.RunMaintenance(cfg, "checkpoint", req.RoutingKey)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "reply": reply})
}

func (s *Server) handleMaintenanceTLSReload(w http.ResponseWriter, r *http.Request) {
	cfg, _ := s.currentConfig()
	reply, err := tower.RunMaintenance(cfg, "tls-reload", "")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "reply": reply})
}

func (s *Server) handleBackupExport(w http.ResponseWriter, r *http.Request) {
	cfg, _ := s.currentConfig()
	res, err := tower.ExportBackup(cfg)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	filename := fmt.Sprintf("towerdb-backup-%s.twrbak", time.Now().UTC().Format("20060102-150405"))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))
	w.Header().Set("X-Tower-Frames", strconv.Itoa(res.Frames))
	w.Header().Set("X-Tower-Records", strconv.Itoa(res.Records))
	w.Header().Set("X-Tower-Bytes", strconv.Itoa(res.Bytes))
	w.Header().Set("Access-Control-Expose-Headers", "X-Tower-Frames, X-Tower-Records, X-Tower-Bytes, Content-Disposition")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Archive)
}

func (s *Server) handleBackupImport(w http.ResponseWriter, r *http.Request) {
	const maxArchiveBytes = 256 << 20 // 256 MiB
	var data []byte
	var err error

	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			writeError(w, http.StatusBadRequest, "invalid multipart upload: "+err.Error())
			return
		}
		file, _, err := r.FormFile("file")
		if err != nil {
			writeError(w, http.StatusBadRequest, "missing multipart field 'file'")
			return
		}
		defer file.Close()
		data, err = io.ReadAll(io.LimitReader(file, maxArchiveBytes))
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	} else {
		data, err = io.ReadAll(io.LimitReader(r.Body, maxArchiveBytes))
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	cfg, _ := s.currentConfig()
	res, err := tower.ImportBackup(cfg, data)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"frames":  res.Frames,
		"records": res.Records,
	})
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SQL            string `json:"sql"`
		Refresh        bool   `json:"refresh"`
		MaxRecords     int    `json:"max_records"`
		IncludeProfile bool   `json:"include_profile"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.SQL) == "" {
		req.SQL = "SELECT * FROM * LIMIT 100"
	}
	cfg, _ := s.currentConfig()
	snap, cached, err := s.qcache.GetOrScan(cfg, req.MaxRecords, req.Refresh)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	res, err := query.Execute(req.SQL, snap, cached, req.IncludeProfile)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleQueryProfile(w http.ResponseWriter, r *http.Request) {
	refresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"
	maxRecs := 250_000
	if q := r.URL.Query().Get("max_records"); q != "" {
		if n, err := strconv.Atoi(q); err == nil && n > 0 {
			maxRecs = n
		}
	}
	cfg, _ := s.currentConfig()
	snap, cached, err := s.qcache.GetOrScan(cfg, maxRecs, refresh)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"profile": snap.Profile,
		"scan_ms": snap.ScanMs,
		"cached":  cached,
	})
}

func (s *Server) handleQueryExport(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SQL        string `json:"sql"`
		Format     string `json:"format"`
		Refresh    bool   `json:"refresh"`
		MaxRecords int    `json:"max_records"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.SQL) == "" {
		req.SQL = "SELECT * FROM * LIMIT 1000"
	}
	cfg, _ := s.currentConfig()
	snap, cached, err := s.qcache.GetOrScan(cfg, req.MaxRecords, req.Refresh)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	res, err := query.Execute(req.SQL, snap, cached, false)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ts := time.Now().UTC().Format("20060102-150405")
	if strings.EqualFold(req.Format, "json") {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", "towerdb-query-"+ts+".json"))
		w.WriteHeader(http.StatusOK)
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res.ToObjects())
		return
	}

	csvBytes, err := res.ToCSV()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", "towerdb-query-"+ts+".csv"))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(csvBytes)
}

func (s *Server) handleCatalog(w http.ResponseWriter, r *http.Request) {
	refresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"
	maxRecs := 250_000
	if q := r.URL.Query().Get("max_records"); q != "" {
		if n, err := strconv.Atoi(q); err == nil && n > 0 {
			maxRecs = n
		}
	}
	cfg, _ := s.currentConfig()
	snap, cached, err := s.qcache.GetOrScan(cfg, maxRecs, refresh)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cat := query.BuildCatalog(snap, snap.Info, snap.Topology)
	writeJSON(w, http.StatusOK, map[string]any{
		"catalog": cat,
		"scan_ms": snap.ScanMs,
		"cached":  cached,
	})
}

func (s *Server) handleCatalogConfigureNS(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name            string `json:"name"`
		Durability      string `json:"durability"`
		FlushIntervalMs uint64 `json:"flush_interval_ms"`
		DefaultTTLMs    uint64 `json:"default_ttl_ms"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	cfg, _ := s.currentConfig()
	reply, err := tower.ClusterConfigureNamespace(cfg, req.Name, req.Durability, req.FlushIntervalMs, req.DefaultTTLMs)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.qcache.Invalidate()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"name":  req.Name,
		"reply": reply,
	})
}

func (s *Server) handleCatalogPutRecord(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key     string `json:"key"`
		Value   string `json:"value"`
		TTLSec  *int64 `json:"ttl_sec"`
		KeepTTL bool   `json:"keep_ttl"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}
	args := []string{"SET", req.Key, req.Value}
	if req.KeepTTL {
		args = append(args, "KEEPTTL")
	} else if req.TTLSec != nil && *req.TTLSec > 0 {
		args = append(args, "EX", strconv.FormatInt(*req.TTLSec, 10))
	}
	cfg, _ := s.currentConfig()
	cfg.ClusterRouting = true
	res, err := resp.DoRouted(cfg, args...)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if res.Value.IsError() {
		writeError(w, http.StatusBadRequest, res.Value.Str)
		return
	}
	s.qcache.Invalidate()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"reply":      res.Value.PlainString(),
		"latency_ms": res.LatencyMs,
		"redirected": res.Redirected,
		"redirect":   res.Redirect,
	})
}

func (s *Server) handleCatalogDeleteRecord(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key string `json:"key"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "key is required")
		return
	}
	cfg, _ := s.currentConfig()
	cfg.ClusterRouting = true
	res, err := resp.DoRouted(cfg, "DEL", req.Key)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if res.Value.IsError() {
		writeError(w, http.StatusBadRequest, res.Value.Str)
		return
	}
	s.qcache.Invalidate()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"deleted": res.Value.Int,
	})
}

func (s *Server) handleCatalogTouchTTL(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key    string `json:"key"`
		TTLSec int64  `json:"ttl_sec"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Key == "" || req.TTLSec <= 0 {
		writeError(w, http.StatusBadRequest, "key and positive ttl_sec are required")
		return
	}
	cfg, _ := s.currentConfig()
	cfg.ClusterRouting = true
	res, err := resp.DoRouted(cfg, "TOUCHTTL", req.Key, "EX", strconv.FormatInt(req.TTLSec, 10))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if res.Value.IsError() {
		writeError(w, http.StatusBadRequest, res.Value.Str)
		return
	}
	s.qcache.Invalidate()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"updated": res.Value.Int,
	})
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	return dec.Decode(dst)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"ok": false, "error": msg})
}
