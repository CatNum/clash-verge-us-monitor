package main

import (
	_ "embed"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed panel.html
var page []byte

const panelAddress = "127.0.0.1:17896"

type entry struct {
	Attempts  []attempt `json:"attempts,omitempty"`
	Checked   string    `json:"checked,omitempty"`
	DialKind  string    `json:"dial_kind,omitempty"`
	At        int64     `json:"at"`
	State     string    `json:"state"`
	Reason    string    `json:"reason,omitempty"`
	Current   string    `json:"current,omitempty"`
	Delay     int       `json:"delay,omitempty"`
	Before    int       `json:"before,omitempty"`
	Old       string    `json:"old,omitempty"`
	Rate      float64   `json:"rate,omitempty"`
	ConnectMS int64     `json:"connect_ms,omitempty"`
}

type panel struct {
	history *history
	mu      sync.Mutex
	events  []entry
	file    string
	client  *http.Client
}

func newPanel(file string) *panel {
	p := &panel{file: file, events: []entry{}}
	if file == "" {
		return p
	}
	b, e := os.ReadFile(file)
	if e == nil {
		var events []entry
		if json.Unmarshal(b, &events) == nil && len(events) > 0 {
			p.events = events[:min(50, len(events))]
		}
	}
	var err error
	p.history, err = newHistory(filepath.Join(filepath.Dir(file), "statistics"), p.events)
	if err != nil {
		log.Print("无法初始化本地统计")
	}
	return p
}

func (p *panel) record(e entry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e.State == "disconnected" || e.State == "paused" || e.State == "controller_error" {
		if len(p.events) > 0 && p.events[0].State == e.State {
			return
		}
	}
	e.At = time.Now().Unix()
	p.history.sample(e)
	p.events = append([]entry{e}, p.events[:min(49, len(p.events))]...)
	if p.file == "" {
		return
	}
	b, err := json.Marshal(p.events)
	if err == nil {
		err = os.WriteFile(p.file+".tmp", b, 0600)
	}
	if err == nil {
		err = os.Rename(p.file+".tmp", p.file)
	}
	if err != nil {
		log.Print("无法写入本地事件文件，保留内存记录")
	}
}

func (p *panel) setClient(client *http.Client) {
	p.mu.Lock()
	p.client = client
	p.mu.Unlock()
}

type snapshot struct {
	Node   string  `json:"node"`
	MS     int     `json:"ms"`
	At     int64   `json:"at"`
	Events []entry `json:"events"`
}

func (p *panel) snapshot() snapshot {
	p.mu.Lock()
	client := p.client
	data := snapshot{Events: p.events}
	p.mu.Unlock()
	if client == nil {
		return data
	}
	c := controller{client: client}
	var g group
	if c.call(path(parent), "", &g) != nil {
		return data
	}
	if g.Now != auto {
		data.Node = g.Now
		data.history(c, path(g.Now))
		return data
	}
	if c.call(path(auto), "", &g) != nil {
		return data
	}
	data.Node = g.Now
	for _, e := range data.Events {
		if e.State == "ok" || e.State == "switched" || e.State == "no_candidate" {
			if e.Current == data.Node {
				data.At = e.At
				data.MS = e.Delay
				return data
			}
			break
		}
	}
	data.history(c, "/providers/proxies/"+provider+"/"+url.PathEscape(data.Node))
	return data
}

func (s *snapshot) history(c controller, endpoint string) {
	var n struct {
		History []struct {
			Delay int
			Time  time.Time
		}
	}
	if c.call(endpoint, "", &n) == nil && len(n.History) > 0 {
		sample := n.History[len(n.History)-1]
		s.MS = sample.Delay
		s.At = sample.Time.Unix()
	}
}

func (p *panel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Host != panelAddress || (r.Header.Get("Sec-Fetch-Site") == "cross-site" && r.URL.Path != "/") {
		http.Error(w, "Forbidden", 403)
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; connect-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; frame-ancestors 'none'")
	if digits, found := strings.CutPrefix(r.URL.Path, "/history/"); found {
		day, err := strconv.ParseInt(digits, 10, 64)
		if err != nil || day < 0 {
			http.NotFound(w, r)
			return
		}
		b, err := p.history.read(day)
		if errors.Is(err, errOutside) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, "Unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
		w.Write(b)
		return
	}
	switch r.URL.Path {
	case "/":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	case "/status":
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(p.snapshot())
	default:
		http.NotFound(w, r)
	}
}

func (p *panel) serve() {
	ln, err := net.Listen("tcp4", panelAddress)
	if err != nil {
		log.Print("展示页无法启动，请检查本机端口 17896。事件监控仍然运行。")
		return
	}
	log.Print("节点与事件 http://" + panelAddress)
	server := http.Server{Handler: p, ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 20 * time.Second}
	if e := server.Serve(ln); e != nil && !errors.Is(e, http.ErrServerClosed) {
		log.Print(e)
	}
}

func logFile() string {
	dir, err := os.UserCacheDir()
	if err != nil {
		return ""
	}
	dir = filepath.Join(dir, "Clash-US-Monitor")
	if os.MkdirAll(dir, 0700) != nil {
		return ""
	}
	return filepath.Join(dir, "events.json")
}
