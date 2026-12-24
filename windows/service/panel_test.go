package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestPanel(t *testing.T) {
	file := filepath.Join(t.TempDir(), "events.json")
	p := newPanel(file)
	for i := 1; i <= 60; i++ {
		p.record(entry{State: "ok", Current: "A", Delay: i})
	}
	p.record(entry{State: "switched", Current: "B", Old: "A", Delay: 170, Before: 410, Rate: 1})
	p = newPanel(file)
	for _, tc := range []struct {
		url, method string
		want        int
	}{
		{"http://" + panelAddress + "/", "GET", 200},
		{"http://" + panelAddress + "/status", "GET", 200},
		{"http://" + panelAddress + "/status", "POST", 405},
		{"http://" + panelAddress + "/events.json", "GET", 404},
		{"http://external.invalid/status", "GET", 403},
	} {
		r := httptest.NewRequest(tc.method, tc.url, nil)
		w := httptest.NewRecorder()
		p.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatal(tc, w.Code)
		}
		if tc.want != 200 {
			continue
		}
		if r.URL.Path == "/" {
			if !strings.Contains(w.Body.String(), "最近事件") {
				t.Fatal("missing panel")
			}
			continue
		}
		var v snapshot
		if err := json.Unmarshal(w.Body.Bytes(), &v); err != nil {
			t.Fatal(err)
		}
		if len(v.Events) != 50 || v.Events[0].Current != "B" || v.Events[49].Delay != 12 {
			t.Fatal("wrong log order or length")
		}
	}
}
func TestReadOnly(t *testing.T) {
	selected := "A"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("unexpected write")
		}
		switch r.URL.Path {
		case "/proxies/" + parent:
			json.NewEncoder(w).Encode(group{Now: auto})
		case "/proxies/" + auto:
			json.NewEncoder(w).Encode(group{Now: selected})
		case "/providers/proxies/" + provider + "/B":
			w.Write([]byte(`{"history":[]}`))
		default:
			t.Error("unexpected URL", r.URL)
		}
	}))
	defer srv.Close()
	p := newPanel("")
	p.setClient(testClient(srv))
	p.record(entry{State: "ok", Current: "A", Delay: 170})
	if s := p.snapshot(); s.MS != 170 || s.Node != "A" {
		t.Fatal(s)
	}
	selected = "B"
	if s := p.snapshot(); s.MS != 0 || s.At != 0 || s.Node != "B" {
		t.Fatal(s)
	}
}
