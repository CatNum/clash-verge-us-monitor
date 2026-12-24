package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCategories(t *testing.T) {
	for msg, want := range map[string]string{
		"lookup internal: no such host": "dns", "tls: handshake failure": "tls",
		"connect: connection refused": "refused", "read: connection reset": "reset",
		"i/o timeout": "timeout", "An error occurred in the delay test": "unknown",
	} {
		if category(msg) != want {
			t.Fatal(msg)
		}
	}
}
func TestBackup(t *testing.T) {
	for _, code := range []int{503, 504, 200, 500} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/proxies/" + parent:
				json.NewEncoder(w).Encode(group{Now: auto})
			case "/proxies/" + auto:
				fmt.Fprintf(w, `{"type":"Fallback","testUrl":%q,"now":"A","all":["A","B"],"extra":{%q:{"alive":false},%q:{"alive":true}}}`, testURL, testURL, backupURL)
			case "/proxies/" + auto + "/delay":
				if r.URL.Query().Get("timeout") != "4000" {
					t.Error("timeout")
				}
				if r.URL.Query().Get("url") == backupURL {
					fmt.Fprint(w, `{"delay":500}`)
					return
				}
				w.WriteHeader(code)
				if code == 200 {
					fmt.Fprint(w, `{"delay":33}`)
				} else {
					fmt.Fprint(w, `{"message":"tls: handshake failure at private.example"}`)
				}
			default:
				t.Error("unexpected candidate or switch")
				http.NotFound(w, r)
			}
		}))
		c := controller{client: testClient(s), panel: newPanel("")}
		err := c.check("A", 501, "")
		c.client.CloseIdleConnections()
		s.Close()
		e := c.panel.events[0]
		if code == 500 {
			if err == nil || e.State != "controller_error" || len(e.Attempts) != 1 {
				t.Fatal(e)
			}
			continue
		}
		if err != nil || e.State != "ok" || e.Delay != 500 || len(e.Attempts) != 2 || e.Attempts[1].Target != "cloudflare" {
			t.Fatal(e, err)
		}
		if e.Attempts[0].Kind != map[int]string{200: "unexpected_status", 503: "tls", 504: "timeout"}[code] {
			t.Fatal(e)
		}
		raw, _ := json.Marshal(e)
		if strings.Contains(string(raw), "private") {
			t.Fatal("sensitive text persisted")
		}
	}
}
