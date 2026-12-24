package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestEvents(t *testing.T) {
	for _, ms := range []int{120, 300, 301, 900} {
		times := starts{}
		now := time.Now()
		times.event("Auth success from 127.0.0.1:1000 -> ", now)
		msg := "[TCP] 127.0.0.1:1000 --> test:443 match Match using " + parent + "[A]"
		n, ok := times.event(msg, now.Add(time.Duration(ms)*time.Millisecond))
		if ok != (ms > 300) || (ok && n != "A") {
			t.Fatal(n, ok, ms)
		}
		if _, ok = times.event(msg, now.Add(time.Second)); ok {
			t.Fatal("missing start")
		}
	}
	if _, ok := (&starts{}).event("[TCP] dial "+parent+" (match Match/) a --> b error: timeout", time.Now()); !ok {
		t.Fatal("failure")
	}
	if _, ok := (&starts{}).event("[TCP] dial DIRECT a --> b error", time.Now()); ok {
		t.Fatal("direct")
	}
}
func TestTiers(t *testing.T) {
	values := map[string]int{"A": 81, "B": 240, "C": 210, "D": 251, "2倍率-X": 110, "10倍率-Y": 60}
	nodes := []string{"A", "B", "C", "D", "2倍率-X", "10倍率-Y"}
	chooseBest := func() (result, error) {
		return choose(nodes, "A", func(n string) (int, error) { return values[n], nil }, func() bool { return true })
	}
	got, e := chooseBest()
	if e != nil || got.name != "C" {
		t.Fatal(got, e)
	}
	values["C"] = 0
	values["B"] = 250
	got, e = chooseBest()
	if e != nil || got.name != "B" {
		t.Fatal(got, e)
	}
	values["B"] = 251
	got, e = chooseBest()
	if e != nil || got.name != "2倍率-X" {
		t.Fatal(got, e)
	}
	values["2倍率-X"] = 0
	values["10倍率-Y"] = 270
	if _, err := chooseBest(); err == nil {
		t.Fatal("no good candidate")
	}
}
func testClient(s *httptest.Server) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", s.Listener.Addr().String())
	}}}
}
func TestController(t *testing.T) {
	for _, ms := range []int{0, 250, 300, 301, 972} {
		var mu sync.Mutex
		current := "A"
		probes := 0
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			p := r.URL.Path
			switch {
			case p == "/proxies/"+parent:
				json.NewEncoder(w).Encode(group{Now: auto})
			case p == "/proxies/"+auto && r.Method == "PUT":
				var v struct{ Name string }
				json.NewDecoder(r.Body).Decode(&v)
				current = v.Name
				w.WriteHeader(204)
			case p == "/proxies/"+auto:
				fmt.Fprintf(w, `{"type":"Fallback","testUrl":%q,"now":%q,"all":["A","B","C","2倍率-X"],"extra":{%q:{"alive":true}}}`, testURL, current, testURL)
			case p == "/proxies/"+auto+"/delay":
				if ms == 0 {
					w.WriteHeader(504)
				} else {
					fmt.Fprintf(w, `{"delay":%d}`, ms)
				}
			case strings.HasPrefix(p, "/providers/proxies/"+provider+"/"):
				if strings.HasSuffix(p, "/healthcheck") {
					probes++
					d := 198
					if strings.Contains(p, "/B/") {
						d = 251
					}
					fmt.Fprintf(w, `{"delay":%d}`, d)
				} else {
					fmt.Fprintf(w, `{"extra":{%q:{"alive":true}}}`, testURL)
				}
			default:
				w.WriteHeader(404)
			}
		}))
		c := controller{client: testClient(s), panel: newPanel("")}
		if err := c.check("A", 350); err != nil {
			t.Fatal(err)
		}
		c.client.CloseIdleConnections()
		record := c.panel.events[0]
		if record.ConnectMS != 350 || record.Current != current || (record.State == "switched") != (ms == 0 || ms > 300) {
			t.Fatal(record)
		}
		s.Close()
		mu.Lock()
		if ms == 0 || ms > 300 {
			if current != "C" || probes != 2 {
				t.Fatal(current, probes)
			}
		} else if current != "A" || probes != 0 {
			t.Fatal(current, probes)
		}
		mu.Unlock()
	}
}
