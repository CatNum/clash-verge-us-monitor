package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHistory(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	day := now.Unix() / daySeconds
	seed := []entry{{At: now.Unix(), Old: "A", Current: "B", State: "switched", Delay: 140}}
	h, err := newHistory(dir, seed)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 55; i++ {
		h.sample(entry{At: now.Unix(), State: "ok", Delay: 211, Current: "B"})
	}
	h.candidates([]result{{name: "A", report: attempt{Kind: "timeout", Elapsed: 4001}}, {name: "Z", ms: 172}, {name: "D", ms: 301}})
	first, e := h.read(day)
	if e != nil || bytes.Contains(first, []byte("private")) {
		t.Fatal(e)
	}
	h, err = newHistory(dir, seed)
	if err != nil {
		t.Fatal(err)
	}
	second, err := h.read(day)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatal("migration or flush")
	}
	lines := bytes.Split(bytes.TrimSpace(second), []byte("\n"))
	if len(lines) != 58 {
		t.Fatal(len(lines))
	}
	var v struct {
		State    string
		Readings map[string]int
		Failures map[string]attempt
	}
	if err = json.Unmarshal(lines[57], &v); err != nil || v.Failures["A"].Elapsed != 4001 || v.State != "candidates" || len(v.Readings) != 3 || v.Readings["Z"] != 172 || v.Readings["D"] != 301 {
		t.Fatal(err, v)
	}
	if _, err = h.read(day - 30); err != errOutside {
		t.Fatal("old day")
	}
	w := httptest.NewRecorder()
	p := &panel{history: h}
	p.ServeHTTP(w, httptest.NewRequest("GET", "http://"+panelAddress+"/history/../../status", nil))
	if w.Code != 404 {
		t.Fatal(w.Code)
	}
}
