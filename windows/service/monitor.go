package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	parent           = "🇺🇸 美国节点"
	auto             = "♻️ 美国自动故障转移"
	provider         = "US-OnDemand"
	testURL          = "https://www.gstatic.com/generate_204"
	switchMS         = 500
	connectThreshold = 500 * time.Millisecond
	batchSize        = 8
	limit            = 500
)

type controller struct {
	client *http.Client
	panel  *panel
}

var errPaused = errors.New("已暂停，请在美国节点组选择美国自动故障转移")
var errChanged = errors.New("选择已变化，取消切换")
var errEmpty = errors.New("没有测得合格候选，保留当前节点")

type group struct {
	Now, Type, TestURL string
	All                []string
	Extra              map[string]struct{ Alive bool }
}

func path(n string) string { return "/proxies/" + url.PathEscape(n) }
func (c controller) call(p, target string, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	method, body := "GET", ""
	if target != "" {
		method = "PUT"
		data, _ := json.Marshal(map[string]string{"name": target})
		body = string(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost"+p, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if method == "PUT" && res.StatusCode == 204 {
		return nil
	}
	if strings.Contains(p, "?timeout=") && (res.StatusCode == 503 || res.StatusCode == 504) {
		kind := "timeout"
		if res.StatusCode == 503 {
			data, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
			kind = category(string(data))
		}
		return probeFailure{kind, res.StatusCode}
	}
	if res.StatusCode != 200 || out == nil {
		return status(res.StatusCode)
	}
	return json.NewDecoder(res.Body).Decode(out)
}

type status int

func (s status) Error() string { return fmt.Sprintf("控制接口 HTTP %d", s) }
func (c controller) active() (group, error) {
	var selector, g group
	if err := c.call(path(parent), "", &selector); err != nil {
		return g, fmt.Errorf("请检查订阅扩展脚本和美国节点组，%w", err)
	}
	if selector.Now != auto {
		return g, errPaused
	}
	if err := c.call(path(auto), "", &g); err != nil {
		return g, err
	}
	if g.Type != "Fallback" || g.TestURL != testURL || !slices.Contains(g.All, g.Now) {
		return g, errors.New("美国自动组设置与脚本不匹配，请检查 profile.js")
	}
	return g, nil
}

const backupURL = "https://cp.cloudflare.com/generate_204"

type attempt struct {
	Target  string `json:"target"`
	MS      int    `json:"ms,omitempty"`
	Kind    string `json:"kind,omitempty"`
	HTTP    int    `json:"http,omitempty"`
	Elapsed int64  `json:"elapsed"`
}

func category(text string) string {
	text = strings.ToLower(text)
	for _, rule := range [][]string{
		{"dns", "no such host", "dns lookup", "dns resolve", "dns query", "lookup ", "resolve ip", "resolve error"},
		{"tls", "tls:", "tls handshake", "x509:", "certificate verify", "ssl handshake"},
		{"refused", "connection refused", "actively refused"},
		{"timeout", "timeout", "timed out", "deadline exceeded"},
		{"reset", "connection reset", "broken pipe", "unexpected eof"},
		{"network", "no route to host", "network is unreachable", "network is down"},
	} {
		for _, signal := range rule[1:] {
			if strings.Contains(text, signal) {
				return rule[0]
			}
		}
	}
	return "unknown"
}

// 503 不能可靠区分 DNS、TLS 或拒绝连接。只记录内核明确给出的信号。
type probeFailure struct {
	kind string
	code int
}

func (e probeFailure) Error() string { return e.kind }

func (c controller) measure(n, endpoint string) (a attempt) {
	start := time.Now()
	defer func() { a.Elapsed = time.Since(start).Milliseconds() }()
	a.Target = "gstatic"
	if endpoint == backupURL {
		a.Target = "cloudflare"
	}
	p, suffix := path(auto), "/delay"
	if n != auto {
		p = "/providers/proxies/" + provider + "/" + url.PathEscape(n)
		suffix = "/healthcheck"
	}
	var v struct{ Delay int }
	err := c.call(p+suffix+"?timeout=4000&expected=204&url="+url.QueryEscape(endpoint), "", &v)
	if err != nil {
		var f probeFailure
		if errors.As(err, &f) {
			a.Kind = f.kind
			a.HTTP = f.code
		} else {
			a.Kind = "controller"
		}
		return
	}
	var state group
	if err = c.call(p, "", &state); err != nil {
		a.Kind = "controller"
		return
	}
	check, found := state.Extra[endpoint]
	switch {
	case v.Delay <= 0:
		a.Kind = "unknown"
	case !found:
		a.Kind = "controller"
	case !check.Alive:
		a.Kind = "unexpected_status"
	default:
		a.MS = v.Delay
	}
	return
}

var mult = regexp.MustCompile(`([0-9]+(?:\.[0-9]+)?)\s*倍率`)

func rate(n string) float64 {
	match := mult.FindStringSubmatch(n)
	if match == nil {
		return 1
	}
	r, _ := strconv.ParseFloat(match[1], 64)
	return r
}

type result struct {
	name   string
	ms     int
	report attempt
}

func measureBatch(names []string, test func(string) attempt) []result {
	output := make([]result, len(names))
	var wg sync.WaitGroup
	for i, n := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a := test(n)
			output[i] = result{n, a.MS, a}
		}()
	}
	wg.Wait()
	return output
}

func choose(nodes []string, current string, test func(string) attempt, unchanged func() bool, archive *history) (result, error) {
	tiers := map[float64][]string{}
	var keys []float64
	for _, n := range nodes {
		if n == current {
			continue
		}
		r := rate(n)
		if tiers[r] == nil {
			keys = append(keys, r)
		}
		tiers[r] = append(tiers[r], n)
	}
	sort.Float64s(keys)
	for _, k := range keys {
		for start := 0; start < len(tiers[k]); start += batchSize {
			if !unchanged() {
				return result{}, errChanged
			}
			names := tiers[k][start:min(start+batchSize, len(tiers[k]))]
			output := measureBatch(names, test)
			archive.candidates(output)
			var best result
			measured := false
			for _, item := range output {
				if item.report.Kind != "controller" {
					measured = true
				}
				if item.ms > 0 && item.ms <= limit && (best.ms == 0 || item.ms < best.ms) {
					best = item
				}
			}
			if !measured {
				return result{}, errors.New("无法读取候选测速结果")
			}
			if best.ms > 0 {
				return best, nil
			}
		}
	}
	return result{}, errEmpty
}

func (c *controller) check(node string, connectMS int64, dialKind string) (err error) {
	event := entry{DialKind: dialKind, Reason: "slow_connect", ConnectMS: connectMS, State: "selection_changed"}
	if node == "" {
		event.Reason = "dial_failed"
	}
	defer func() {
		if err != nil {
			switch err {
			case errPaused:
				event.State = "paused"
			case errChanged:
				event.State = "selection_changed"
			case errEmpty:
				event.State = "no_candidate"
			default:
				event.State = "controller_error"
			}
		}
		if c.panel != nil {
			c.panel.record(event)
		}
	}()
	g, err := c.active()
	if err != nil {
		return err
	}
	if node != "" && node != g.Now {
		return nil
	}
	unchanged := func() bool {
		live, e := c.active()
		return e == nil && live.Now == g.Now && slices.Equal(live.All, g.All)
	}
	event.Checked = g.Now
	for _, endpoint := range []string{testURL, backupURL} {
		a := c.measure(auto, endpoint)
		event.Attempts = append(event.Attempts, a)
		if a.Kind == "controller" {
			return errors.New("本机测速接口不可用")
		}
		if !unchanged() {
			return errChanged
		}
		if a.MS > 0 {
			break
		}
	}
	ms := event.Attempts[len(event.Attempts)-1].MS
	event.Current = g.Now
	event.Delay = ms
	if ms > 0 && ms <= switchMS {
		event.State = "ok"
		log.Printf("%s 测速 %d ms，继续使用", g.Now, ms)
		return nil
	}
	log.Printf("%s 测速 %d ms（0 表示失败），筛选候选", g.Now, ms)
	var archive *history
	if c.panel != nil {
		archive = c.panel.history
	}
	best, err := choose(g.All, g.Now, func(n string) attempt { return c.measure(n, testURL) }, unchanged, archive)
	if err != nil {
		return err
	}
	if !unchanged() {
		return errChanged
	}
	if err = c.call(path(auto), best.name, nil); err != nil {
		return err
	}
	live, err := c.active()
	if err != nil {
		return err
	}
	if live.Now != best.name {
		return errors.New("未确认切换结果")
	}
	event.State = "switched"
	event.Old = g.Now
	event.Current = best.name
	event.Before = ms
	event.Delay = best.ms
	event.Rate = rate(best.name)
	log.Printf("已切换到 %s，%d ms", best.name, best.ms)
	return nil
}

type starts struct {
	dialKind  string
	ports     map[string]time.Time
	connectMS int64
}

func (times *starts) event(s string, now time.Time) (string, bool) {
	if times.ports == nil {
		times.ports = make(map[string]time.Time)
	}
	m := times.ports
	times.connectMS = 0
	times.dialKind = ""
	if strings.HasPrefix(s, "Auth success from ") {
		fields := strings.Fields(s)
		if len(fields) > 3 {
			if len(m) >= 1024 {
				for k := range m {
					delete(m, k)
					break
				}
			}
			m[strings.Clone(fields[3])] = now
		}
		return "", false
	}
	if strings.HasPrefix(s, "[TCP] dial "+parent+" ") || strings.HasPrefix(s, "[TCP] dial "+auto+" ") {
		_, detail, _ := strings.Cut(s, " error: ")
		times.dialKind = category(detail)
		return "", true
	}
	if !strings.HasPrefix(s, "[TCP] ") || !strings.Contains(s, " --> ") {
		return "", false
	}
	fields := strings.Fields(s)
	src, _, _ := strings.Cut(fields[1], "(")
	t, found := m[src]
	delete(m, src)
	for _, name := range []string{parent, auto} {
		if _, n, ok := strings.Cut(s, " using "+name+"["); ok && strings.HasSuffix(n, "]") {
			if !found || now.Sub(t) < connectThreshold || now.Sub(t) > time.Minute {
				return "", false
			}
			times.connectMS = now.Sub(t).Milliseconds()
			return strings.TrimSuffix(n, "]"), true
		}
	}
	return "", false
}
func (c *controller) listen() error {
	g, err := c.active()
	if err != nil {
		return err
	}
	c.panel.record(entry{State: "listening"})
	log.Printf("美国组就绪，当前 %s，共 %d 个节点。监听连接事件中，无定时测速。", g.Now, len(g.All))
	res, err := c.client.Get("http://localhost/logs?level=debug")
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return status(res.StatusCode)
	}
	dec := json.NewDecoder(res.Body)
	times := starts{}
	busy := make(chan struct{}, 1)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		var v struct{ Payload string }
		if err = dec.Decode(&v); err != nil {
			return err
		}
		now := time.Now()
		node, ok := times.event(v.Payload, now)
		if !ok {
			continue
		}
		select {
		case busy <- struct{}{}:
			connectMS, dialKind := times.connectMS, times.dialKind
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-busy }()
				if e := c.check(node, connectMS, dialKind); e != nil {
					log.Print(e)
				}
			}()
		default:
		}
	}
}
