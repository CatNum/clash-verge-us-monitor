package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	parent   = "🇺🇸 美国节点"
	auto     = "♻️ 美国自动故障转移"
	provider = "US-OnDemand"
	testURL  = "https://www.gstatic.com/generate_204"
	trigger  = 300
	limit    = 250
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
func (c controller) test(n string) (int, error) {
	p, suffix := path(auto), "/delay"
	if n != auto {
		p = "/providers/proxies/" + provider + "/" + url.PathEscape(n)
		suffix = "/healthcheck"
	}
	var v struct{ Delay int }
	err := c.call(p+suffix+"?timeout=3000&expected=204&url="+url.QueryEscape(testURL), "", &v)
	if errors.Is(err, status(503)) || errors.Is(err, status(504)) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var state group
	if err = c.call(p, "", &state); err != nil {
		return 0, err
	}
	if !state.Extra[testURL].Alive {
		return 0, nil
	}
	return v.Delay, nil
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
	name string
	ms   int
}

func choose(nodes []string, current string, test func(string) (int, error), unchanged func() bool) (result, error) {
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
		if !unchanged() {
			return result{}, errChanged
		}
		names := tiers[k]
		output := make([]result, len(names))
		var wg sync.WaitGroup
		slots := make(chan struct{}, 12)
		for i, n := range names {
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				if ms, err := test(n); err == nil {
					output[i] = result{n, ms}
				}
			}()
		}
		wg.Wait()
		var best result
		for _, item := range output {
			if item.ms > 0 && item.ms <= limit && (best.ms == 0 || item.ms < best.ms) {
				best = item
			}
		}
		if best.ms > 0 {
			return best, nil
		}
	}
	return result{}, errEmpty
}
func (c controller) check(node string, connectMS int64) (err error) {
	event := entry{Reason: "slow_connect", ConnectMS: connectMS, State: "selection_changed"}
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
	ms, err := c.test(auto)
	if err != nil {
		return err
	}
	event.Current = g.Now
	event.Delay = ms
	if ms > 0 && ms <= trigger {
		event.State = "ok"
		log.Printf("%s 测速 %d ms，继续使用", g.Now, ms)
		return nil
	}
	log.Printf("%s 测速 %d ms（0 表示失败），筛选候选", g.Now, ms)
	unchanged := func() bool {
		live, e := c.active()
		return e == nil && live.Now == g.Now && slices.Equal(live.All, g.All)
	}
	best, err := choose(g.All, g.Now, c.test, unchanged)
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
	ports     map[string]time.Time
	connectMS int64
}

func (times *starts) event(s string, now time.Time) (string, bool) {
	if times.ports == nil {
		times.ports = make(map[string]time.Time)
	}
	m := times.ports
	times.connectMS = 0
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
		return "", true
	}
	if !strings.HasPrefix(s, "[TCP] ") || !strings.Contains(s, " --> ") {
		return "", false
	}
	fields := strings.Fields(s)
	src, _, _ := strings.Cut(fields[1], "(")
	t, found := m[src]
	delete(m, src)
	if !found || now.Sub(t) <= trigger*time.Millisecond || now.Sub(t) > time.Minute {
		return "", false
	}
	for _, name := range []string{parent, auto} {
		if _, n, ok := strings.Cut(s, " using "+name+"["); ok && strings.HasSuffix(n, "]") {
			times.connectMS = now.Sub(t).Milliseconds()
			return strings.TrimSuffix(n, "]"), true
		}
	}
	return "", false
}
func (c controller) listen() error {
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
		node, ok := times.event(v.Payload, time.Now())
		if !ok {
			continue
		}
		select {
		case busy <- struct{}{}:
			connectMS := times.connectMS
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-busy }()
				if e := c.check(node, connectMS); e != nil {
					log.Print(e)
				}
			}()
		default:
		}
	}
}
