package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const daySeconds int64 = 86400

type history struct {
	mu     sync.Mutex
	dir    string
	header []byte
	today  int64
}

var errOutside = errors.New("超出统计保留范围")

func newHistory(dir string, events []entry) (*history, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	h := &history{dir: dir}
	now := time.Now().Unix()
	h.expire(now / daySeconds)
	file := filepath.Join(dir, "start.json")
	data, err := os.ReadFile(file)
	if os.IsNotExist(err) {
		since := now
		for i := len(events) - 1; i >= 0; i-- {
			e := events[i]
			if !measured(e) || e.At/daySeconds < h.today-29 {
				continue
			}
			since = min(since, e.At)
			if err = h.append(e.At, e); err != nil {
				return nil, err
			}
		}
		data, err = json.Marshal(map[string]int64{"since": since})
		if err == nil {
			err = os.WriteFile(file, data, 0600)
		}
	}
	if err != nil {
		return nil, err
	}
	var meta struct {
		Since int64 `json:"since"`
	}
	if err = json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}
	h.header, _ = json.Marshal(meta)
	return h, nil
}

func measured(e entry) bool {
	return e.State == "ok" || e.State == "switched" || e.State == "no_candidate"
}
func (h *history) expire(day int64) {
	if h.today == day {
		return
	}
	files, err := os.ReadDir(h.dir)
	if err != nil {
		return
	}
	for _, f := range files {
		id, ok := strings.CutSuffix(f.Name(), ".jsonl")
		if !ok || f.IsDir() {
			continue
		}
		n, err := strconv.ParseInt(id, 10, 64)
		if err == nil && n < day-29 {
			if err = os.Remove(filepath.Join(h.dir, f.Name())); err != nil {
				log.Print("统计清理失败")
			}
		}
	}
	h.today = day
}
func (h *history) filename(day int64) string {
	return filepath.Join(h.dir, strconv.FormatInt(day, 10)+".jsonl")
}
func (h *history) append(at int64, v any) error {
	f, err := os.OpenFile(h.filename(at/daySeconds), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewEncoder(f).Encode(v)
}
func (h *history) sample(e entry) {
	if h == nil || !measured(e) {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.expire(time.Now().Unix() / daySeconds)
	if h.append(e.At, e) != nil {
		log.Print("无法写入测速统计")
	}
}
func (h *history) candidates(results []result) {
	if h == nil {
		return
	}
	readings := make(map[string]int, len(results))
	failures := make(map[string]attempt)
	for _, item := range results {
		if item.name != "" {
			if item.report.Kind != "controller" {
				readings[item.name] = item.ms
			}
			if item.report.Kind != "" {
				failures[item.name] = item.report
			}
		}
	}
	if len(readings) == 0 && len(failures) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	at := time.Now().Unix()
	h.expire(at / daySeconds)
	if h.append(at, map[string]any{"state": "candidates", "at": at, "readings": readings, "failures": failures}) != nil {
		log.Print("无法写入候选测速统计")
	}
}
func (h *history) read(day int64) ([]byte, error) {
	if h == nil {
		return nil, errors.New("统计不可用")
	}
	today := time.Now().Unix() / daySeconds
	if day > today || day < today-29 {
		return nil, errOutside
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.expire(today)
	data, err := os.ReadFile(h.filename(day))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	var b bytes.Buffer
	b.Write(h.header)
	b.WriteByte('\n')
	b.Write(data)
	return b.Bytes(), nil
}
