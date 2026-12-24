package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

func findPipe() (string, error) {
	const root = `\\.\pipe\`
	search, _ := windows.UTF16PtrFromString(root + "*")
	var data windows.Win32finddata
	h, err := windows.FindFirstFile(search, &data)
	if err != nil {
		return "", err
	}
	defer windows.FindClose(h)
	found := ""
	for {
		n := windows.UTF16ToString(data.FileName[:])
		if n == "verge-mihomo" || strings.HasPrefix(n, "verge-mihomo-") {
			if found != "" && found != root+n {
				return "", errors.New("发现多个 Verge 控制接口，请只保留一个正在运行的 Clash Verge Rev 实例")
			}
			found = root + n
		}
		err = windows.FindNextFile(h, &data)
		if err == windows.ERROR_NO_MORE_FILES {
			break
		}
		if err != nil {
			return "", err
		}
	}
	if found == "" {
		return "", errors.New("未找到本机 Verge 命名管道，请启动 Clash Verge Rev")
	}
	return found, nil
}
func (c *controller) run() error {
	pipe, err := findPipe()
	if err != nil {
		return err
	}
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		return winio.DialPipeContext(ctx, pipe)
	}, MaxIdleConnsPerHost: 12, IdleConnTimeout: 20 * time.Second}
	defer tr.CloseIdleConnections()
	c.client = &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	c.panel.setClient(c.client)
	defer c.panel.setClient(nil)
	return c.listen()
}
func main() {
	log.SetFlags(log.Ltime)
	name, _ := windows.UTF16PtrFromString(`Local\US-Monitor-Clash-Verge-Events`)
	h, err := windows.CreateMutex(nil, false, name)
	if err != nil {
		log.Print("监控已启动或无法取得实例锁，", err)
		time.Sleep(4 * time.Second)
		return
	}
	defer windows.CloseHandle(h)
	p := newPanel(logFile())
	go p.serve()
	c := controller{panel: p}
	log.Print("US Monitor  |  仅建连 ≥ 500 ms 或拨号失败时复测，复测 > 500 ms 或主备均失败时筛选，候选 ≤ 500 ms。关闭窗口退出。")
	for {
		if err := c.run(); err != nil {
			if errors.Is(err, errPaused) {
				p.record(entry{State: "paused"})
			} else {
				p.record(entry{State: "disconnected"})
			}
			log.Print(err, "。10 秒后重连本机控制接口。")
		}
		time.Sleep(10 * time.Second)
	}
}
