# macOS 恢复

1. 按[仓库说明](../README.md)加载本目录的订阅脚本。在 Clash Verge Rev 中使用服务模式。监控读取当前用户的 `/var/run/clash-verge-service/users/<uid>/verge-mihomo.sock`。
2. 保证 `/usr/bin/python3` 可用。以当前登录用户执行 `bash install.sh`，无需 sudo。脚本使用本机用户路径生成 plist，原有监控程序和启动项会先备份到监控目录下的 `backup`。
3. 执行 `launchctl print "gui/$(id -u)/local.v2free1.us-monitor"` 查看运行状态，然后打开 [监控页](http://127.0.0.1:17896/)。关闭页面不影响后台监控。

程序及本地事件位于 `~/Library/Application Support/io.github.clash-verge-rev.clash-verge-rev/us-monitor/`。订阅更新无需重新安装监控。

在本目录执行以下命令运行测试。

```sh
cd service
/usr/bin/python3 -B -m unittest discover
```

停用时执行以下命令，保留程序及本地事件。重新安装可以恢复登录启动。

```sh
launchctl bootout "gui/$(id -u)/local.v2free1.us-monitor"
mv -n "$HOME/Library/LaunchAgents/local.v2free1.us-monitor.plist" "$HOME/Library/Application Support/io.github.clash-verge-rev.clash-verge-rev/us-monitor/"
```
