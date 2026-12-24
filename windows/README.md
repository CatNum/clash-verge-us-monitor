# Windows 恢复

1. 按[仓库说明](../README.md)导入本目录的订阅脚本。规则里的 Youku.exe 和 Lark.exe 是 Windows 进程名示例，请按实际客户端核对。
2. 源码构建需要 Go 1.23 或更高版本。在本目录的命令提示符执行 `build.cmd`。首次构建需获取 go.mod 中列出的依赖。已取得编译包时可跳过构建。
3. 启动 Clash Verge Rev，再运行 `US-Monitor.exe`。看到“美国组就绪”后打开 [监控页](http://127.0.0.1:17896/)。页面已编译进程序，运行时不需要 Python 或 Go。最小化窗口可继续运行，关闭窗口即退出。
4. 如需登录启动，在 Win+R 中输入 `shell:startup`，将该程序的快捷方式放入打开的文件夹。停用时关闭监控并移走快捷方式。

程序只使用本机 `verge-mihomo` 或带后缀的同名管道。若看不到节点，请确认当前只运行一个 Clash Verge Rev 实例且订阅配置正确。运行事件保存在 `%LOCALAPPDATA%\Clash-US-Monitor\events.json`。这是独立的 Windows 实现，未在 Windows 真机验证。
