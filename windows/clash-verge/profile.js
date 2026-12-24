// 美国原生故障转移，按倍率升序排列，同倍率保持订阅原顺序。
function main(config) {
  const groups = config["proxy-groups"] || [];
  const selector = groups.find(g => g.name === "🔰节点选择");
  const auto = groups.find(g => g.name === "♻️自动选择");
  const name = "🇺🇸 美国节点";
  if (!selector || groups.some(g => g.name === name)) return config;

  function rate(n) {
    const m = n.match(/(\d+(?:\.\d+)?)\s*倍率/);
    return m ? Number(m[1]) : 1;
  }
  const us = (config.proxies || [])
    .map(p => p.name)
    .filter(n => n.startsWith("🇺🇸") && n.includes("美国") && !n.includes("不限流量") && rate(n) !== 0.5)
    .sort((a, b) => rate(a) - rate(b));
  if (!us.length) return config;

  const byName = new Map(config.proxies.map(p => [p.name, p]));
  const providers = config["proxy-providers"] || {};
  providers["US-OnDemand"] = {
    type: "inline", payload: us.map(n => byName.get(n)),
    "health-check": {enable: false, interval: 0, timeout: 3000, url: "https://www.gstatic.com/generate_204"}
  };
  config["proxy-providers"] = providers;
  groups.splice(groups.indexOf(auto || selector) + 1, 0, {
    name: name,
    type: "select",
    proxies: ["♻️ 美国自动故障转移", ...us]
  }, {
    name: "♻️ 美国自动故障转移",
    type: "fallback",
    interval: 0, timeout: 3000, "max-failed-times": 2,
    use: ["US-OnDemand"]
  });
  // 原本发往节点选择的规则直接走美国组，其他规则保持原样。
  config.rules = (config.rules || []).map(rule =>
    rule.replace(/,🔰节点选择(?=,no-resolve$|$)/, "," + name)
  );
  return config;
}
