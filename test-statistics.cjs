// 在仓库根目录执行 node test-statistics.cjs，使用页面实际调用的统计函数。
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const html=fs.readFileSync(__dirname+'/windows/service/panel.html','utf8');
assert.ok(fs.readFileSync(__dirname+'/macos/service/monitor.py','utf8').includes(html));
const stats=vm.runInNewContext(html.slice(html.indexOf('function percentile('),html.indexOf('const sort={field:'))+'\nsummarize');
const at=1700000000;
const sample=(delay,node='A')=>({at,state:'ok',current:node,delay});
const change=(before,node='B')=>({at,state:'switched',old:'A',current:node,before,delay:180});
const data=[sample(150),sample(200),sample(250),sample(500),change(501),change(null),
  {state:'candidates',at,readings:{A:500,B:501,C:null}},
  {state:'no_candidate',at,current:'D',delay:0},{at,current:'A',count:200}];
const [a,b,d]=stats(data,'all',false).sort((x,y)=>x.node.localeCompare(y.node));
assert.equal(a.incoming,0);
assert.equal(a.tests,6);
assert.equal(a.median,250);
assert.equal(a.spread,300);
assert.equal(a.p90,null);
assert.equal(a.good,4);
assert.equal(a.slow,1);
assert.equal(a.failed,1);
assert.equal(a.ratio,4/6);
assert.equal(b.incoming,2);
assert.equal(b.tests,0);
assert.equal(b.ratio,null);
assert.equal(d.failed,1);
assert.equal(d.median,null);
assert.equal(d.ratio,0);
const [x,y,z]=stats(data,'all',true);
assert.equal(x.good,1);
assert.equal(y.slow,1);
assert.equal(z.failed,1);
for(const n of [x,y,z])assert.equal(n.incoming,0);
const [v]=stats(Array.from({length:10},(_,i)=>sample(10*(i+1))),'all',false);
assert.equal(v.median,55);
assert.equal(v.spread,45);
assert.equal(v.p90,91);
for(const mode of ['hour','day']){
 const r=stats([change(301),{...change(302),at:at+86400}],mode,false);
 assert.equal(r.length,4);
 assert.equal(r.reduce((n,g)=>n+g.incoming,0),2);
}
console.log('PASS statistics, thresholds, missing data, node attribution and time buckets');
