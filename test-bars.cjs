const assert=require('node:assert/strict');
const fs=require('node:fs'),vm=require('node:vm');
const html=fs.readFileSync(__dirname+'/windows/service/panel.html','utf8');
const script=html.slice(html.indexOf('const pretty='),html.indexOf('function duration('))+html.slice(html.indexOf('function percentile('),html.indexOf('function periodLabel('));
const f=vm.runInNewContext(script+'\n({summarize,metricMax,barParts,metricValue,barValue})');
const source=[{at:1,state:'switched',old:'A',before:null,current:'B',delay:180},
  ...[200,500,501].map(delay=>({state:'ok',at:3,current:'A',delay}))];
const list=f.summarize(source,'all',false);
const a=list.find(x=>x.node==='A'),b=list.find(x=>x.node==='B');
assert.equal(f.metricMax(list,'ratio'),1);
assert.equal(f.barValue(a,'ratio'),'50%');
assert.deepEqual(Array.from(f.barParts(a,'ratio',1),x=>x[1]),[50,25,25]);
assert.equal(f.barValue(b,'ratio'),'—');
assert.equal(f.barValue(b,'incoming'),'1');
assert.equal(f.barParts(b,'failed',1).length,0);
assert.equal(f.barValue(a,'p90'),'—');
assert.equal(f.barValue(a,'median'),'500');
for(const field of ['incoming','tests','slow','failed','median','p90','spread']){
  const max=f.metricMax(list,field);
  assert.ok(max>0);
  for(const item of list){
    const parts=f.barParts(item,field,max);
    assert.equal(parts.length,f.metricValue(item,field)===null?0:1);
    for(const [,width] of parts)assert.ok(width>=0&&width<=100);
  }
}
console.log('PASS stacked ratios, units, zeroes, sparse samples and metric limits');
