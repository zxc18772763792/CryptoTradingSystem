/* Signed cash. Project only the price delta onto an already funded position P&L. */
(function(root){
  'use strict';
  const money=v=>(v>0?'+':'')+v.toFixed(4);
  function settled(p){
    const v=p.funding_usd;
    if(!Number.isFinite(v))return p.funding_pending?'资金费待核对':'';
    return '已结资金费 '+money(v)+' U'+(p.funding_pending?' · 待更新':'');
  }
  function fresh(p,now){
    const v=p.funding_estimate_usd,r=p.funding_rate_estimate,t=p.next_funding_ms,q=p.funding_quote_ms;
    return [v,r,t,q].every(Number.isFinite)&&t>now&&now-q<=90000&&q-now<=5000;
  }
  function impact(p,now,pnl){
    if(!fresh(p,now))return null;
    const amount=p.funding_estimate_usd, rate=Math.abs(p.funding_rate_estimate);
    const mins=Math.ceil((p.next_funding_ms-now)/60000);
    const after=Number.isFinite(pnl)&&Number.isFinite(p.funding_usd)&&!p.funding_pending&&p.pnl_valued!==false
      ?pnl+amount:null;
    const erased=after!==null&&pnl>0&&after<=0;
    const alert=amount<0&&mins<=30&&(rate>=.001||erased);
    return {amount,mins,after,erased,alert};
  }
  function next(p,now=Date.now(),pnl=p.unrealized_pnl??p.pnl){
    const x=impact(p,now,pnl);
    if(!x)return '';
    const text=[];
    if(x.alert){
      if(Math.abs(p.funding_rate_estimate)>=.01)text.push('极端费率');
      text.push(x.mins<=5?'临近结算':x.mins<=15?'复核成本':'关注成本');
      if(x.erased)text.push('预计付款覆盖当前盈利');
    }
    text.push('下期预估 '+money(x.amount)+' U',(p.funding_rate_estimate*100).toFixed(4)+'%',x.mins+' 分钟');
    if(x.after!==null&&x.mins<=30)text.push('价格不变时结算后约 '+money(x.after)+' U');
    if(x.alert&&Number.isFinite(p.funding_change_bp))text.push('约15分钟费率变化 '+p.funding_change_bp.toFixed(2)+' bp');
    if(x.alert&&Number.isFinite(p.funding_basis_bp))text.push('标记价偏离指数 '+(p.funding_basis_bp/100).toFixed(2)+'%');
    return text.join(' · ');
  }
  function upcoming(rows,now=Date.now()){
    const due=rows.map(p=>({p,x:impact(p,now,p.unrealized_pnl)})).filter(({x})=>x&&x.mins<=30);
    if(!due.length)return '';
    const first=Math.min(...due.map(({p})=>p.next_funding_ms));
    const group=due.filter(({p})=>p.next_funding_ms===first);
    const pay=group.reduce((v,{x})=>v+Math.min(0,x.amount),0);
    const receive=group.reduce((v,{x})=>v+Math.max(0,x.amount),0);
    const alerts=group.filter(({x})=>x.alert).sort((a,b)=>a.x.amount-b.x.amount);
    return [group[0].x.mins+' 分钟后 · 已报价 '+group.length+' 笔', '预计付 '+money(-pay).replace(/^\+/,'')+' U',
      '收 '+money(receive).replace(/^\+/,'')+' U',alerts.length?'优先复核 '+alerts.slice(0,3).map(({p})=>p.symbol).join('、'):''].filter(Boolean).join(' · ');
  }
  function entry(p,now=Date.now()){
    const saved=p.funding_entry_snapshot,q=saved||p.funding_entry_preview;
    if(!q||!Number.isFinite(q.per_1000)||!Number.isFinite(q.due_ms))return '';
    if(!saved&&(!Number.isFinite(q.event_ms)||now-q.event_ms>90000||q.event_ms-now>5000||now>=q.due_ms||Date.parse(p.planned_open)<=now))return '';
    if(Date.parse(p.planned_close)<q.due_ms)return '';
    return (saved?'入场前快照':'开仓试算')+' · 若跨下期，每千 U '+money(q.per_1000)+' U'+(q.stage?' · 复核成本':'');
  }
  function total(rows){
    const tracked=rows.filter(p=>'funding_usd' in p||p.funding_pending);
    if(!tracked.length)return '';
    const known=tracked.filter(p=>Number.isFinite(p.funding_usd));
    if(!known.length)return '资金费待核对';
    const v=known.reduce((s,p)=>s+p.funding_usd,0);
    return '已结资金费 '+money(v)+' U'+(tracked.some(p=>p.funding_pending)?' · 待核对':'');
  }
  function pct(p,price,pnl){
    const notional=p.quantity*p.entry_price;
    if(Number.isFinite(p.funding_usd)&&notional>0)return pnl/notional;
    return p.entry_price>0?(price/p.entry_price-1)*(p.side==='short'?-1:1):p.unrealized_pnl_pct;
  }
  function matchedCash(rows,basis){
    if(!Array.isArray(basis)||!basis.length||rows.length!==basis.length)return null;
    const symbol=r=>String(r.symbol).toUpperCase().split(':')[0].replace(/[/_]/g,'');
    const left=basis.slice();
    let cash=0;
    for(const row of rows){
      if(!Number.isFinite(row.funding_usd)||row.funding_pending)return null;
      const i=left.findIndex(p=>symbol(p)===symbol(row)&&p.side===row.side
        &&Math.abs(Math.abs(p.quantity??p.amount)-row.quantity)<Math.max(1e-12,row.quantity*1e-8));
      if(i<0)return null;
      left.splice(i,1);
      cash+=row.funding_usd;
    }
    return cash;
  }
  root.PositionFunding=Object.freeze({settled,next,total,pct,matchedCash,upcoming,entry,impact});
})(globalThis);
