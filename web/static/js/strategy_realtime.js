/* UI-only projections: never mutate a strategy snapshot, risk state, or historical curve. */
(function(root){
  'use strict';
  const snapshotTTL=30000;
  function project(row,now=Date.now()){
    const basis=row.basis;
    if(!Array.isArray(basis)||!basis.length||basis.length!==row.open||!Number.isFinite(row.pnl)
       ||!row.received||now-row.received>snapshotTTL||row.stale)return null;
    if(row.kind==='mirror'&&row.mode!=='live')return null;
    let pnl=row.pnl,factor=row.factor;
    const legs=new Map();
    for(const leg of basis){
      const q=root.PositionMarks.project(leg,row.mode,now);
      if(!q)return null; // never mix a stale leg with fresh legs
      pnl+=q.delta;
      if(row.kind==='mirror'){
        const scale=leg.return_per_usdt,old=1+scale*leg.unrealized_pnl;
        // Replace only this open leg's factor. Closed legs and original entry weights stay fixed.
        if(!Number.isFinite(factor)||!Number.isFinite(scale)||scale<=0||Math.abs(old)<1e-12)factor=null;
        else factor*=(1+scale*q.pnl)/old;
      }
      if(leg.leg_id!=null)legs.set(String(leg.leg_id),q);
    }
    const ret=row.kind==='mirror'?(Number.isFinite(factor)?(factor-1)*100:null)
      :row.capital>0?pnl/row.capital*100:null;
    return Number.isFinite(pnl)?{pnl,ret:Number.isFinite(ret)?ret:null,legs}:null;
  }

  // The WS heartbeat only knows engine strategies. Preserve REST accounting and ledger-owned mirrors.
  function mergeRuntime(summary,ws){
    if(!ws||!Array.isArray(ws.running)||!(Date.parse(ws.timestamp)> (Date.parse(summary.timestamp)||0)))return summary;
    const mirrors=(summary.running||[]).filter(s=>s.executor==='live_mirror');
    const running=[...ws.running,...mirrors];
    const byMode={...ws.running_by_mode,live:(ws.running_by_mode?.live||0)+mirrors.length};
    return {...summary,...ws,running,running_count:running.length,running_by_mode:byMode,
      strategy_performance:summary.strategy_performance||{},recent_signals:summary.recent_signals||[]};
  }

  // Patch cells in place when only values change; a selected or keyboard-focused row stays attached.
  function patchTable(tb,html){
    if(tb._boardHTML===html)return;
    const template=document.createElement('template');
    template.innerHTML=`<table><tbody>${html}</tbody></table>`;
    const next=template.content.querySelector('tbody');
    if(tb.rows.length!==next.rows.length||Array.from(next.rows).some((r,i)=>
      !r.dataset.strategyKey||tb.rows[i].dataset.strategyKey!==r.dataset.strategyKey)){
      tb.replaceChildren(...Array.from(next.rows));
    }else{
      Array.from(next.rows).forEach((row,i)=>{
        const current=tb.rows[i];
        if(current.className!==row.className)current.className=row.className;
        Array.from(row.cells).forEach((cell,j)=>{
          if(!current.cells[j].isEqualNode(cell))current.cells[j].replaceWith(cell);
        });
      });
    }
    tb._boardHTML=html;
  }
  root.StrategyRealtime=Object.freeze({project,mergeRuntime,patchTable,snapshotTTL});
})(globalThis);
