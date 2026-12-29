/* Indicative marks only. Never write into API snapshots, order inputs or account/risk state. */
(function(root){
  'use strict';
  const TTL=6000;
  const key=(exchange,symbol)=>`${String(exchange).toLowerCase()}:${String(symbol).toUpperCase().split(':')[0].replace(/[/_]/g,'')}`;
  const quotes=new Map();
  function ingest(payload,channel,now=Date.now()){
    let changed=false;
    for(const [exchange,rows] of Object.entries(payload||{})){
      for(const [symbol,tick] of Object.entries(rows||{})){
        const price=Number(tick?.[channel]), at=Date.parse(tick?.timestamp||tick?.received_at);
        if(!Number.isFinite(price)||price<=0||!Number.isFinite(at)||now-at>TTL||at-now>2000)continue;
        const id=channel+key(exchange,symbol);
        if(at<=(quotes.get(id)?.at||0))continue;
        quotes.set(id,{price,at});
        changed=true;
      }
    }
    return changed;
  }
  function expire(now=Date.now()){
    let removed=false;
    for(const [id,q] of quotes)if(now-q.at>TTL){quotes.delete(id);removed=true;}
    return removed;
  }
  function quote(row,mode,now){
    if(mode!=='live'&&mode!=='paper')return null;
    const id=key(row.exchange,row.symbol);
    // A last trade is not a derivatives mark. Don't use it to value a live position.
    const q=quotes.get((mode==='paper'?'last':'mark')+id);
    if(!q||now-q.at>TTL||q.at<(Date.parse(row.marked_at||row.updated_at)||0))return null;
    if(mode==='live'&&!id.endsWith('USDT'))return null;
    return q;
  }
  function project(row,mode,now=Date.now()){
    const q=quote(row,mode,now), qty=Math.abs(Number(row.quantity)), base=Number(row.current_price);
    if(!q||!['long','short'].includes(row.side)||!(qty>0&&base>0)||!Number.isFinite(qty*base)
       ||row.pnl_valued===false||row.unrealized_pnl==null||!Number.isFinite(Number(row.unrealized_pnl)))return null;
    // Add only the price delta, preserving any entry fees already charged by the mirror ledger.
    const delta=(q.price-base)*qty*(row.side==='short'?-1:1);
    const value=q.price*qty,pnl=Number(row.unrealized_pnl)+delta;
    return Number.isFinite(value)&&Number.isFinite(pnl)?{price:q.price,value,pnl,delta,at:q.at}:null;
  }
  function accountDelta(balance,now=Date.now()){
    // Match the exchange account snapshot, not the local legs (which can be netted or fee-adjusted).
    if(balance?.mode!=='live'||balance.stale||balance.display_equity_fallback_source||!balance.snapshot_ms
       ||now-balance.snapshot_ms>30000||!balance.live_position_count)return null;
    const basis=balance.live_mark_basis||[];
    if(basis.length!==balance.live_position_count)return null;
    let delta=0;
    for(const row of basis){
      const q=project(row,'live',now);
      if(!q||q.at<balance.snapshot_ms)return null;
      delta+=q.delta;
    }
    return delta;
  }
  root.PositionMarks=Object.freeze({ingest,expire,project,accountDelta,clear:()=>quotes.clear()});
})(globalThis);
