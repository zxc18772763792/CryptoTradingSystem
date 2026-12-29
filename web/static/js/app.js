const API_BASE='/api';
const state={positions:[],orders:[],strategies:[],availableStrategyTypes:[],strategyLibraryRows:[],strategyCatalogRows:[],summary:{running:[],recent_signals:[],runtime:{}},notifyRules:{},wsConnected:false,modeToken:'',bootCompleted:false,bootFailed:false,strategyHealth:null,lastHealthAlertKey:'',selectedStrategyName:'',closingPositions:{},lastSummarySnapshot:null,lastWsBackfillAtByTab:{}};
const researchState={lastFactorLibrary:null,lastMultiAsset:null,lastSentiment:null,lastAnalytics:null,lastOnchain:null,lastFama:null,lastOverview:null,pendingTimers:{},lastSentimentReqId:0};
const arbitrageState={catalog:[],selectedStrategy:'PairsTradingStrategy',initialized:false,lastSpec:null,symbolSeq:0,readiness:null,readinessKey:'',readinessLoading:false,readinessError:'',readinessSeq:0,readinessTimer:null};
const backtestUIState={mode:'classic',lastOptimize:null,lastCompare:null,lastRenderedBacktest:null,defaultCompareStrategies:[],factorTemplateRows:[],factorBatchSelection:new Set(),factorBatchSelectionInitialized:false};
const mlWorkflowState={models:[],features:[],loadedAt:0,featuresLoadedAt:0,lastTrainResult:null};
const dataHealthState={last:null};
const dataAnalyticsHealthState={last:null};
const uiLoadState={tabs:{},inFlight:{},requests:{},dataInitialized:false};
const BACKTEST_EXIT_TEMPLATE_OPTIONS=['SignalPlusTimeStop','ATRTrail','PartialPlusATR','ReversalOnly','Original'];
const BACKTEST_EXIT_TEMPLATE_LABELS={
SignalPlusTimeStop:'SignalPlusTimeStop（默认稳健）',
ATRTrail:'ATRTrail（趋势留盈）',
PartialPlusATR:'PartialPlusATR（分批 + ATR）',
ReversalOnly:'ReversalOnly（仅信号反转）',
Original:'Original（旧版离场）',
};
const DEFAULT_BACKTEST_EXIT_TEMPLATE='SignalPlusTimeStop';
const BACKTEST_CUSTOM_PARAMS_HINT='留空时使用策略默认参数。运行回测与参数优化会读取这里的 JSON；多策略对比不会读取这里的自由 JSON，只读取策略集合与专用批量参数。';
const summaryFetchState={statsTask:null,balancesTask:null,statsTaskStartedAt:0,balancesTaskStartedAt:0,statsTaskLastResult:null,balancesTaskLastResult:null,statsTaskLastResultAt:0,balancesTaskLastResultAt:0};
const RESEARCH_DEFAULT_SYMBOLS=['BTC/USDT','ETH/USDT','BNB/USDT','SOL/USDT','XRP/USDT','ADA/USDT','DOGE/USDT','TRX/USDT','LINK/USDT','AVAX/USDT','DOT/USDT','POL/USDT','LTC/USDT','BCH/USDT','ETC/USDT','ATOM/USDT','NEAR/USDT','APT/USDT','ARB/USDT','OP/USDT','SUI/USDT','INJ/USDT','RUNE/USDT','AAVE/USDT','MKR/USDT','UNI/USDT','FIL/USDT','HBAR/USDT','ICP/USDT','TON/USDT'];
const DEFAULT_STRATEGY_ALLOCATION=0.15;
let equityChart=null;
let plotlyResizeSeq=0;
let dataReloadTimer=null;
let summaryLoadPromise=null;
let dashboardSecondaryTimer=null;
let dashboardSlowHintTimer=null;
let tradingSecondaryTimer=null;
const TRADING_STATS_TIMEOUT_MS=35000;
const SUMMARY_STATS_SETTLE_TIMEOUT_MS=1500;
const SUMMARY_BALANCES_SETTLE_TIMEOUT_MS=9000;
const SUMMARY_BALANCES_TIMEOUT_MS=35000;
const SUMMARY_TASK_REUSE_MAX_AGE_MS=45000;
const SUMMARY_RESULT_CACHE_MAX_AGE_MS=90000;
const KNOWN_STRATEGY_CATEGORIES=['趋势','震荡','动量','均值回归','突破','成交量','波动率','风险','统计套利','Fama因子','微观结构','套利','量化','ML','宏观','其他'];
const STRATEGY_CATEGORY_ALIASES={机器学习:'ML',量化因子:'量化',量化多因子:'量化',多因子:'量化'};
const BACKTEST_GROUP_ORDER=['趋势类','震荡类','动量类','均值回归类','突破类','成交量类','波动率类','风险类','统计套利类','Fama因子类','微观结构类','套利类','量化类','ML类','宏观类','其他'];
const STRATEGY_LIST_TIMEOUT_MS=20000;
const STRATEGY_SUMMARY_TIMEOUT_MS=20000;
const STRATEGY_SUMMARY_REUSE_MAX_AGE_MS=30000;
const TRADING_ORDERS_TIMEOUT_MS=20000;
const TRADING_OPEN_ORDERS_TIMEOUT_MS=25000;
const TRADING_POSITIONS_TIMEOUT_MS=30000;
const TAB_BOOTSTRAP_GRACE_MS=12000;
const DASHBOARD_SECONDARY_LOAD_DELAY_MS=4500;
const TRADING_SECONDARY_LOAD_DELAY_MS=2500;
const CORE_TAB_POLL_INTERVAL_MS=12000;
const WS_BACKFILL_INTERVAL_MS=10000;
const SECONDARY_TAB_POLL_INTERVAL_MS=60000;
const tabBootstrapState={startedAt:{}};
const SHARED_POLL_KEY_PREFIX='cts_shared_poll_v1:';
const SHARED_POLL_TTL_MS=15000;
const SHARED_POLL_HEARTBEAT_MS=5000;
const sharedPollState={
tabId:`${Date.now().toString(36)}_${Math.random().toString(36).slice(2,10)}`,
ownedGroups:new Set(),
heartbeatTimer:null,
};

function sharedPollStorageKey(group){return `${SHARED_POLL_KEY_PREFIX}${String(group||'default').trim()||'default'}`;}
function readSharedPollLeader(group){
try{
  if(typeof window==='undefined'||!window.localStorage)return null;
  const raw=window.localStorage.getItem(sharedPollStorageKey(group));
  if(!raw)return null;
  const parsed=JSON.parse(raw);
  return parsed&&typeof parsed==='object'?parsed:null;
}catch{return null;}
}
function writeSharedPollLeader(group,payload){
try{
  if(typeof window==='undefined'||!window.localStorage)return;
  window.localStorage.setItem(sharedPollStorageKey(group),JSON.stringify(payload));
}catch{}
}
function releaseSharedPollGroup(group){
const normalized=String(group||'').trim();
if(!normalized)return;
try{
  const current=readSharedPollLeader(normalized);
  if(current&&String(current.id||'')===sharedPollState.tabId&&typeof window!=='undefined'&&window.localStorage){
    window.localStorage.removeItem(sharedPollStorageKey(normalized));
  }
}catch{}
sharedPollState.ownedGroups.delete(normalized);
}
function releaseAllSharedPollGroups(){
Array.from(sharedPollState.ownedGroups).forEach(group=>releaseSharedPollGroup(group));
}
function sharedPollGroupForTab(tabName){
const tab=String(tabName||'').trim();
if(!tab)return'';
if(tab==='dashboard'||tab==='trading'||tab==='strategies')return tab;
if(tab==='ai-research'||tab==='ai-agent')return'ai';
return'';
}
function canRunSharedPolling(group='default'){
const normalized=String(group||'').trim();
if(!normalized)return true;
if(typeof window==='undefined'||!window.localStorage)return true;
if(document.hidden)return false;
const now=Date.now();
const leader=readSharedPollLeader(normalized);
const leaderId=String(leader?.id||'').trim();
const leaderUpdatedAt=Number(leader?.updatedAt||0);
if(!leaderId||now-leaderUpdatedAt>SHARED_POLL_TTL_MS||leaderId===sharedPollState.tabId){
  writeSharedPollLeader(normalized,{id:sharedPollState.tabId,updatedAt:now});
  sharedPollState.ownedGroups.add(normalized);
  return true;
}
sharedPollState.ownedGroups.delete(normalized);
return false;
}
function ensureSharedPollHeartbeat(){
if(typeof window==='undefined'||sharedPollState.heartbeatTimer)return;
sharedPollState.heartbeatTimer=window.setInterval(()=>{
  if(document.hidden){
    releaseAllSharedPollGroups();
    return;
  }
  canRunSharedPolling('status');
  const group=sharedPollGroupForTab(getActiveTabName());
  if(group)canRunSharedPolling(group);
},SHARED_POLL_HEARTBEAT_MS);
}
if(typeof window!=='undefined'){
window.__ctsSharedPolling={
  canRun:canRunSharedPolling,
  groupForTab:sharedPollGroupForTab,
  releaseAll:releaseAllSharedPollGroups,
};
window.addEventListener('beforeunload',releaseAllSharedPollGroups);
window.addEventListener('pagehide',releaseAllSharedPollGroups);
ensureSharedPollHeartbeat();
}
if(typeof globalThis!=='undefined'&&typeof globalThis.sseError!=='function'){
globalThis.sseError=function sseError(event){
try{
const message=event&&event.message?event.message:event;
if(typeof console!=='undefined'&&typeof console.warn==='function')console.warn('sseError fallback invoked',message);
}catch{}
return false;
};
}

const mapOrderStatus=s=>({open:'未成交',closed:'已成交',canceled:'已撤销',expired:'已过期',rejected:'已拒绝',queued:'待触发'}[s]||s);
const mapSide=s=>s==='buy'?'买':s==='sell'?'卖':s;
const mapState=s=>({running:'运行中',idle:'空闲',paused:'已暂停',stopped:'已停止'}[s]||s);
const usdFormat=new Intl.NumberFormat('en-US',{style:'currency',currency:'USD'});
const fmt=v=>usdFormat.format(Number(v||0));
const fmtMaybe=v=>(v===null||v===undefined||Number.isNaN(Number(v)))?'--':fmt(v);
const fmtCompactUsd=v=>(v===null||v===undefined||Number.isNaN(Number(v)))?'--':new Intl.NumberFormat('en-US',{notation:'compact',maximumFractionDigits:2}).format(Number(v||0));
function fmtDurationSec(v){const sec=Math.max(0,Math.floor(Number(v||0)));const d=Math.floor(sec/86400),h=Math.floor((sec%86400)/3600),m=Math.floor((sec%3600)/60),s=sec%60;const out=[];if(d>0)out.push(`${d}d`);if(h>0||d>0)out.push(`${h}h`);if(m>0||h>0||d>0)out.push(`${m}m`);out.push(`${s}s`);return out.join(' ');}
const esc=v=>String(v??'').replace(/[&<>"']/g,m=>({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[m]));
const jsArg=v=>esc(JSON.stringify(String(v??'')));
const TIME_LOCALE='zh-CN';
const TIME_ZONE='Asia/Shanghai';
const TIME_ZONE_LABEL='上海时间 (UTC+8)';
if(typeof window!=='undefined'){
window.CTS_UI_LOCALE=TIME_LOCALE;
window.CTS_UI_TIMEZONE=TIME_ZONE;
window.CTS_UI_TIMEZONE_LABEL=TIME_ZONE_LABEL;
}
const BACKTEST_COMPARE_PRESET_KEY='cts_backtest_compare_presets_v1';
const BACKTEST_FACTOR_NAME_HINTS=[
'ResidualMom48hStrategy','Ret24hReversalStrategy','RelRet24hReversalStrategy',
'CloseLocation48hStrategy','ReturnEntropy4hStrategy','FalseBreakoutSupply24hStrategy','RangeAsymmetry48hStrategy',
'SessionAsiaFlow24hStrategy','SessionFlowRotation24hStrategy','VolumeWeightedReturn24hStrategy','WickImbalance48hStrategy',
'TurnoverEntropy48hStrategy','BodyVolumeCorr24hStrategy','CorrBreakdown24h72hStrategy','ExtremeRecency48hStrategy',
'UpDownBetaSpread24h72hStrategy','DirectionalRangeEfficiency48hStrategy','CrossSectionalStress4hStrategy',
'SignImbalance4hStrategy','VWAPSlope24hStrategy','VWAPGap48hStrategy','RelativeVolShock24hStrategy',
'LeadMarketResponse24h72hStrategy','BreakCountBalance24hStrategy'
];
const TS_TZ_SUFFIX_RE=/(?:[zZ]|[+-]\d{2}:?\d{2})$/;
function normalizeTimestampInput(value){
if(value instanceof Date)return Number.isFinite(value.getTime())?value.toISOString():'';
if(typeof value==='number'){const ms=value>1e12?value:value*1000;const d=new Date(ms);return Number.isFinite(d.getTime())?d.toISOString():'';}
const raw=String(value??'').trim();
if(!raw)return'';
const text=raw.replace(' ','T');
if(TS_TZ_SUFFIX_RE.test(text))return text;
if(/^\d{4}-\d{2}-\d{2}$/.test(text))return`${text}T00:00:00`;
if(/^\d{4}-\d{2}-\d{2}T\d{2}$/.test(text))return`${text}:00:00`;
if(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(text))return`${text}:00`;
return text;
}
function toDate(value){const text=normalizeTimestampInput(value);if(!text)return null;const d=new Date(text);return Number.isFinite(d.getTime())?d:null;}
function toMs(value){const d=toDate(value);return d?d.getTime():NaN;}
function fmtDateTimeOptions(d,options={}){return d.toLocaleString(TIME_LOCALE,{hour12:false,timeZone:TIME_ZONE,...options});}
function fmtDateTime(value){const d=toDate(value);return d?fmtDateTimeOptions(d):'--';}
function fmtTime(value){const d=toDate(value);return d?d.toLocaleTimeString(TIME_LOCALE,{hour12:false,timeZone:TIME_ZONE}):'--';}
function fmtAxisDateTime(value){const d=toDate(value);return d?fmtDateTimeOptions(d,{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}):'';}
function parseHeatmapBucketDate(value,bucket){
const text=String(value??'').trim();
if(!text)return null;
if(bucket==='hour'){const m=text.match(/^(\d{4}-\d{2}-\d{2})\s+(\d{2})(?::\d{2})?$/);if(m)return toDate(`${m[1]}T${m[2]}:00:00Z`);}
if(bucket==='day'){const m=text.match(/^(\d{4}-\d{2}-\d{2})$/);if(m)return toDate(`${m[1]}T00:00:00Z`);}
return toDate(text);
}
function fmtHeatmapBucket(value,bucket){
const d=parseHeatmapBucketDate(value,bucket);
if(!d)return String(value??'');
return bucket==='hour'
?fmtDateTimeOptions(d,{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'})
:d.toLocaleDateString(TIME_LOCALE,{year:'2-digit',month:'2-digit',day:'2-digit',timeZone:TIME_ZONE});
}
function plotlyTimeAxis(extra={}){
return{
type:'date',
showgrid:true,
gridcolor:'#283242',
tickformat:'%m-%d %H:%M',
hoverformat:'%Y-%m-%d %H:%M:%S',
tickformatstops:[
{dtickrange:[null,60000],value:'%H:%M:%S'},
{dtickrange:[60000,3600000],value:'%H:%M'},
{dtickrange:[3600000,86400000],value:'%m-%d %H:%M'},
{dtickrange:[86400000,604800000],value:'%m-%d'},
{dtickrange:[604800000,null],value:'%Y-%m-%d'}
],
...extra,
};
}
const STRATEGY_META={
// ===== 趋势类 =====
MAStrategy:{cat:'趋势',desc:'双均线金叉死叉'},
EMAStrategy:{cat:'趋势',desc:'EMA快慢线交叉'},
MACDStrategy:{cat:'趋势',desc:'MACD趋势跟随'},
MACDHistogramStrategy:{cat:'趋势',desc:'MACD柱体动量'},
ADXTrendStrategy:{cat:'趋势',desc:'ADX趋势强度确认'},
TrendFollowingStrategy:{cat:'趋势',desc:'多均线趋势跟踪'},
AroonStrategy:{cat:'趋势',desc:'Aroon趋势识别'},
// ===== 震荡类 =====
RSIStrategy:{cat:'震荡',desc:'RSI超买超卖'},
RSIDivergenceStrategy:{cat:'震荡',desc:'RSI顶底背离'},
StochasticStrategy:{cat:'震荡',desc:'KDJ随机震荡'},
BollingerBandsStrategy:{cat:'震荡',desc:'布林带回归'},
WilliamsRStrategy:{cat:'震荡',desc:'威廉超买超卖'},
CCIStrategy:{cat:'震荡',desc:'CCI通道指数'},
StochRSIStrategy:{cat:'震荡',desc:'RSI随机震荡'},
// ===== 动量类 =====
MomentumStrategy:{cat:'动量',desc:'价格动量突破'},
ROCStrategy:{cat:'动量',desc:'变化率动量'},
PriceAccelerationStrategy:{cat:'动量',desc:'价格加速度'},
// ===== 均值回归类 =====
MeanReversionStrategy:{cat:'均值回归',desc:'Z-Score回归'},
BollingerMeanReversionStrategy:{cat:'均值回归',desc:'布林带均值回归'},
VWAPReversionStrategy:{cat:'均值回归',desc:'VWAP价格回归'},
VWAPStrategy:{cat:'均值回归',desc:'成交量加权回归'},
MeanReversionHalfLifeStrategy:{cat:'均值回归',desc:'半衰期回归'},
// ===== 突破类 =====
BollingerSqueezeStrategy:{cat:'突破',desc:'布林带收窄突破'},
DonchianBreakoutStrategy:{cat:'突破',desc:'唐奇安通道突破'},
// ===== 成交量类 =====
MFIStrategy:{cat:'成交量',desc:'资金流量指标'},
OBVStrategy:{cat:'成交量',desc:'能量潮背离'},
TradeIntensityStrategy:{cat:'成交量',desc:'成交量异动'},
// ===== 波动率类 =====
ParkinsonVolStrategy:{cat:'波动率',desc:'高低波动率回归'},
// ===== 风险类 =====
UlcerIndexStrategy:{cat:'风险',desc:'下行风险择时'},
VaRBreakoutStrategy:{cat:'风险',desc:'VaR异常突破'},
MaxDrawdownStrategy:{cat:'风险',desc:'回撤反弹买入'},
SortinoRatioStrategy:{cat:'风险',desc:'风险调整趋势'},
// ===== 统计套利类 =====
PairsTradingStrategy:{cat:'统计套利',desc:'配对价差回归'},
FamaFactorArbitrageStrategy:{cat:'Fama因子',desc:'多因子横截面'},
HurstExponentStrategy:{cat:'统计套利',desc:'长记忆regime'},
// ===== 微观结构类 =====
OrderFlowImbalanceStrategy:{cat:'微观结构',desc:'订单流失衡'},
// ===== 套利类 =====
CEXArbitrageStrategy:{cat:'套利',desc:'跨所价差套利'},
TriangularArbitrageStrategy:{cat:'套利',desc:'三角路径套利'},
DEXArbitrageStrategy:{cat:'套利',desc:'链上DEX套利'},
FlashLoanArbitrageStrategy:{cat:'套利',desc:'闪电贷套利'},
// ===== 宏观类 =====
MarketSentimentStrategy:{cat:'宏观',desc:'恐慌贪婪指数',family:'ai_openai',decisionEngine:'openai',aiDriven:true},
SocialSentimentStrategy:{cat:'宏观',desc:'社媒情绪分析',family:'ai_openai',decisionEngine:'openai',aiDriven:true},
FundFlowStrategy:{cat:'宏观',desc:'交易所资金流',family:'ai_openai',decisionEngine:'openai',aiDriven:true},
WhaleActivityStrategy:{cat:'宏观',desc:'巨鲸地址追踪',family:'ai_openai',decisionEngine:'openai',aiDriven:true},
// ===== 量化多因子类 =====
MultiFactorHFStrategy:{cat:'量化',desc:'多因子高频组合(5m)'},
// ===== ML 类 =====
MLXGBoostStrategy:{cat:'ML',desc:'XGBoost 方向预测',family:'ml',decisionEngine:'ml',aiDriven:true}
};
const ARBITRAGE_STRATEGY_ORDER=['PairsTradingStrategy','FamaFactorArbitrageStrategy','CEXArbitrageStrategy','TriangularArbitrageStrategy','DEXArbitrageStrategy','FlashLoanArbitrageStrategy'];
function getStrategyMeta(name){
const meta=STRATEGY_META[String(name||'').trim()]||{};
return{
cat:normalizeStrategyCategory(meta.cat,'其他'),
desc:String(meta.desc||'可注册后在参数面板调整'),
risk:String(meta.risk||'medium'),
family:String(meta.family||'traditional'),
decisionEngine:String(meta.decisionEngine||'rule'),
aiDriven:!!meta.aiDriven,
};
}
function strategyCatalogMap(){
return Object.fromEntries((state.strategyCatalogRows||[]).map(row=>[String(row?.name||'').trim(),row]).filter(([name])=>Boolean(name)));
}
function normalizeStrategyCategory(category,fallback='其他'){
const candidate=normalizeStrategyCategoryText(category);
if(KNOWN_STRATEGY_CATEGORIES.includes(candidate))return candidate;
const fallbackText=normalizeStrategyCategoryText(fallback);
if(KNOWN_STRATEGY_CATEGORIES.includes(fallbackText))return fallbackText;
return'其他';
}
function normalizeStrategyCategoryText(category){
const raw=String(category||'').trim();
if(!raw)return'';
const repaired=repairPotentialMojibake(raw);
return String(STRATEGY_CATEGORY_ALIASES[repaired]||repaired).trim();
}
function repairPotentialMojibake(value){
const raw=String(value||'').trim();
if(!raw)return'';
if(/[\u4e00-\u9fff]/.test(raw))return raw;
try{
  const repaired=decodeURIComponent(escape(raw));
  if(repaired&&/[\u4e00-\u9fff]/.test(repaired))return repaired;
}catch{}
return raw;
}
function mergeStrategyCatalogRows(rows){
const normalized=(Array.isArray(rows)?rows:[]).map(row=>{
  const name=String(row?.name||'').trim();
  if(!name)return null;
  const existing=STRATEGY_META[name]||{};
  const category=normalizeStrategyCategory(row?.category, existing.cat||'其他');
  STRATEGY_META[name]={
    ...existing,
    cat:category,
    desc:String(row?.usage||existing.desc||name),
    risk:String(row?.risk||existing.risk||'medium'),
    family:String(row?.family||existing.family||'traditional'),
    decisionEngine:String(row?.decision_engine||existing.decisionEngine||'rule'),
    aiDriven:!!(row?.ai_driven ?? existing.aiDriven),
    strategyKind:String(row?.strategy_kind||existing.strategyKind||'classic'),
    templateLocked:!!(row?.template_locked ?? existing.templateLocked),
    factorFamily:String(row?.factor_family||existing.factorFamily||''),
    liveVerdict:String(row?.live_verdict||existing.liveVerdict||''),
    templateSpec:(row?.template_spec&&typeof row.template_spec==='object')?row.template_spec:(existing.templateSpec||{}),
    backtestSupported:!!row?.backtest_supported,
    backtestReason:String(row?.backtest_reason||existing.backtestReason||''),
    defaultStart:!!row?.default_start,
    recommendedTimeframe:String(row?.recommended_timeframe||existing.recommendedTimeframe||''),
    recommendedSymbols:Array.isArray(row?.recommended_symbols)?row.recommended_symbols:[...(existing.recommendedSymbols||[])],
  };
  return{
    ...row,
    name,
    category,
    usage:String(row?.usage||existing.desc||name),
    risk:String(row?.risk||existing.risk||'medium'),
    family:String(row?.family||existing.family||'traditional'),
    decision_engine:String(row?.decision_engine||existing.decisionEngine||'rule'),
    ai_driven:!!(row?.ai_driven ?? existing.aiDriven),
    strategy_kind:String(row?.strategy_kind||existing.strategyKind||'classic'),
    template_locked:!!(row?.template_locked ?? existing.templateLocked),
    locked_fields:Array.isArray(row?.locked_fields)?row.locked_fields:[],
    factor_family:String(row?.factor_family||existing.factorFamily||''),
    live_verdict:String(row?.live_verdict||existing.liveVerdict||''),
    template_spec:(row?.template_spec&&typeof row.template_spec==='object')?row.template_spec:{},
    backtest_supported:!!row?.backtest_supported,
    backtest_reason:String(row?.backtest_reason||existing.backtestReason||''),
    default_start:!!row?.default_start,
  };
}).filter(Boolean);
state.strategyCatalogRows=normalized;
if(normalized.length){
  state.availableStrategyTypes=normalized.map(row=>row.name);
  backtestUIState.defaultCompareStrategies=normalized.filter(row=>row.backtest_supported&&row.default_start).map(row=>row.name);
}
return normalized;
}
async function ensureStrategyCatalog(force=false){
if(!force&&Array.isArray(state.strategyCatalogRows)&&state.strategyCatalogRows.length)return state.strategyCatalogRows;
return runRequestSingleFlight('strategyCatalog',async()=>{
  try{
    const d=await api('/strategies/catalog',{timeoutMs:18000});
    return mergeStrategyCatalogRows(Array.isArray(d?.strategies)?d.strategies:[]);
  }catch(e){
    console.error(e);
    return Array.isArray(state.strategyCatalogRows)?state.strategyCatalogRows:[];
  }
});
}
function syncBacktestStrategyMeta(strategyName){
const catalogMap=strategyCatalogMap();
const row=catalogMap[String(strategyName||'').trim()];
renderBacktestSymbolMode(strategyName);
updateBacktestMlModelMeta();
if(!row)return;
// Sync recommended timeframe
const tf=String(row.recommended_timeframe||'').trim();
const tfSel=document.getElementById('backtest-timeframe');
if(tf&&tfSel){const opts=[...tfSel.options].map(o=>o.value);if(opts.includes(tf))tfSel.value=tf;}
const syms=Array.isArray(row.recommended_symbols)&&row.recommended_symbols.length?row.recommended_symbols:null;
if(syms&&syms.length){
  const existing=[
    ...[...(document.getElementById('backtest-symbol')?.options||[])].map(o=>String(o.value||'').trim()).filter(Boolean),
    ...[...(document.getElementById('backtest-pair-symbol')?.options||[])].map(o=>String(o.value||'').trim()).filter(Boolean),
  ];
  const preferredPrimary=String(syms[0]||'').trim();
  const preferredSecondary=String(row?.defaults?.pair_symbol||syms.find(sym=>String(sym||'').trim()&&String(sym||'').trim()!==preferredPrimary)||'').trim();
  syncBacktestSymbolSelectOptions([...syms,...existing], preferredPrimary, preferredSecondary);
}
if(isBacktestMlStrategy(strategyName)){
  ensureBacktestMlModelOptions().then(()=>{
    applyBacktestMlModelSelection();
  }).catch(err=>console.warn('ensureBacktestMlModelOptions failed',err?.message||err));
}
renderBacktestSymbolMode(strategyName);
}
function renderBacktestStrategySelect(rows){
const sel=document.getElementById('backtest-strategy');
if(!sel)return;
const supported=(Array.isArray(rows)?rows:[]).filter(row=>row&&row.name&&row.backtest_supported);
if(!supported.length)return;
const prev=String(sel.value||'').trim();
const grouped={};
for(const row of supported){
  const groupLabel=mapStrategyCatToBacktestGroup(row.category||'其他');
  (grouped[groupLabel]||(grouped[groupLabel]=[])).push(row);
}
const groupOrder=BACKTEST_GROUP_ORDER;
sel.innerHTML=groupOrder.filter(group=>Array.isArray(grouped[group])&&grouped[group].length).map(group=>{
  const options=grouped[group].sort((a,b)=>String(a.name).localeCompare(String(b.name),'zh-CN')).map(row=>{
    const usage=String(row.usage||'').trim();
    const label=usage?`${strategyTypeShortName(row.name)} - ${usage}`:String(row.name);
    return `<option value="${esc(row.name)}">${esc(label)}</option>`;
  }).join('');
  return `<optgroup label="${esc(group)} (${grouped[group].length})">${options}</optgroup>`;
}).join('');
const fallback=supported.some(row=>row.name===prev)?prev:(supported.find(row=>row.default_start)?.name||supported[0]?.name||'');
if(fallback)sel.value=fallback;
backtestUIState.compareCatalog=null;
// Bind strategy change → auto-sync timeframe & symbols
if(!sel._btMetaBound){
  sel._btMetaBound=true;
  sel.addEventListener('change',()=>syncBacktestStrategyMeta(sel.value));
}
// Only sync recommended meta on first load or when the selected strategy actually changes.
if(!prev || prev!==sel.value)syncBacktestStrategyMeta(sel.value);
if(typeof renderFactorTemplateOptions==='function')renderFactorTemplateOptions();
}
async function ensureBacktestStrategySelect(force=false){
const rows=await ensureStrategyCatalog(force);
const sel=document.getElementById('backtest-strategy');
const hasLoadedOptions=!!sel&&[...sel.options].some(opt=>String(opt.value||'').trim());
if(!force&&hasLoadedOptions&&Array.isArray(rows)&&rows.length)return rows;
renderBacktestStrategySelect(rows);
return rows;
}
async function ensureSelectedBacktestStrategy(){
await ensureBacktestStrategySelect();
const value=String(document.getElementById('backtest-strategy')?.value||'').trim();
if(!value)throw new Error('回测策略目录尚未加载完成');
return value;
}

function ensureSelectOption(id, value){
const el=document.getElementById(id);
const text=String(value||'').trim();
if(!(el instanceof HTMLSelectElement)||!text)return;
const exists=[...el.options].some(opt=>String(opt.value||'').trim()===text);
if(!exists){
  const opt=document.createElement('option');
  opt.value=text;
  opt.textContent=text;
  el.insertBefore(opt, el.firstChild||null);
}
}

function ensureBacktestExitTemplateSelect(templates=BACKTEST_EXIT_TEMPLATE_OPTIONS, defaultTemplate=DEFAULT_BACKTEST_EXIT_TEMPLATE){
const el=document.getElementById('backtest-exit-template');
if(!(el instanceof HTMLSelectElement))return;
const prev=String(el.value||'').trim();
const normalized=[...new Set((Array.isArray(templates)&&templates.length?templates:BACKTEST_EXIT_TEMPLATE_OPTIONS).map(v=>String(v||'').trim()).filter(Boolean))];
if(!normalized.length)return;
el.innerHTML=normalized.map(name=>`<option value="${esc(name)}">${esc(BACKTEST_EXIT_TEMPLATE_LABELS[name]||name)}</option>`).join('');
const resolvedDefault=normalized.includes(String(defaultTemplate||'').trim())?String(defaultTemplate).trim():(normalized.includes(DEFAULT_BACKTEST_EXIT_TEMPLATE)?DEFAULT_BACKTEST_EXIT_TEMPLATE:normalized[0]);
el.value=normalized.includes(prev)?prev:resolvedDefault;
}

function getBacktestExitTemplate(){
const el=document.getElementById('backtest-exit-template');
const value=String(el?.value||'').trim();
const resolved=BACKTEST_EXIT_TEMPLATE_OPTIONS.includes(value)?value:DEFAULT_BACKTEST_EXIT_TEMPLATE;
if(el instanceof HTMLSelectElement&&el.value!==resolved)el.value=resolved;
return resolved;
}

function backtestExitTemplateLabel(name){
const key=String(name||'').trim();
return BACKTEST_EXIT_TEMPLATE_LABELS[key]||key||DEFAULT_BACKTEST_EXIT_TEMPLATE;
}

function formatBacktestExitReasonBreakdown(breakdown){
const source=(breakdown&&typeof breakdown==='object'&&!Array.isArray(breakdown))?breakdown:{};
const labels={stop:'止损',trailing:'跟踪',reversal:'反转',partial:'分批',time_stop:'时限'};
const parts=Object.entries(labels).map(([key,label])=>{
  const count=Number(source?.[key]||0);
  return count>0?`${label}${count}`:'';
}).filter(Boolean);
return parts.join(' / ')||'无';
}

function getBacktestCustomParams(){
const field=document.getElementById('backtest-custom-params');
const raw=String(field?.value||'').trim();
if(!raw)return null;
// Rich-text copies can escape physical line breaks and encode leading spaces.
// Keep the newline itself, so malformed multiline JSON strings still fail.
const cleaned=raw.replace(/\\[ \t]*(?=\r?\n)/g,'').replace(/^(?:[ \t]*(?:&#x20;|&#32;|&nbsp;))+/gim,' ');
let parsed;
try{parsed=JSON.parse(cleaned);}catch(e){throw new Error(`自定义参数 JSON 无效: ${e.message}`);}
if(!parsed||typeof parsed!=='object'||Array.isArray(parsed))throw new Error('自定义参数 JSON 必须是对象');
if(cleaned!==raw)field.value=cleaned;
return parsed;
}
function getBacktestStrategyCatalogRow(strategyName=''){
const name=String(strategyName||document.getElementById('backtest-strategy')?.value||'').trim();
return (strategyCatalogMap()||{})[name]||null;
}
function isBacktestDualLegStrategy(strategyName=''){
const strategy=String(strategyName||document.getElementById('backtest-strategy')?.value||'').trim();
const row=getBacktestStrategyCatalogRow(strategy);
const defaults=(row&&typeof row.defaults==='object'&&!Array.isArray(row.defaults))?row.defaults:{};
return !!String(defaults?.pair_symbol||'').trim()||strategy==='PairsTradingStrategy';
}
function getBacktestPrimarySymbol(){
return String(document.getElementById('backtest-symbol')?.value||'').trim();
}
function getBacktestSecondarySymbol(){
return String(document.getElementById('backtest-pair-symbol')?.value||'').trim();
}
function syncBacktestSymbolSelectOptions(symbols, preferredPrimary='', preferredSecondary=''){
const normalized=[];
const seen=new Set();
(Array.isArray(symbols)?symbols:[]).forEach(sym=>{
  const text=String(sym||'').trim();
  if(!text||seen.has(text))return;
  seen.add(text);
  normalized.push(text);
});
const finalSymbols=normalized.length?normalized:[...RESEARCH_DEFAULT_SYMBOLS];
const primaryEl=document.getElementById('backtest-symbol');
const pairEl=document.getElementById('backtest-pair-symbol');
const currentPrimary=String(primaryEl?.value||preferredPrimary||'BTC/USDT').trim()||'BTC/USDT';
const currentSecondary=String(pairEl?.value||preferredSecondary||'').trim();
if(primaryEl){
  primaryEl.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${sym===currentPrimary?' selected':''}>${esc(sym)}</option>`).join('');
  primaryEl.value=finalSymbols.includes(currentPrimary)?currentPrimary:(finalSymbols.includes(preferredPrimary)?preferredPrimary:(finalSymbols.includes('BTC/USDT')?'BTC/USDT':finalSymbols[0]));
}
const primaryValue=String(primaryEl?.value||currentPrimary||'BTC/USDT').trim()||'BTC/USDT';
if(pairEl){
  const secondaryFallback=
    finalSymbols.find(sym=>sym===preferredSecondary&&sym!==primaryValue)
    || finalSymbols.find(sym=>sym!==primaryValue)
    || preferredSecondary
    || 'ETH/USDT';
  pairEl.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${sym===currentSecondary?' selected':''}>${esc(sym)}</option>`).join('');
  pairEl.value=(currentSecondary&&currentSecondary!==primaryValue&&finalSymbols.includes(currentSecondary))?currentSecondary:secondaryFallback;
}
}
function renderBacktestSymbolMode(strategyName=''){
const strategy=String(strategyName||document.getElementById('backtest-strategy')?.value||'').trim();
const dualLeg=isBacktestDualLegStrategy(strategy);
const labelEl=document.getElementById('backtest-symbol-label');
const pairGroupEl=document.getElementById('backtest-pair-symbol-group');
const primaryEl=document.getElementById('backtest-symbol');
const pairEl=document.getElementById('backtest-pair-symbol');
if(labelEl)labelEl.textContent=dualLeg?'主腿':'交易对';
if(pairGroupEl)pairGroupEl.style.display=dualLeg?'':'none';
if(!dualLeg||!(primaryEl instanceof HTMLSelectElement)||!(pairEl instanceof HTMLSelectElement))return;
const primaryValue=String(primaryEl.value||'').trim();
const preferredSecondary=String(getBacktestStrategyCatalogRow(strategy)?.defaults?.pair_symbol||'').trim();
if(!pairEl.value||String(pairEl.value||'').trim()===primaryValue){
  const fallback=
    [...pairEl.options].map(opt=>String(opt.value||'').trim()).find(sym=>sym&&sym!==primaryValue&&sym===preferredSecondary)
    || [...pairEl.options].map(opt=>String(opt.value||'').trim()).find(sym=>sym&&sym!==primaryValue)
    || preferredSecondary
    || 'ETH/USDT';
  if(fallback)pairEl.value=fallback;
}
}
function isBacktestMlStrategy(strategyName=''){
return isMlStrategyType(strategyName||document.getElementById('backtest-strategy')?.value||'');
}
function getSelectedBacktestMlModel(){
const modelId=String(document.getElementById('backtest-ml-model')?.value||'').trim();
return getMlModelById(modelId);
}
function requireSelectedBacktestMlModel(){
const model=getSelectedBacktestMlModel();
if(!model)throw new Error('请先在“已训练模型”中选择一个可用模型');
return model;
}
function updateBacktestMlModelMeta(){
const row=document.getElementById('backtest-ml-model-row');
const metaEl=document.getElementById('backtest-ml-model-meta');
const comparePanel=document.getElementById('backtest-ml-compare-panel');
if(!row||!metaEl)return;
const strategy=String(document.getElementById('backtest-strategy')?.value||'').trim();
const isMl=isBacktestMlStrategy(strategy);
row.style.display=isMl?'':'none';
if(comparePanel)comparePanel.style.display=isMl?'':'none';
if(!isMl){
  metaEl.textContent='选择 ML 策略后，可直接选用已训练模型进行回测。';
  return;
}
const model=getSelectedBacktestMlModel();
if(!model){
  metaEl.textContent='当前未选择模型，请先训练或刷新模型列表。选择 ML 策略后，“多策略对比”会切换为多模型对比。';
  return;
}
const metrics=model?.metrics||{};
metaEl.textContent=`${String(model.symbol||'BTC/USDT')} / ${String(model.timeframe||'1h')} / 阈值 ${Number(metrics?.prediction_threshold||0.55).toFixed(2)} / 特征 ${(Array.isArray(model.feature_columns)?model.feature_columns.length:0)} 个 / “多策略对比”会改为多模型对比`;
}
async function ensureBacktestMlModelOptions(force=false){
const selectEl=document.getElementById('backtest-ml-model');
if(!(selectEl instanceof HTMLSelectElement))return[];
const rows=await ensureMlModelCatalog(force);
selectEl.innerHTML=rows.length?rows.map(model=>`<option value="${esc(String(model?.model_id||''))}">${esc(mlModelLabel(model))}</option>`).join(''):'<option value="">暂无已训练模型</option>';
if(rows.length&&!String(selectEl.value||'').trim())selectEl.value=String(rows[0]?.model_id||'').trim();
renderBacktestMlCompareList(rows,{preserveSelection:!force,useDefault:true});
updateBacktestMlModelMeta();
return rows;
}
function applyBacktestMlModelSelection(){
const model=getSelectedBacktestMlModel();
if(!model)return;
const modelId=String(model?.model_id||'').trim();
const compareCheckbox=[...document.querySelectorAll('input[data-bt-ml-model]')].find(el=>String(el.value||'').trim()===modelId);
if(compareCheckbox)compareCheckbox.checked=true;
const comparePickedCount=document.getElementById('backtest-ml-picked-count');
if(comparePickedCount)comparePickedCount.textContent=`已选 ${getSelectedBacktestMlCompareModels().length}`;
const symbol=String(model.symbol||'').trim();
const timeframe=String(model.timeframe||'').trim();
if(symbol){
  ensureSelectOption('backtest-symbol',symbol);
  const el=document.getElementById('backtest-symbol');
  if(el)el.value=symbol;
}
if(timeframe){
  const tfEl=document.getElementById('backtest-timeframe');
  if(tfEl&&[...tfEl.options].some(opt=>String(opt.value||'').trim()===timeframe))tfEl.value=timeframe;
}
const params={
  model_path:resolveMlModelPath(model),
  model_id:String(model?.model_id||'').trim(),
  threshold:Number(model?.metrics?.prediction_threshold||0.55),
  feature_columns:Array.isArray(model?.feature_columns)?model.feature_columns:[],
};
setBacktestCustomParams(params,`已载入模型 ${String(model?.model_id||'')} 的回测参数；运行回测时会自动带上该模型。`);
updateBacktestMlModelMeta();
}
function mlCompareDefaultSelection(modelIds=[]){
const normalized=[...new Set((Array.isArray(modelIds)?modelIds:[]).map(id=>String(id||'').trim()).filter(Boolean))];
return normalized.slice(0,Math.min(3, normalized.length));
}
function getSelectedBacktestMlCompareModels(){
const ids=[...document.querySelectorAll('input[data-bt-ml-model]:checked')].map(el=>String(el.value||'').trim()).filter(Boolean);
return ids.map(id=>getMlModelById(id)).filter(Boolean);
}
function renderBacktestMlCompareList(rows,opts={}){
const box=document.getElementById('backtest-ml-compare-list');
if(!box)return;
const preserveSelection=opts.preserveSelection!==false;
const useDefault=opts.useDefault!==false;
const prevIds=new Set(preserveSelection?getSelectedBacktestMlCompareModels().map(model=>String(model?.model_id||'').trim()):[]);
const defaultIds=new Set(mlCompareDefaultSelection((rows||[]).map(model=>String(model?.model_id||'').trim())));
  box.innerHTML=(Array.isArray(rows)&&rows.length?rows:[]).map(model=>{
    const modelId=String(model?.model_id||'').trim();
    const selectedDropdownId=String(document.getElementById('backtest-ml-model')?.value||'').trim();
    const checked=prevIds.has(modelId)||(!preserveSelection&&selectedDropdownId===modelId)||(useDefault&&defaultIds.has(modelId));
    const metrics=model?.metrics||{};
    const summary=[
      String(model?.symbol||'BTC/USDT').trim()||'BTC/USDT',
      String(model?.timeframe||'1h').trim()||'1h',
      `AUC ${Number(metrics?.auc||0).toFixed(3)}`,
      `阈值 ${Number(metrics?.prediction_threshold||0.55).toFixed(2)}`,
      `特征 ${Array.isArray(model?.feature_columns)?model.feature_columns.length:0} 个`,
    ].join(' ｜ ');
    return `<label class="backtest-compare-item"><input type="checkbox" data-bt-ml-model value="${esc(modelId)}" ${checked?'checked':''}><span>${esc(modelId)}</span><span class="mini">${esc(summary)}</span></label>`;
  }).join('')||'<div class="list-item">暂无可用于对比的训练模型</div>';
const updateCount=()=>{const el=document.getElementById('backtest-ml-picked-count');if(el)el.textContent=`已选 ${getSelectedBacktestMlCompareModels().length}`;};
box.querySelectorAll('input[data-bt-ml-model]').forEach(cb=>cb.addEventListener('change',updateCount));
updateCount();
}
function bindBacktestMlCompareControls(){
if(backtestUIState._mlCompareBound)return;
backtestUIState._mlCompareBound=true;
const listEl=document.getElementById('backtest-ml-compare-list');
const allBtn=document.getElementById('btn-backtest-ml-select-all');
const noneBtn=document.getElementById('btn-backtest-ml-select-none');
const defaultBtn=document.getElementById('btn-backtest-ml-select-default');
const refreshBtn=document.getElementById('btn-backtest-ml-refresh-models');
const updateCount=()=>{const el=document.getElementById('backtest-ml-picked-count');if(el)el.textContent=`已选 ${getSelectedBacktestMlCompareModels().length}`;};
if(allBtn)allBtn.onclick=()=>{listEl?.querySelectorAll('input[data-bt-ml-model]').forEach(cb=>cb.checked=true);updateCount();};
if(noneBtn)noneBtn.onclick=()=>{listEl?.querySelectorAll('input[data-bt-ml-model]').forEach(cb=>cb.checked=false);updateCount();};
if(defaultBtn)defaultBtn.onclick=()=>renderBacktestMlCompareList(mlWorkflowState.models||[],{preserveSelection:false,useDefault:true});
if(refreshBtn)refreshBtn.onclick=async()=>{
  try{
    await ensureBacktestMlModelOptions(true);
    notify('ML 模型列表已刷新');
  }catch(err){
    notify(`刷新 ML 模型失败: ${err.message}`,true);
  }
};
}
function buildMlBacktestParamsFromModel(model,baseParams=null){
const params=(baseParams&&typeof baseParams==='object'&&!Array.isArray(baseParams))?{...baseParams}:{};
params.model_path=resolveMlModelPath(model);
params.model_id=String(model?.model_id||'').trim();
params.threshold=Number(model?.metrics?.prediction_threshold||params.threshold||0.55);
params.feature_columns=Array.isArray(model?.feature_columns)?model.feature_columns:[];
return params;
}
async function loadBacktestSymbolOptions(exchange){
const seedSymbols=Array.from(new Set([
  ...[...(document.getElementById('backtest-symbol')?.options||[])].map(opt=>String(opt.value||'').trim()).filter(Boolean),
  ...[...(document.getElementById('backtest-pair-symbol')?.options||[])].map(opt=>String(opt.value||'').trim()).filter(Boolean),
  ...RESEARCH_DEFAULT_SYMBOLS,
]));
syncBacktestSymbolSelectOptions(seedSymbols);
renderBacktestSymbolMode();
try{
  const ex=String(exchange||'binance').trim().toLowerCase()||'binance';
  const resp=await api(`/data/symbols?exchange=${encodeURIComponent(ex)}`,{timeoutMs:15000});
  const symbols=(Array.isArray(resp?.symbols)?resp.symbols:[]).filter(Boolean);
  if(symbols.length){
    const row=getBacktestStrategyCatalogRow();
    const defaults=(row&&typeof row.defaults==='object'&&!Array.isArray(row.defaults))?row.defaults:{};
    const recommended=Array.isArray(row?.recommended_symbols)?row.recommended_symbols:[];
    syncBacktestSymbolSelectOptions(
      [...recommended,...symbols],
      recommended[0]||getBacktestPrimarySymbol(),
      String(defaults?.pair_symbol||recommended.find(sym=>String(sym||'').trim()!==String(recommended[0]||'').trim())||getBacktestSecondarySymbol()).trim()
    );
  }
}catch(e){console.warn('loadBacktestSymbolOptions failed',e?.message||e);}
renderBacktestSymbolMode();
}
function buildBacktestRequestContext(strategyName='',options={}){
const strategy=String(strategyName||document.getElementById('backtest-strategy')?.value||'').trim();
const includeCustomParams=options?.includeCustomParams!==false;
const primarySymbol=getBacktestPrimarySymbol();
const dualLeg=isBacktestDualLegStrategy(strategy);
let params=includeCustomParams?getBacktestCustomParams():null;
let pairSymbol='';
if(dualLeg){
  pairSymbol=String(getBacktestSecondarySymbol()||'').trim();
  if(!pairSymbol||pairSymbol===primarySymbol){
    renderBacktestSymbolMode(strategy);
    pairSymbol=String(getBacktestSecondarySymbol()||'').trim();
  }
  if(pairSymbol){
    params={...(params&&typeof params==='object'&&!Array.isArray(params)?params:{}),pair_symbol:pairSymbol};
  }
}
let symbol=primarySymbol;
if(isBacktestMlStrategy(strategy)){
  const model=getSelectedBacktestMlModel();
  if(model){
    symbol=String(model?.symbol||primarySymbol).trim()||primarySymbol;
    params={
      ...(params&&typeof params==='object'&&!Array.isArray(params)?params:{}),
      model_path:resolveMlModelPath(model),
      model_id:String(model?.model_id||'').trim(),
      threshold:Number(model?.metrics?.prediction_threshold||0.55),
      feature_columns:Array.isArray(model?.feature_columns)?model.feature_columns:[],
    };
  }
}
return{
  strategy,
  symbol,
  pairSymbol,
  params:(params&&typeof params==='object'&&!Array.isArray(params))?params:null,
  useCustomRun:!!(params&&typeof params==='object'&&!Array.isArray(params)&&Object.keys(params).length),
};
}
function bindBacktestSymbolControls(){
if(backtestUIState._symbolModeBound)return;
backtestUIState._symbolModeBound=true;
const primaryEl=document.getElementById('backtest-symbol');
const pairEl=document.getElementById('backtest-pair-symbol');
if(primaryEl)primaryEl.addEventListener('change',()=>renderBacktestSymbolMode());
if(pairEl)pairEl.addEventListener('change',()=>renderBacktestSymbolMode());
const mlModelEl=document.getElementById('backtest-ml-model');
if(mlModelEl)mlModelEl.addEventListener('change',()=>applyBacktestMlModelSelection());
}

function estimateBacktestWindowDays(){
const startEl=document.getElementById('backtest-start-date');
const endEl=document.getElementById('backtest-end-date');
const start=toDate(startEl?.value||'');
const end=toDate(endEl?.value||'');
if(!start||!end)return 0;
const spanMs=end.getTime()-start.getTime();
if(!Number.isFinite(spanMs)||spanMs<=0)return 0;
return Math.ceil(spanMs/86400000);
}

function estimateBacktestRunTimeoutMs(strategyName, customParams=null){
const strategy=String(strategyName||'').trim();
if(strategy==='FamaFactorArbitrageStrategy'){
  const params=(customParams&&typeof customParams==='object'&&!Array.isArray(customParams))?customParams:{};
  const universeCount=Math.max(
    8,
    Math.min(
      36,
      Array.isArray(params.universe_symbols)
        ? params.universe_symbols.filter(v=>String(v||'').trim()).length
        : (Number(params.max_symbols||0)>0?Number(params.max_symbols):12)
    )
  );
  const lookbackBars=Math.max(240,Math.min(6000,Number(params.lookback_bars||720)||720));
  const windowDays=Math.max(60,Math.min(3650,estimateBacktestWindowDays()||365));
  const timeoutMs=
    18000+
    universeCount*1800+
    Math.ceil(lookbackBars/240)*2200+
    Math.ceil(windowDays/90)*1800;
  return Math.max(40000,Math.min(120000,timeoutMs));
}
return 12000;
}
function recommendBacktestCompareWindowDays(timeframe='1h',strategyCount=1,maxTrials=48){
const tf=String(timeframe||'1h').trim()||'1h';
const sec=Math.max(1,timeframeSeconds(tf));
let days=365;
if(sec<=5*60)days=14;
else if(sec<=15*60)days=30;
else if(sec<=60*60)days=90;
else if(sec<=4*3600)days=180;
const strategies=Math.max(1,Math.min(32,parseInt(strategyCount,10)||1));
const trials=Math.max(8,Math.min(512,parseInt(maxTrials,10)||48));
if(strategies>=12)days=Math.round(days*0.5);
else if(strategies>=6)days=Math.round(days*0.75);
if(trials>48)days=Math.round(days*0.75);
const minDays=sec<=15*60?7:(sec<=60*60?30:60);
return Math.max(minDays,Math.min(3650,days));
}
function resolveBacktestCompareExecutionScope({requestedStart='',requestedEnd='',timeframe='1h',strategyCount=1,maxTrials=48}={}){
const startText=String(requestedStart||'').trim();
const endText=String(requestedEnd||'').trim();
if(startText||endText){
  return {
    startDate:startText,
    endDate:endText,
    windowDays:Math.max(1,estimateBacktestWindowDays()||recommendBacktestCompareWindowDays(timeframe,strategyCount,maxTrials)),
    autoWindowApplied:false,
    note:'',
  };
}
const windowDays=recommendBacktestCompareWindowDays(timeframe,strategyCount,maxTrials);
const endMs=Date.now();
const startMs=endMs-windowDays*86400000;
return {
  startDate:new Date(startMs).toISOString(),
  endDate:new Date(endMs).toISOString(),
  windowDays,
  autoWindowApplied:true,
  note:`未填写区间，已自动锁定最近 ${windowDays} 天进行多策略对比；如需全历史，请手动填写开始/结束时间。`,
};
}
function estimateBacktestCompareTimeoutMs(strategyCount,maxTrials,timeframe='1h',windowDaysOverride=null){
const strategies=Math.max(1,Math.min(64,parseInt(strategyCount,10)||1));
const trials=Math.max(8,Math.min(512,parseInt(maxTrials,10)||48));
const tf=String(timeframe||'1h').trim()||'1h';
const sec=Math.max(1,timeframeSeconds(tf));
const fallbackWindow=Math.max(60,Math.min(3650,estimateBacktestWindowDays()||recommendDownloadDays(tf)||365));
const windowDays=Math.max(7,Math.min(3650,Number(windowDaysOverride||0)||fallbackWindow));
const windowFactor=Math.max(1,Math.ceil(windowDays/(sec<=15*60?45:90)));
const perTrialCost=sec<=15*60?260:230;
const denseComparePenalty=Math.max(0,strategies-20)*6000;
const timeoutMs=
  45000+
  strategies*trials*perTrialCost+
  windowFactor*25000+
  denseComparePenalty;
return Math.max(60000,Math.min(20*60*1000,timeoutMs));
}
function estimateBacktestOptimizeTimeoutMs(strategyName='',maxTrials=48,timeframe='1h',windowDaysOverride=null,customParams=null){
const strategy=String(strategyName||'').trim();
const trials=Math.max(8,Math.min(1024,parseInt(maxTrials,10)||48));
const tf=String(timeframe||'1h').trim()||'1h';
const sec=Math.max(1,timeframeSeconds(tf));
const params=(customParams&&typeof customParams==='object'&&!Array.isArray(customParams))?customParams:{};
const fallbackWindow=Math.max(30,Math.min(3650,estimateBacktestWindowDays()||recommendDownloadDays(tf)||365));
const windowDays=Math.max(7,Math.min(3650,Number(windowDaysOverride||0)||fallbackWindow));
const windowFactor=Math.max(1,Math.ceil(windowDays/(sec<=15*60?45:90)));
const perTrialCost=sec<=15*60?1500:(sec<=60*60?1250:1000);
let strategyPenalty=0;
if(strategy==='FamaFactorArbitrageStrategy'){
  const universeCount=Math.max(
    8,
    Math.min(
      36,
      Array.isArray(params.universe_symbols)
        ? params.universe_symbols.filter(v=>String(v||'').trim()).length
        : (Number(params.max_symbols||0)>0?Number(params.max_symbols):12)
    )
  );
  strategyPenalty+=universeCount*1400;
}
if(isBacktestDualLegStrategy(strategy))strategyPenalty+=12000;
if(isBacktestMlStrategy(strategy))strategyPenalty+=18000;
const timeoutMs=
  45000+
  trials*perTrialCost+
  windowFactor*18000+
  strategyPenalty;
return Math.max(90000,Math.min(20*60*1000,timeoutMs));
}

const BACKTEST_MODE_NOTES={
classic:'自由选择策略、交易对、周期、退出模板和优化参数。',
factor_template:'按模板设定的周期、调仓频率、持有期和执行方式回测。',
factor_batch:'按周期分组回测，点击排名查看模板详情。',
};
const FACTOR_BACKTEST_DEFAULT_UNIVERSE_LIMIT=20;
const FACTOR_BACKTEST_DEFAULT_BATCH_LIMIT=6;
function isFactorTemplateRow(row){
if(!row||row.backtest_supported===false)return false;
const name=String(row?.name||row?.value||'').trim();
const spec=(row?.template_spec&&typeof row.template_spec==='object')?row.template_spec:{};
const defaults=(row?.defaults&&typeof row.defaults==='object')?row.defaults:{};
const family=String(row.factor_family||row.family||defaults.family||'').toLowerCase();
const hay=[name,row.usage,row.description,row.strategy_kind,family,spec.strategy_id,spec.execution_mode].map(v=>String(v||'').toLowerCase()).join(' ');
const hasTemplateMeta=String(row.strategy_kind||'')==='factor_template'||row.template_locked||spec.strategy_id||defaults.strategy_id;
const metaSaysCrossSection=hasTemplateMeta&&(family.includes('cross_section')||family.includes('cross-section')||hay.includes('cross_section')||hay.includes('cross-section')||hay.includes('intraday'));
const nameSaysCrossSection=/intraday|cross[_\-\s]?section/i.test(name)||BACKTEST_FACTOR_NAME_HINTS.includes(name);
return !!(metaSaysCrossSection||nameSaysCrossSection);
}
function getFactorTemplateRows(){
const catalogRows=Array.isArray(state.strategyCatalogRows)?state.strategyCatalogRows:[];
let rows=catalogRows.filter(isFactorTemplateRow);
if(!rows.length){
  const catalog=getBacktestStrategyCatalogFromSelect();
  rows=(catalog.items||[]).filter(isFactorTemplateRow).map(it=>({
    name:it.value,
    usage:it.label,
    category:it.groupLabel,
    strategy_kind:'factor_template',
    template_locked:true,
    factor_family:'cross_section',
    backtest_supported:true,
    recommended_timeframe:'5m',
    recommended_symbols:RESEARCH_DEFAULT_SYMBOLS.slice(0,20),
    template_spec:{strategy_id:it.value.replace(/Strategy$/,''),timeframe:'5m',execution_mode:'name_fallback'}
  }));
}
backtestUIState.factorTemplateRows=rows;
return rows;
}
function getFactorTemplateRow(name=''){
const key=String(name||'').trim();
return getFactorTemplateRows().find(row=>String(row?.name||'').trim()===key)||null;
}
function factorTemplateUniverse(row){
const defaults=(row?.defaults&&typeof row.defaults==='object')?row.defaults:{};
const fromDefaults=Array.isArray(defaults.universe_symbols)?defaults.universe_symbols:[];
const fromRecommended=Array.isArray(row?.recommended_symbols)?row.recommended_symbols:[];
return [...new Set([...fromDefaults,...fromRecommended].map(v=>String(v||'').trim()).filter(Boolean))];
}
function getFactorTemplateSelectedSymbols(id,row=null){
const selected=[...(document.getElementById(id)?.selectedOptions||[])].map(opt=>String(opt.value||'').trim()).filter(Boolean);
if(selected.length)return selected;
const rec=factorTemplateUniverse(row);
return rec.length?rec.map(v=>String(v||'').trim()).filter(Boolean):['BTC/USDT','ETH/USDT','SOL/USDT','BNB/USDT'];
}
function syncFactorUniverseSelect(id,symbols=[],selected=null){
const el=document.getElementById(id);
if(!(el instanceof HTMLSelectElement))return;
const unique=[...new Set((Array.isArray(symbols)?symbols:[]).map(v=>String(v||'').trim()).filter(Boolean))];
const picked=new Set((Array.isArray(selected)?selected:unique).map(v=>String(v||'').trim()).filter(Boolean));
el.innerHTML=unique.map(sym=>`<option value="${esc(sym)}" ${picked.has(sym)?'selected':''}>${esc(sym)}</option>`).join('');
}
function factorTemplateSpec(row){
const explicit=(row?.template_spec&&typeof row.template_spec==='object')?row.template_spec:{};
if(Object.keys(explicit).length)return explicit;
const defaults=(row?.defaults&&typeof row.defaults==='object')?row.defaults:{};
const strategyId=String(defaults.strategy_id||'').trim();
const executionMode=String(defaults.execution_mode||'').trim();
if(!strategyId||!executionMode)return {};
return {
  strategy_id:strategyId,
  timeframe:String(defaults.timeframe||row?.recommended_timeframe||'5m').trim()||'5m',
  lookback_bars:defaults.lookback_bars,
  rebalance_bars:defaults.rebalance_bars,
  horizon_bars:defaults.horizon_bars||defaults.rebalance_bars,
  direction:defaults.direction,
  execution_mode:executionMode,
  long_quantile:defaults.long_quantile,
  short_quantile:defaults.short_quantile,
  max_symbol_weight:defaults.max_symbol_weight,
  min_universe_size:defaults.min_universe_size,
  fee_bps_per_side:defaults.fee_bps_per_side,
  min_slippage_bps_per_side:defaults.min_slippage_bps_per_side,
  max_slippage_bps_per_side:defaults.max_slippage_bps_per_side,
};
}
function factorTemplateTimeframe(row){
return String(factorTemplateSpec(row).timeframe||row?.recommended_timeframe||'5m').trim()||'5m';
}
function toDatetimeLocalValue(date){
const d=date instanceof Date?date:new Date(date);
if(!Number.isFinite(d.getTime()))return'';
return klineShanghaiAxisIso(d.getTime()).slice(0,16);
}
function applyFactorSamplePreset(prefix,force=false){
const preset=String(document.getElementById(`${prefix}-sample-preset`)?.value||'').trim();
const startEl=document.getElementById(`${prefix}-start-date`);
const endEl=document.getElementById(`${prefix}-end-date`);
if(!(startEl instanceof HTMLInputElement)||!(endEl instanceof HTMLInputElement))return;
if(preset==='form_range'){
  if(force||!startEl.value)startEl.value=String(document.getElementById('backtest-start-date')?.value||'');
  if(force||!endEl.value)endEl.value=String(document.getElementById('backtest-end-date')?.value||'');
  return;
}
const days=({recent_30d:30,recent_90d:90,recent_180d:180})[preset];
if(!days)return;
const end=new Date();
const start=new Date(end.getTime()-days*86400000);
if(force||!startEl.value)startEl.value=toDatetimeLocalValue(start);
if(force||!endEl.value)endEl.value=toDatetimeLocalValue(end);
}
function renderFactorTemplateSpec(row){
const host=document.getElementById('factor-template-spec');
if(!host)return;
const tfPreview=document.getElementById('factor-template-timeframe-preview');
if(!row){
  host.innerHTML='<div class="list-item"><span>模板规格</span><span>请选择因子模板</span></div>';
  if(tfPreview)tfPreview.value='等待模板';
  return;
}
const spec=factorTemplateSpec(row);
if(tfPreview)tfPreview.value=factorTemplateTimeframe(row);
[
  ['factor-template-long-quantile',spec.long_quantile],
  ['factor-template-short-quantile',spec.short_quantile],
  ['factor-template-max-weight',spec.max_symbol_weight],
  ['factor-template-min-volume',row?.defaults?.min_quote_volume],
].forEach(([id,value])=>{const el=document.getElementById(id);if(el&&value!==undefined&&value!==null&&String(el.value||'')==='')el.value=String(value);});
const cards=[
  ['周期',factorTemplateTimeframe(row)],
  ['lookback',spec.lookback_bars||'-'],
  ['rebalance',spec.rebalance_bars||'-'],
  ['horizon',spec.horizon_bars||'-'],
  ['执行模板',spec.execution_mode||'-'],
  ['方向',spec.direction||'-'],
  ['family',row.factor_family||row?.defaults?.family||'-'],
  ['状态',row.live_verdict||row?.defaults?.live_verdict||'-'],
];
host.innerHTML=`<div class="factor-template-spec-grid">${cards.map(([label,value])=>`<div class="factor-template-spec-card"><div class="label">${esc(label)}</div><div class="value">${esc(value)}</div></div>`).join('')}</div><details><summary>模板原始规格</summary><pre>${esc(JSON.stringify(spec,null,2))}</pre></details>`;
}
function renderFactorTemplateOptions(){
const rows=getFactorTemplateRows();
const sel=document.getElementById('factor-template-strategy');
if(sel instanceof HTMLSelectElement){
  const prev=String(sel.value||'').trim();
  sel.innerHTML=rows.length
    ? rows.map(row=>`<option value="${esc(row.name)}">${esc(strategyTypeShortName(row.name))} - ${esc(row.usage||row.description||'')}</option>`).join('')
    : '<option value="">暂无因子模板</option>';
  if(prev&&rows.some(row=>String(row.name)===prev))sel.value=prev;
  else if(rows[0])sel.value=String(rows[0].name||'');
}
const row=getFactorTemplateRow(sel?.value||'')||rows[0]||null;
const rowUniverse=factorTemplateUniverse(row);
const seed=[...rowUniverse,...RESEARCH_DEFAULT_SYMBOLS];
const defaultUniverse=rowUniverse.length?rowUniverse.slice(0,FACTOR_BACKTEST_DEFAULT_UNIVERSE_LIMIT):seed.slice(0,FACTOR_BACKTEST_DEFAULT_UNIVERSE_LIMIT);
syncFactorUniverseSelect('factor-template-universe',seed,defaultUniverse);
syncFactorUniverseSelect('factor-batch-universe',seed,defaultUniverse);
renderFactorTemplateSpec(row);
renderFactorBatchList();
}
function buildFactorTemplateParams(row,prefix='factor-template'){
const params={...(row?.defaults&&typeof row.defaults==='object'?row.defaults:{})};
const universe=getFactorTemplateSelectedSymbols(`${prefix}-universe`,row);
if(universe.length){
  params.universe_symbols=universe;
  params.max_symbols=Math.max(Number(params.max_symbols||0)||0,universe.length);
}
const overrides=[
  ['long_quantile',`${prefix}-long-quantile`],
  ['short_quantile',`${prefix}-short-quantile`],
  ['max_symbol_weight',`${prefix}-max-weight`],
  ['min_quote_volume',`${prefix}-min-volume`],
];
for(const [key,id] of overrides){
  const raw=String(document.getElementById(id)?.value||'').trim();
  if(raw==='')continue;
  const n=Number(raw);
  if(Number.isFinite(n))params[key]=n;
}
return params;
}
function backtestFormBound(id){
const value=document.getElementById(id)?.value;
return value?`${value}+08:00`:'';
}
function factorRunDates(prefix){
applyFactorSamplePreset(prefix,false);
return {
  start:backtestFormBound(`${prefix}-start-date`),
  end:backtestFormBound(`${prefix}-end-date`),
};
}
async function runFactorTemplateBacktest(){
const row=getFactorTemplateRow(document.getElementById('factor-template-strategy')?.value||'');
if(!row){notify('请选择因子模板',true);return;}
const params=buildFactorTemplateParams(row,'factor-template');
const universe=Array.isArray(params.universe_symbols)?params.universe_symbols:[];
const symbol=String(universe[0]||row?.recommended_symbols?.[0]||'BTC/USDT');
const tf=factorTemplateTimeframe(row);
const capital=Number(document.getElementById('factor-template-capital')?.value||10000);
const dates=factorRunDates('factor-template');
let u=`/backtest/run_custom?strategy=${encodeURIComponent(row.name)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(tf)}&initial_capital=${encodeURIComponent(capital)}&commission_rate=${encodeURIComponent(0.0004)}&slippage_bps=${encodeURIComponent(2)}&include_series=true&params_json=${encodeURIComponent(JSON.stringify(params))}`;
if(dates.start)u+=`&start_date=${encodeURIComponent(dates.start)}`;
if(dates.end)u+=`&end_date=${encodeURIComponent(dates.end)}`;
renderBacktestExtraLoading('因子模板回测运行中',`${row.name} / ${tf} / 币池 ${universe.length||'-'} 个`);
const result=await api(u,{method:'POST',timeoutMs:estimateBacktestCompareTimeoutMs(1,8,tf,90)});
renderBacktest(result);
renderBacktestExtraStatus('因子模板回测',`${row.name} 已按固定模板执行。`);
notify('因子模板回测完成');
}
function selectedFactorBatchRows(){
const selection=backtestUIState.factorBatchSelection instanceof Set?backtestUIState.factorBatchSelection:new Set();
backtestUIState.factorBatchSelection=selection;
return [...selection].map(name=>getFactorTemplateRow(name)).filter(Boolean);
}
function updateFactorBatchCount(){
const c=document.getElementById('factor-batch-picked-count');
if(c)c.textContent=`已选 ${selectedFactorBatchRows().length}`;
}
function renderFactorBatchList(){
const box=document.getElementById('factor-batch-list');
if(!box)return;
const search=String(document.getElementById('factor-batch-search')?.value||'').trim().toLowerCase();
const verdict=String(document.getElementById('factor-batch-verdict-filter')?.value||'').trim();
const tf=String(document.getElementById('factor-batch-timeframe-filter')?.value||'').trim();
const rows=getFactorTemplateRows().filter(row=>{
  const spec=factorTemplateSpec(row);
  const hay=[row.name,row.usage,row.description,row.factor_family,row.live_verdict,spec.execution_mode].map(v=>String(v||'').toLowerCase()).join(' ');
  if(search&&!hay.includes(search))return false;
  if(verdict&&String(row.live_verdict||row?.defaults?.live_verdict||'')!==verdict)return false;
  if(tf&&factorTemplateTimeframe(row)!==tf)return false;
  return true;
});
if(!backtestUIState.factorBatchSelection||!(backtestUIState.factorBatchSelection instanceof Set)){
  backtestUIState.factorBatchSelection=new Set();
}
if(!backtestUIState.factorBatchSelectionInitialized){
  backtestUIState.factorBatchSelectionInitialized=true;
  rows.filter(row=>String(row.live_verdict||row?.defaults?.live_verdict||'priority')==='priority').slice(0,FACTOR_BACKTEST_DEFAULT_BATCH_LIMIT).forEach(row=>backtestUIState.factorBatchSelection.add(row.name));
}
box.innerHTML=rows.length?rows.map(row=>{
  const spec=factorTemplateSpec(row);
  const checked=backtestUIState.factorBatchSelection.has(row.name);
  return `<label class="backtest-compare-item"><input type="checkbox" data-factor-batch-strategy value="${esc(row.name)}" ${checked?'checked':''}><span>${esc(row.name)}</span><span class="mini">${esc(factorTemplateTimeframe(row))} | ${esc(spec.execution_mode||'-')} | ${esc(row.live_verdict||'-')}</span></label>`;
}).join(''):'<div class="list-item">暂无匹配的因子模板</div>';
box.querySelectorAll('input[data-factor-batch-strategy]').forEach(cb=>cb.addEventListener('change',()=>{
  if(cb.checked)backtestUIState.factorBatchSelection.add(cb.value);
  else backtestUIState.factorBatchSelection.delete(cb.value);
  updateFactorBatchCount();
}));
updateFactorBatchCount();
}
async function runFactorBatchBacktest(){
const rows=selectedFactorBatchRows();
if(!rows.length){notify('请至少勾选一个因子模板',true);return;}
const universe=getFactorTemplateSelectedSymbols('factor-batch-universe',rows[0]);
const symbol=String(universe[0]||'BTC/USDT');
const capital=Number(document.getElementById('factor-batch-capital')?.value||10000);
const dates=factorRunDates('factor-batch');
const groups=new Map();
rows.forEach(row=>{const tf=factorTemplateTimeframe(row);if(!groups.has(tf))groups.set(tf,[]);groups.get(tf).push(row);});
const allResults=[];
let dataPoints=0;
renderBacktestExtraLoading('批量因子运行中',`按 ${groups.size} 个周期分组执行，共 ${rows.length} 个模板。`);
const localOut=document.getElementById('factor-batch-output');
if(localOut)localOut.innerHTML=`<div class="list-item"><span>批量因子运行中</span><span>${rows.length} 个模板 / ${universe.length} 个币</span></div>`;
for(const [tf,groupRows] of groups.entries()){
  const params={universe_symbols:universe,max_symbols:Math.max(universe.length,Number(groupRows[0]?.defaults?.max_symbols||0)||0)};
  let u=`/backtest/compare?strategies=${encodeURIComponent(groupRows.map(r=>r.name).join(','))}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(tf)}&initial_capital=${encodeURIComponent(capital)}&commission_rate=${encodeURIComponent(0.0004)}&slippage_bps=${encodeURIComponent(2)}&pre_optimize=false&optimize_max_trials=8&params_json=${encodeURIComponent(JSON.stringify(params))}`;
  if(dates.start)u+=`&start_date=${encodeURIComponent(dates.start)}`;
  if(dates.end)u+=`&end_date=${encodeURIComponent(dates.end)}`;
  const d=await api(u,{method:'POST',timeoutMs:estimateBacktestCompareTimeoutMs(groupRows.length,8,tf,90)});
  dataPoints+=Number(d?.data_points||0);
  (Array.isArray(d?.results)?d.results:[]).forEach(item=>{
    const row=getFactorTemplateRow(item.strategy);
    const itemExitTemplate=String(item?.exit_template||d?.exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE).trim()||DEFAULT_BACKTEST_EXIT_TEMPLATE;
    const itemUseStopTake=!!(item?.use_stop_take ?? d?.use_stop_take ?? false);
    const itemStopLoss=item?.stop_loss_pct ?? d?.stop_loss_pct ?? null;
    const itemTakeProfit=item?.take_profit_pct ?? d?.take_profit_pct ?? null;
    const previewParams={...params,...(item.optimized_params||{})};
    allResults.push({
      ...item,
      timeframe:tf,
      symbol,
      requested_start_date:dates.start,
      requested_end_date:dates.end,
      exit_template:itemExitTemplate,
      use_stop_take:itemUseStopTake,
      stop_loss_pct:itemStopLoss,
      take_profit_pct:itemTakeProfit,
      register_spec:{strategy_type:item.strategy,symbol,timeframe:tf,params:previewParams,symbols:universe,exchange:'binance',exit_template:itemExitTemplate,use_stop_take:itemUseStopTake,stop_loss_pct:itemStopLoss,take_profit_pct:itemTakeProfit},
      factor_family:row?.factor_family||row?.defaults?.family||'',
      live_verdict:row?.live_verdict||row?.defaults?.live_verdict||'',
      execution_mode:factorTemplateSpec(row).execution_mode||'',
    });
  });
}
const payload={
  compare_mode:'factor_batch',
  symbol:`因子币池(${universe.length})`,
  timeframe:[...groups.keys()].join(','),
  initial_capital:capital,
  commission_rate:0.0004,
  slippage_bps:2,
  exit_template:DEFAULT_BACKTEST_EXIT_TEMPLATE,
  default_exit_template:DEFAULT_BACKTEST_EXIT_TEMPLATE,
  use_stop_take:false,
  stop_loss_pct:null,
  take_profit_pct:null,
  requested_start_date:dates.start,
  requested_end_date:dates.end,
  data_points:dataPoints,
  pre_optimize:false,
  results:allResults,
};
renderFactorBatchOutput(payload);
notify('批量因子对比完成');
}
function renderFactorBatchOutput(data){
const out=getBacktestExtraPanel();
if(!out)return;
const rows=(Array.isArray(data?.results)?data.results:[]).filter(r=>r&&!r.error);
const errRows=(Array.isArray(data?.results)?data.results:[]).filter(r=>r&&r.error);
const ranked=[...rows].sort((a,b)=>Number(b.total_return||-1e9)-Number(a.total_return||-1e9)||Number(b.sharpe_ratio||-1e9)-Number(a.sharpe_ratio||-1e9));
backtestUIState.lastCompare={...(data||{}),ranked};
out.innerHTML=`
<div class="list-item"><span>批量因子对比（${esc(data.timeframe||'-')}）</span><span>成功 ${ranked.length} / 总计 ${(data.results||[]).length}</span></div>
<div class="list-item"><span>样本区间 / 币池</span><span>${esc(data.requested_start_date||'-')} ~ ${esc(data.requested_end_date||'-')} | ${esc(data.symbol||'-')}</span></div>
<div class="backtest-table-wrap"><table class="data-table"><thead><tr><th>排名</th><th>因子模板</th><th>周期</th><th>执行模板</th><th>状态</th><th>净收益</th><th>Sharpe</th><th>MaxDD</th><th>换手/交易</th><th>成本拖累</th><th>操作</th></tr></thead><tbody>
${ranked.map((r,i)=>`<tr class="bt-compare-row" data-rank-index="${i}" onclick="previewCompareStrategyByRank(${i})" style="cursor:pointer;"><td>${i+1}</td><td>${esc(r.strategy||'-')}<div class="mini">${esc(r.factor_family||'-')}</div></td><td>${esc(r.timeframe||'-')}</td><td>${esc(r.execution_mode||'-')}</td><td>${esc(r.live_verdict||'-')}</td><td class="${Number(r.total_return||0)>=0?'positive':'negative'}">${btPct(r.total_return)}</td><td>${btNum(r.sharpe_ratio)}</td><td>${btPct(r.max_drawdown)}</td><td>${btMetricCell(r.total_trades,'int')}</td><td>${btPct(r.cost_drag_return_pct)}</td><td><div class="inline-actions" style="gap:6px;"><button type="button" class="btn btn-primary btn-sm" onclick="event.stopPropagation();previewCompareStrategyByRank(${i})">详情</button><button type="button" class="btn btn-primary btn-sm" onclick="event.stopPropagation();registerCompareStrategyByRank(${i})">注册</button></div></td></tr>`).join('')||'<tr><td colspan="11">无成功结果</td></tr>'}
</tbody></table></div>
<div id="backtest-extra-chart" class="backtest-chart"></div>
${errRows.length?`<div class="section-title">失败模板</div><div class="backtest-table-wrap"><table class="data-table"><thead><tr><th>模板</th><th>错误</th></tr></thead><tbody>${errRows.map(r=>`<tr><td>${esc(r.strategy||'-')}</td><td>${esc(r.error||'')}</td></tr>`).join('')}</tbody></table></div>`:''}
${renderBacktestRawBlock(data,'查看原始批量因子结果(JSON)')}`;
renderBacktestCompareChart(ranked.slice(0,12));
const local=document.getElementById('factor-batch-output');
if(local){
  const topRows=ranked.slice(0,8).map((r,i)=>`<div class="list-item"><span>${i+1}. ${esc(r.strategy||'-')}</span><span>${btPct(r.total_return)} / Sharpe ${btNum(r.sharpe_ratio)}</span></div>`).join('');
  local.innerHTML=`<div class="list-item"><span>批量因子对比</span><span>成功 ${ranked.length} / 总计 ${(data.results||[]).length}</span></div>${topRows||'<div class="list-item"><span>结果</span><span>暂无成功模板</span></div>'}`;
}
}
async function ensureFactorBacktestPanels(){
const templateSelect=document.getElementById('factor-template-strategy');
if(templateSelect instanceof HTMLSelectElement&&!backtestUIState.factorTemplateRows.length){
  templateSelect.innerHTML='<option value="">模板加载中...</option>';
}
const batchList=document.getElementById('factor-batch-list');
if(batchList&&!backtestUIState.factorTemplateRows.length){
  batchList.innerHTML='<div class="list-item">模板加载中...</div>';
}
await ensureStrategyCatalog();
renderFactorTemplateOptions();
applyFactorSamplePreset('factor-template',false);
applyFactorSamplePreset('factor-batch',false);
}
function setBacktestMode(mode='classic'){
const resolved=['classic','factor_template','factor_batch'].includes(String(mode))?String(mode):'classic';
backtestUIState.mode=resolved;
document.querySelectorAll('[data-backtest-mode]').forEach(btn=>btn.classList.toggle('active',String(btn.getAttribute('data-backtest-mode'))===resolved));
['classic','factor_template','factor_batch'].forEach(name=>{
  const el=document.getElementById(`backtest-mode-${name.replace('_','-')}`);
  if(el)el.hidden=name!==resolved;
});
const note=document.getElementById('backtest-mode-note');
if(note)note.textContent=BACKTEST_MODE_NOTES[resolved]||BACKTEST_MODE_NOTES.classic;
if(resolved!=='classic')ensureFactorBacktestPanels().catch(e=>notify(`因子模板加载失败: ${e.message}`,true));
}
function bindBacktestModeControls(){
if(backtestUIState._modeBound)return;
backtestUIState._modeBound=true;
document.querySelectorAll('[data-backtest-mode]').forEach(btn=>btn.addEventListener('click',()=>setBacktestMode(btn.getAttribute('data-backtest-mode')||'classic')));
setBacktestMode(backtestUIState.mode||'classic');
}
function bindFactorBacktestControls(){
if(backtestUIState._factorControlsBound)return;
backtestUIState._factorControlsBound=true;
const templateSel=document.getElementById('factor-template-strategy');
if(templateSel)templateSel.addEventListener('change',()=>{const row=getFactorTemplateRow(templateSel.value);const rowUniverse=factorTemplateUniverse(row);const defaultUniverse=rowUniverse.length?rowUniverse.slice(0,FACTOR_BACKTEST_DEFAULT_UNIVERSE_LIMIT):RESEARCH_DEFAULT_SYMBOLS.slice(0,FACTOR_BACKTEST_DEFAULT_UNIVERSE_LIMIT);renderFactorTemplateSpec(row);syncFactorUniverseSelect('factor-template-universe',[...rowUniverse,...RESEARCH_DEFAULT_SYMBOLS],defaultUniverse);});
['factor-template-sample-preset','factor-batch-sample-preset'].forEach(id=>{const el=document.getElementById(id);if(el)el.addEventListener('change',()=>applyFactorSamplePreset(id.replace('-sample-preset',''),true));});
['factor-batch-search','factor-batch-verdict-filter','factor-batch-timeframe-filter'].forEach(id=>{const el=document.getElementById(id);if(el)el.addEventListener(id==='factor-batch-search'?'input':'change',renderFactorBatchList);});
const runTemplate=document.getElementById('btn-factor-template-run');
if(runTemplate)runTemplate.onclick=()=>runFactorTemplateBacktest().catch(e=>{renderBacktestExtraError(e);notify(`因子模板回测失败: ${e.message}`,true);});
const addBatch=document.getElementById('btn-factor-template-add-batch');
if(addBatch)addBatch.onclick=()=>{const row=getFactorTemplateRow(document.getElementById('factor-template-strategy')?.value||'');if(row){backtestUIState.factorBatchSelection.add(row.name);setBacktestMode('factor_batch');renderFactorBatchList();notify(`已加入批量因子：${row.name}`);}};
const register=document.getElementById('btn-factor-template-register');
if(register)register.onclick=async()=>{try{const row=getFactorTemplateRow(document.getElementById('factor-template-strategy')?.value||'');if(!row)throw new Error('请选择因子模板');const params=buildFactorTemplateParams(row,'factor-template');const universe=Array.isArray(params.universe_symbols)?params.universe_symbols:[];await registerStrategyInstanceFromBacktestSpec({strategy_type:row.name,symbol:universe[0]||'BTC/USDT',symbols:universe,timeframe:factorTemplateTimeframe(row),params,exchange:'binance'});}catch(e){notify(`注册因子模板失败: ${e.message}`,true);}};
const selectAll=document.getElementById('btn-factor-batch-select-all');
if(selectAll)selectAll.onclick=()=>{getFactorTemplateRows().forEach(row=>backtestUIState.factorBatchSelection.add(row.name));renderFactorBatchList();};
const selectNone=document.getElementById('btn-factor-batch-select-none');
if(selectNone)selectNone.onclick=()=>{backtestUIState.factorBatchSelectionInitialized=true;backtestUIState.factorBatchSelection.clear();renderFactorBatchList();};
const refresh=document.getElementById('btn-factor-batch-refresh');
if(refresh)refresh.onclick=()=>ensureFactorBacktestPanels().then(()=>notify('因子模板已刷新')).catch(e=>notify(`刷新失败: ${e.message}`,true));
const runBatch=document.getElementById('btn-factor-batch-run');
if(runBatch)runBatch.onclick=()=>runFactorBatchBacktest().catch(e=>{renderBacktestExtraError(e);notify(`批量因子失败: ${e.message}`,true);});
}

function setBacktestCustomParams(params=null, note=''){
const box=document.getElementById('backtest-custom-params');
const hint=document.getElementById('backtest-custom-params-hint');
const panel=document.getElementById('backtest-custom-params-panel');
const hasParams=!!(params&&typeof params==='object'&&!Array.isArray(params)&&Object.keys(params).length);
if(box)box.value=hasParams?JSON.stringify(params,null,2):'';
if(hint)hint.textContent=note||BACKTEST_CUSTOM_PARAMS_HINT;
if(panel&&'open' in panel)panel.open=hasParams;
}

async function openBacktestWithSpec(spec={}){
const strategy=String(spec?.strategy_type||spec?.strategy||'').trim();
if(!strategy)throw new Error('缺少回测策略类型');
const row=(strategyCatalogMap()||{})[strategy]||null;
if(row&&!row.backtest_supported){
  throw new Error(String(row.backtest_reason||`${strategy} 当前不支持回测`));
}
activateTab('backtest');
await ensureTabLoaded('backtest',{force:true});
setBacktestMode('classic');
await loadBacktestSymbolOptions(String(spec?.exchange||'binance').trim().toLowerCase()||'binance');
await ensureBacktestStrategySelect();
ensureBacktestExitTemplateSelect();
const strategyEl=document.getElementById('backtest-strategy');
if(strategyEl){
  strategyEl.value=strategy;
  syncBacktestStrategyMeta(strategy);
}
if(isBacktestMlStrategy(strategy)){
  await ensureBacktestMlModelOptions();
  const modelSelect=document.getElementById('backtest-ml-model');
  const requestedModelId=String(spec?.params?.model_id||spec?.model_id||'').trim();
  const requestedModelPath=String(spec?.params?.model_path||spec?.model_path||'').trim();
  if(modelSelect instanceof HTMLSelectElement){
    let selectedValue=requestedModelId;
    if(!selectedValue&&requestedModelPath){
      const matched=(mlWorkflowState.models||[]).find(model=>resolveMlModelPath(model)===requestedModelPath);
      selectedValue=String(matched?.model_id||'').trim();
    }
    if(selectedValue&&[...modelSelect.options].some(opt=>String(opt.value||'').trim()===selectedValue)){
      modelSelect.value=selectedValue;
    }
    applyBacktestMlModelSelection();
  }
}
const symbol=String(spec?.symbol||(Array.isArray(spec?.symbols)?spec.symbols[0]:'')||'').trim();
if(symbol){
  ensureSelectOption('backtest-symbol', symbol);
  setSelectValues('backtest-symbol',[symbol],symbol);
}
const pairSymbol=String(spec?.pair_symbol||spec?.params?.pair_symbol||(Array.isArray(spec?.symbols)?spec.symbols[1]:'')||'').trim();
if(pairSymbol){
  ensureSelectOption('backtest-pair-symbol', pairSymbol);
  setSelectValues('backtest-pair-symbol',[pairSymbol],pairSymbol);
}
renderBacktestSymbolMode(strategy);
const tf=String(spec?.timeframe||'').trim();
if(tf){
  const tfEl=document.getElementById('backtest-timeframe');
  if(tfEl instanceof HTMLSelectElement&&[...tfEl.options].some(opt=>String(opt.value||'').trim()===tf))tfEl.value=tf;
}
const capital=Number(spec?.initial_capital);
if(Number.isFinite(capital)&&capital>0){
  const capitalEl=document.getElementById('backtest-capital');
  if(capitalEl)capitalEl.value=String(capital);
}
const sd=String(spec?.start_date||'').trim();
const ed=String(spec?.end_date||'').trim();
const sdEl=document.getElementById('backtest-start-date');
const edEl=document.getElementById('backtest-end-date');
if(sdEl)sdEl.value=TS_TZ_SUFFIX_RE.test(sd)?toDatetimeLocalValue(sd):sd;
if(edEl)edEl.value=TS_TZ_SUFFIX_RE.test(ed)?toDatetimeLocalValue(ed):ed;
const exitTemplateEl=document.getElementById('backtest-exit-template');
const requestedExitTemplate=String(spec?.exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE).trim();
if(exitTemplateEl instanceof HTMLSelectElement&&[...exitTemplateEl.options].some(opt=>String(opt.value||'').trim()===requestedExitTemplate)){
  exitTemplateEl.value=requestedExitTemplate;
}
const protectionEnabled=spec?.use_stop_take!==undefined?!!spec.use_stop_take:(spec?.stop_loss_pct!=null||spec?.take_profit_pct!=null);
const protectEl=document.getElementById('backtest-use-stop-take');
if(protectEl){
  protectEl.checked=protectionEnabled;
  protectEl.dispatchEvent(new Event('change'));
}
if(spec?.stop_loss_pct!=null){
  const stopEl=document.getElementById('backtest-stop-loss-pct');
  if(stopEl)stopEl.value=String(spec.stop_loss_pct);
}
if(spec?.take_profit_pct!=null){
  const takeEl=document.getElementById('backtest-take-profit-pct');
  if(takeEl)takeEl.value=String(spec.take_profit_pct);
}
const customParams=(spec?.params&&typeof spec.params==='object'&&!Array.isArray(spec.params))?spec.params:null;
setBacktestCustomParams(customParams, customParams&&Object.keys(customParams).length
  ? `已从套利页回填 ${strategyTypeShortName(strategy)} 的完整参数。运行回测与参数优化会读取这里的 JSON；多策略对比不会读取这里的自由 JSON，只读取策略集合与专用批量参数。`
  : '');
notify(`已切换到回测：${strategyTypeShortName(strategy)}`);
return true;
}

function notify(msg,err=false){const n=document.getElementById('notification');if(!n)return;n.textContent=msg;n.className=`notification show ${err?'error':''}`;setTimeout(()=>n.classList.remove('show'),3000);}
function isVisibleEl(el){
if(!el||!(el instanceof HTMLElement))return false;
const cs=getComputedStyle(el);
if(cs.display==='none'||cs.visibility==='hidden')return false;
if(el.offsetParent===null&&cs.position!=='fixed')return false;
return el.clientWidth>0&&el.clientHeight>0;
}
function getLocalJson(key, fallback){try{const raw=localStorage.getItem(key);if(!raw)return fallback;const v=JSON.parse(raw);return v??fallback;}catch{return fallback;}}
function setLocalJson(key, value){try{localStorage.setItem(key, JSON.stringify(value));return true;}catch{return false;}}
function strategyTypeShortName(v){
const s=String(v||'').replace(/Strategy$/,'');
const map={BollingerBands:'布林带',BollingerSqueeze:'布林挤压',BollingerMeanReversion:'布林回归',MeanReversion:'均值回归',TrendFollowing:'趋势跟随',DonchianBreakout:'唐奇安突破',WhaleActivity:'巨鲸',MarketSentiment:'市场情绪',SocialSentiment:'社媒情绪',FundFlow:'资金流',VWAPReversion:'VWAP回归',MACDHistogram:'MACD柱',MACD:'MACD',EMA:'EMA',MA:'MA',RSIDivergence:'RSI背离',RSI:'RSI',Stochastic:'随机指标',ADXTrend:'ADX趋势',Momentum:'动量',PairsTrading:'配对交易',CEXArbitrage:'CEX套利',TriangularArbitrage:'三角套利',DEXArbitrage:'DEX套利',FlashLoanArbitrage:'闪电贷套利',FamaFactorArbitrage:'Fama因子套利',MultiFactorHF:'多因子高频',MeanReversionHalfLife:'半衰期回归',HurstExponent:'Hurst指数',VaRBreakout:'VaR突破',MaxDrawdown:'最大回撤',SortinoRatio:'Sortino比率',OrderFlowImbalance:'订单流失衡',TradeIntensity:'成交强度',ParkinsonVol:'波动率回归',UlcerIndex:'风险指数'};
return map[s]||s;
}
function strategyInstanceSuffix(name){
const txt=String(name||'');
const m=txt.match(/(?:_|-)(\d{4,})$/);
return m?m[1].slice(-4):txt.slice(-4);
}
function shortInstanceId(name){
const txt=String(name||'');
if(!txt)return'-';
const parts=txt.split('_').filter(Boolean);
const tail=parts.slice(-2).join('_')||txt.slice(-12);
return tail.length>18?tail.slice(-18):tail;
}
function fmtQtyPreview(value){
  const num=Number(value||0);
  if(!Number.isFinite(num))return '--';
  if(num===0)return '0';
  if(Math.abs(num)>=1)return num.toFixed(4).replace(/\.?0+$/,'');
  return num.toFixed(8).replace(/\.?0+$/,'');
}
function buildStrategyShortDisplayLabel(s, typeIndex=1, typeCount=1){
const stype=String(s?.strategy_type||s?.name||'');
const shortType=strategyTypeShortName(stype);
const tf=String(s?.timeframe||'-');
const syms=Array.isArray(s?.symbols)?s.symbols:[];
const symTxt=syms.length?String(syms[0]||'').replace('/USDT','').replace('/USD',''): '全部';
const multiSym=syms.length>1?`+${syms.length-1}`:'';
const instanceTag=typeCount>1?`#${typeIndex}`:`#${strategyInstanceSuffix(s?.name)}`;
return `${shortType}${instanceTag} · ${tf} · ${symTxt}${multiSym}`;
}
function normalizeStrategyOwnership(strategy){
const own=(strategy&&typeof strategy.ownership==='object'&&strategy.ownership)?strategy.ownership:{};
const source=String(own.source||'').trim().toLowerCase()||'manual';
const label=String(own.label||'').trim()||({ai_research:'AI研究',ai_autonomous_agent:'AI自治代理',backtest_import:'回测导入',manual:'手动注册'}[source]||'手动注册');
const tone=String(own.badge_tone||'').trim()||({ai_research:'ai-research',ai_autonomous_agent:'ai-agent',backtest_import:'backtest',manual:'manual'}[source]||'manual');
let detail=String(own.detail||'').trim();
if(!detail){
  const parts=[];
  if(own.runtime_mode)parts.push(`模式 ${own.runtime_mode}`);
  if(own.candidate_id)parts.push(`候选 ${own.candidate_id}`);
  if(own.proposal_id)parts.push(`提案 ${own.proposal_id}`);
  if(own.search_role)parts.push(`角色 ${own.search_role}`);
  if(own.promotion_target)parts.push(`目标 ${own.promotion_target}`);
  detail=parts.join(' · ');
}
if(!detail){
  detail=({
    ai_research: own.inferred?'AI研究运行实例（自动识别）':'来自 AI 研究候选运行链路',
    ai_autonomous_agent:'由 AI 自治代理运行与执行链路托管',
    backtest_import:'由回测/批量导入生成的策略实例',
    manual:'页面手动注册或编辑生成的策略实例',
  }[source]||'页面手动注册或编辑生成的策略实例');
}
return{source,label,tone,detail,inferred:!!own.inferred};
}
function summarizeStrategyOwnershipCounts(items){
const counts={};
const order=['AI研究','AI自治代理','回测导入','手动注册'];
(Array.isArray(items)?items:[]).forEach(item=>{
  const label=normalizeStrategyOwnership(item).label;
  counts[label]=(counts[label]||0)+1;
});
return order.filter(label=>counts[label]).map(label=>`${label} ${counts[label]}`).join(' | ');
}
function getRegisteredStrategyFilters(){
return{
search:String(document.getElementById('registered-strategy-search')?.value||'').trim().toLowerCase(),
category:String(document.getElementById('registered-strategy-cat-filter')?.value||'').trim(),
state:String(document.getElementById('registered-strategy-state-filter')?.value||'').trim().toLowerCase(),
};
}
function normalizeInstanceSuffixText(v){
return String(v||'').trim().replace(/\s+/g,'_').replace(/[^a-zA-Z0-9_\-]/g,'').slice(0,24);
}
function buildStrategyInstanceName(strategyType,{prefix='inst',suffix=''}={}){
const base=String(strategyType||'Strategy').trim()||'Strategy';
const stamp=new Date().toISOString().replace(/[-:TZ.]/g,'').slice(8,14);
const rnd=Math.floor(Math.random()*1000).toString().padStart(3,'0');
const suffixTxt=normalizeInstanceSuffixText(suffix);
return `${base}_${prefix}_${stamp}_${rnd}${suffixTxt?`_${suffixTxt}`:''}`;
}
function isMlStrategyType(strategyType=''){
return String(getStrategyMeta(strategyType).family||'').trim()==='ml'||String(strategyType||'').trim()==='MLXGBoostStrategy';
}
function resolveMlModelPath(model){
return String(model?.artifact?.model_path||model?.strategy_defaults?.params?.model_path||'').trim();
}
function isUsableMlModel(model){
return !!String(model?.model_id||'').trim()&&!!resolveMlModelPath(model);
}
async function ensureMlFeatureCatalog(force=false){
const freshEnough=!force&&Array.isArray(mlWorkflowState.features)&&mlWorkflowState.features.length&&(Date.now()-Number(mlWorkflowState.featuresLoadedAt||0)<60000);
if(freshEnough)return mlWorkflowState.features;
const resp=await api('/ml/features',{timeoutMs:15000});
mlWorkflowState.features=Array.isArray(resp?.items)?resp.items:[];
mlWorkflowState.featuresLoadedAt=Date.now();
return mlWorkflowState.features;
}
async function ensureMlModelCatalog(force=false){
const freshEnough=!force&&Array.isArray(mlWorkflowState.models)&&mlWorkflowState.models.length&&(Date.now()-Number(mlWorkflowState.loadedAt||0)<30000);
if(freshEnough)return mlWorkflowState.models;
const resp=await api('/ml/models',{timeoutMs:20000});
mlWorkflowState.models=(Array.isArray(resp?.items)?resp.items:[])
  .filter(model=>isUsableMlModel(model))
  .sort((a,b)=>String(b?.updated_at||b?.created_at||'').localeCompare(String(a?.updated_at||a?.created_at||'')));
mlWorkflowState.loadedAt=Date.now();
return mlWorkflowState.models;
}
function getMlModelById(modelId=''){
const key=String(modelId||'').trim();
return (mlWorkflowState.models||[]).find(item=>String(item?.model_id||'').trim()===key)||null;
}
function mlModelLabel(model){
const symbol=String(model?.symbol||'BTC/USDT').trim()||'BTC/USDT';
const timeframe=String(model?.timeframe||'1h').trim()||'1h';
const modelId=String(model?.model_id||'').trim();
const stamp=model?.updated_at||model?.created_at||'';
return `${symbol} / ${timeframe} / ${modelId}${stamp?` / ${fmtDateTime(stamp)}`:''}`;
}
function selectedMlFeatureColumns(host=document){
return Array.from(host.querySelectorAll('input[data-ml-feature]')).filter(el=>!!el.checked).map(el=>String(el.value||'').trim()).filter(Boolean);
}
function getMlRegisterModalElements(){
return{
  modal:document.getElementById('ml-register-modal'),
  body:document.getElementById('ml-register-body'),
  title:document.getElementById('ml-register-title'),
};
}
function closeMlRegisterModal(){
const {modal,body}=getMlRegisterModalElements();
if(modal)modal.style.display='none';
if(body)body.innerHTML='加载中...';
}
function bindMlRegisterModalStatic(){
if(mlWorkflowState._modalBound)return;
mlWorkflowState._modalBound=true;
const {modal}=getMlRegisterModalElements();
const closeBtn=document.getElementById('ml-register-close');
if(closeBtn)closeBtn.onclick=()=>closeMlRegisterModal();
if(modal)modal.addEventListener('click',evt=>{if(evt.target===modal)closeMlRegisterModal();});
}
function defaultMlFeatureSelection(){
const features=Array.isArray(mlWorkflowState.features)&&mlWorkflowState.features.length?mlWorkflowState.features:[];
return features.map(item=>String(item?.name||'').trim()).filter(Boolean);
}
function renderMlModelSelectOptions(selectedId=''){
const rows=Array.isArray(mlWorkflowState.models)?mlWorkflowState.models:[];
if(!rows.length)return'<option value="">暂无已训练模型，请先点击“开始训练”</option>';
const selectedKey=String(selectedId||rows[0]?.model_id||'').trim();
return rows.map(model=>{
  const modelId=String(model?.model_id||'').trim();
  return `<option value="${esc(modelId)}" ${modelId===selectedKey?'selected':''}>${esc(mlModelLabel(model))}${mlModelGatePassed(model)===false?' [未过门禁]':''}</option>`;
}).join('');
}
function getMlModelGate(model){
const metricsGate=model?.metrics?.quality_gate;
if(metricsGate&&typeof metricsGate==='object')return metricsGate;
const gate=model?.gate;
if(gate&&typeof gate==='object')return gate;
return null;
}
function mlModelGatePassed(model){
const gate=getMlModelGate(model);
if(!gate||gate.passed===undefined||gate.passed===null)return null;
return !!gate.passed;
}
function mlModelGateBadge(model){
const passed=mlModelGatePassed(model);
if(passed===false)return{label:'未过门禁',tone:'warn'};
if(passed===true)return{label:'通过门禁',tone:'good'};
return{label:'未评估',tone:'info'};
}
function mlModelStatusSummary(model){
const metrics=model?.metrics||{};
const auc=Number(metrics?.auc);
const featureCount=Array.isArray(model?.feature_columns)?model.feature_columns.length:0;
const threshold=Number(metrics?.prediction_threshold||0.55);
return{
  aucText:Number.isFinite(auc)?auc.toFixed(4):'--',
  featureCount,
  thresholdText:threshold.toFixed(2),
};
}
function renderMlModelActionList(selectedId=''){
const rows=Array.isArray(mlWorkflowState.models)?mlWorkflowState.models:[];
if(!rows.length)return'<div class="ml-model-empty">当前还没有训练好的模型，先在左侧跑一轮训练即可。</div>';
const selectedKey=String(selectedId||rows[0]?.model_id||'').trim();
return rows.map(model=>{
  const modelId=String(model?.model_id||'').trim();
  const selected=modelId===selectedKey;
  const badge=mlModelGateBadge(model);
  const summary=mlModelStatusSummary(model);
  const reasons=Array.isArray(getMlModelGate(model)?.reasons)?getMlModelGate(model).reasons.filter(Boolean):[];
  return `
    <article class="ml-model-item ${selected?'is-selected':''}" data-ml-model-row="${esc(modelId)}">
      <div class="ml-model-item-main">
        <div class="ml-model-item-top">
          <button type="button" class="ml-model-pick-btn" data-ml-model-pick="${esc(modelId)}">${selected?'当前选择':'选用模型'}</button>
          <span class="ml-model-gate-badge is-${esc(badge.tone)}">${esc(badge.label)}</span>
        </div>
        <div class="ml-model-item-title">${esc(String(model?.symbol||'BTC/USDT'))} / ${esc(String(model?.timeframe||'1h'))}</div>
        <div class="ml-model-item-id">${esc(modelId)}</div>
        <div class="ml-model-item-chips">
          <span class="ml-model-chip">AUC ${esc(summary.aucText)}</span>
          <span class="ml-model-chip">特征 ${esc(summary.featureCount)}</span>
          <span class="ml-model-chip">阈值 ${esc(summary.thresholdText)}</span>
        </div>
        <div class="ml-model-item-meta">${esc(fmtDateTime(model?.updated_at||model?.created_at||''))}</div>
        ${reasons.length?`<div class="ml-model-item-note">门禁原因：${esc(reasons.join('；'))}</div>`:''}
      </div>
      <button type="button" class="btn btn-danger btn-sm ml-model-delete-btn" data-ml-model-delete="${esc(modelId)}">删除</button>
    </article>
  `;
}).join('');
}
function syncMlModelActionSelection(host=document){
const selectedId=String(host.querySelector('#ml-model-select')?.value||'').trim();
const listEl=host.querySelector('#ml-model-action-list');
if(listEl)listEl.innerHTML=renderMlModelActionList(selectedId);
}
function updateMlRegisterModelMeta(host=document){
const modelId=String(host.querySelector('#ml-model-select')?.value||'').trim();
const model=getMlModelById(modelId);
const metaEl=host.querySelector('#ml-model-meta');
if(!metaEl)return;
if(!model){
  metaEl.innerHTML='<div class="ml-meta-empty">当前未选择模型，请先训练或刷新模型列表。</div>';
  return;
}
const badge=mlModelGateBadge(model);
const summary=mlModelStatusSummary(model);
const reasons=Array.isArray(getMlModelGate(model)?.reasons)?getMlModelGate(model).reasons.filter(Boolean):[];
metaEl.innerHTML=`
  <div class="ml-meta-stack">
    <div class="ml-meta-row">
      <span class="ml-meta-k">模型</span>
      <span class="ml-meta-v">${esc(String(model.symbol||'BTC/USDT'))} / ${esc(String(model.timeframe||'1h'))}</span>
    </div>
    <div class="ml-meta-row">
      <span class="ml-meta-k">状态</span>
      <span class="ml-model-gate-badge is-${esc(badge.tone)}">${esc(badge.label)}</span>
    </div>
    <div class="ml-meta-grid">
      <div class="ml-meta-pill"><span>AUC</span><strong>${esc(summary.aucText)}</strong></div>
      <div class="ml-meta-pill"><span>特征</span><strong>${esc(summary.featureCount)}</strong></div>
      <div class="ml-meta-pill"><span>阈值</span><strong>${esc(summary.thresholdText)}</strong></div>
      <div class="ml-meta-pill"><span>时间</span><strong>${esc(fmtDateTime(model?.updated_at||model?.created_at||''))}</strong></div>
    </div>
    ${reasons.length?`<div class="ml-meta-note">门禁原因：${esc(reasons.join('；'))}</div>`:''}
  </div>
`;
}
function updateMlRegisterDraftMeta(host=document){
const previewEl=host.querySelector('#ml-register-preview');
if(!previewEl)return;
const draft=collectMlRegisterDraft(host);
const instanceName=buildStrategyInstanceName('MLXGBoostStrategy',{prefix:'ml',suffix:draft.suffix||symbolBaseAsset(draft.symbol).toLowerCase()});
const gateBadge=mlModelGateBadge(draft.model);
previewEl.textContent=[
  `实例预览: ${instanceName}`,
  `训练: ${draft.symbol} / ${draft.timeframe} / ${draft.trainingWindowDays} 天 / ${draft.trainParameters.feature_columns.length} 个特征`,
  `运行: 阈值 ${Number(draft.strategyParams.threshold||0.55).toFixed(2)} / 止损 ${(Number(draft.strategyParams.stop_loss_pct||0)*100).toFixed(2)}% / 止盈 ${(Number(draft.strategyParams.take_profit_pct||0)*100).toFixed(2)}% / 资金占比 ${Number(draft.allocation||0).toFixed(2)}`,
  `模型: ${draft.modelId||'尚未选择，训练完成后可直接注册'}${draft.model?` / ${gateBadge.label}`:''}`,
  `说明: 训练好的模型会作为“模型资产”复用，策略实例只引用模型与运行参数。`,
].join('\n');
}
async function refreshMlRegisterModelSelect(host=document, preferredModelId=''){
await ensureMlModelCatalog(true);
const selectEl=host.querySelector('#ml-model-select');
if(selectEl){
  selectEl.innerHTML=renderMlModelSelectOptions(preferredModelId);
  const nextValue=String(preferredModelId||selectEl.value||selectEl.options[0]?.value||'').trim();
  if(nextValue)selectEl.value=nextValue;
}
syncMlModelActionSelection(host);
updateMlRegisterModelMeta(host);
updateMlRegisterDraftMeta(host);
}
async function deleteMlModelFromModal(modelId,host=document){
const id=String(modelId||'').trim();
const model=getMlModelById(id);
if(!id||!model)throw new Error('模型不存在或已被删除');
if(!confirm(`确认删除模型？\n${mlModelLabel(model)}\n\n这会删除本地模型工件与参数文件。`))return false;
const deleteBtn=[...host.querySelectorAll('[data-ml-model-delete]')].find(el=>String(el.getAttribute('data-ml-model-delete')||'').trim()===id);
const previousText=String(deleteBtn?.textContent||'删除');
try{
  if(deleteBtn){deleteBtn.disabled=true;deleteBtn.textContent='删除中...';}
  await api(`/ml/models/${encodeURIComponent(id)}`,{method:'DELETE',timeoutMs:30000});
  if(String(mlWorkflowState.lastTrainResult?.result?.model_id||mlWorkflowState.lastTrainResult?.model_id||'').trim()===id){
    mlWorkflowState.lastTrainResult=null;
  }
  const currentSelected=String(host.querySelector('#ml-model-select')?.value||'').trim();
  const nextPreferred=currentSelected===id?'':currentSelected;
  await refreshMlRegisterModelSelect(host,nextPreferred);
  try{await ensureBacktestMlModelOptions(true);}catch(err){console.warn('sync backtest ml models failed',err?.message||err);}
  notify(`已删除模型: ${id}`);
  return true;
}finally{
  if(deleteBtn){deleteBtn.disabled=false;deleteBtn.textContent=previousText;}
}
}
function bindMlModelActionList(host=document){
const actionList=host.querySelector('#ml-model-action-list');
if(!actionList||actionList.dataset.bound==='1')return;
actionList.dataset.bound='1';
actionList.addEventListener('click',async evt=>{
  const pickBtn=evt.target?.closest?.('[data-ml-model-pick]');
  if(pickBtn){
    const modelId=String(pickBtn.getAttribute('data-ml-model-pick')||'').trim();
    const selectEl=host.querySelector('#ml-model-select');
    if(selectEl)selectEl.value=modelId;
    syncMlModelActionSelection(host);
    updateMlRegisterModelMeta(host);
    updateMlRegisterDraftMeta(host);
    return;
  }
  const deleteBtn=evt.target?.closest?.('[data-ml-model-delete]');
  if(deleteBtn){
    try{
      await deleteMlModelFromModal(String(deleteBtn.getAttribute('data-ml-model-delete')||'').trim(),host);
    }catch(err){
      notify(`删除模型失败: ${err.message}`,true);
    }
  }
 });
}
function collectMlRegisterDraft(host=document){
const symbol=String(host.querySelector('#ml-train-symbol')?.value||'BTC/USDT').trim()||'BTC/USDT';
const timeframe=String(host.querySelector('#ml-train-timeframe')?.value||'1h').trim()||'1h';
const exchange=String(host.querySelector('#ml-train-exchange')?.value||'binance').trim()||'binance';
const modelId=String(host.querySelector('#ml-model-select')?.value||'').trim();
const model=getMlModelById(modelId);
const features=selectedMlFeatureColumns(host);
const trainingWindowDays=Math.max(30,Math.min(3650,parseInt(host.querySelector('#ml-train-days')?.value||'365',10)||365));
const params={
  threshold:Math.max(0.5,Math.min(0.99,Number(host.querySelector('#ml-threshold')?.value||'0.55')||0.55)),
  stop_loss_pct:Math.max(0,Math.min(1,Number(host.querySelector('#ml-stop-loss')?.value||'0.025')||0.025)),
  take_profit_pct:Math.max(0,Math.min(1,Number(host.querySelector('#ml-take-profit')?.value||'0.06')||0.06)),
};
const trainParameters={
  exchange,
  forward_bars:Math.max(1,Math.min(96,parseInt(host.querySelector('#ml-forward-bars')?.value||'4',10)||4)),
  test_size:Math.max(0.05,Math.min(0.4,Number(host.querySelector('#ml-test-size')?.value||'0.2')||0.2)),
  n_estimators:Math.max(50,Math.min(2000,parseInt(host.querySelector('#ml-n-estimators')?.value||'300',10)||300)),
  max_depth:Math.max(2,Math.min(12,parseInt(host.querySelector('#ml-max-depth')?.value||'5',10)||5)),
  learning_rate:Math.max(0.001,Math.min(1,Number(host.querySelector('#ml-learning-rate')?.value||'0.05')||0.05)),
  prediction_threshold:params.threshold,
  min_rows:Math.max(120,Math.min(50000,parseInt(host.querySelector('#ml-min-rows')?.value||'120',10)||120)),
  feature_columns:features,
};
return{
  symbol,
  timeframe,
  exchange,
  model,
  modelId,
  trainingWindowDays,
  trainParameters,
  strategyParams:{
    ...params,
    exchange,
    model_path:resolveMlModelPath(model),
  },
  allocation:Math.max(0,Math.min(1,Number(host.querySelector('#ml-register-allocation')?.value||DEFAULT_STRATEGY_ALLOCATION)||DEFAULT_STRATEGY_ALLOCATION)),
  suffix:normalizeInstanceSuffixText(host.querySelector('#ml-register-suffix')?.value||''),
};
}
async function trainMlModelFromModal(host=document){
const draft=collectMlRegisterDraft(host);
if(draft.trainParameters.feature_columns.length<2){
  throw new Error('至少选择 2 个训练特征');
}
const outputEl=host.querySelector('#ml-train-output');
if(outputEl)outputEl.textContent='正在训练 ML 模型，请稍候...';
const payload={
  model_name:`ml_${draft.symbol.replace(/[^A-Z0-9]/gi,'_').toLowerCase()}_${draft.timeframe}`,
  symbols:[draft.symbol],
  timeframes:[draft.timeframe],
  training_window_days:draft.trainingWindowDays,
  background:false,
  factorize:false,
  parameters:draft.trainParameters,
  metadata:{
    source:'strategy_register_modal',
    feature_columns:draft.trainParameters.feature_columns,
  },
};
const result=await api('/ml/jobs/train',{method:'POST',timeoutMs:180000,body:JSON.stringify(payload)});
mlWorkflowState.lastTrainResult=result;
if(outputEl){
  outputEl.textContent=renderMlTrainResultText(result,draft);
}
const resolvedModelId=resolveMlTrainResultModelId(result);
await refreshMlRegisterModelSelect(host, String(result?.status||'').trim()==='completed'?resolvedModelId:'');
return result;
}
function resolveMlTrainResultModelId(result){
return String(result?.model_id||result?.result?.model_id||result?.result?.model?.model_id||result?.model?.model_id||'').trim();
}
function resolveMlTrainResultMetrics(result){
return result?.result?.metrics||result?.metrics||result?.result?.model?.metrics||result?.model?.metrics||{};
}
function resolveMlTrainResultFeatureCount(result,fallbackCount=0){
const featureColumns=result?.result?.model?.feature_columns||result?.feature_columns||result?.result?.feature_columns||result?.model?.feature_columns;
return Array.isArray(featureColumns)?featureColumns.length:Number(fallbackCount||0);
}
function renderMlTrainResultText(result,draft){
const status=String(result?.status||'').trim();
const modelId=resolveMlTrainResultModelId(result)||'-';
const metrics=resolveMlTrainResultMetrics(result);
const gate=result?.result?.gate||result?.gate||result?.result?.model?.gate||result?.model?.gate||{};
const aucText=Number.isFinite(Number(metrics?.auc))?Number(metrics.auc).toFixed(4):'--';
const featureCount=resolveMlTrainResultFeatureCount(result,draft?.trainParameters?.feature_columns?.length||0);
if(status==='completed'&&gate?.passed!==false){
  return[`训练完成`,`model_id: ${modelId}`,`AUC: ${aucText}`,`特征数: ${featureCount}`].join('\n');
}
if(status==='completed'&&gate?.passed===false){
  const reasons=Array.isArray(gate?.reasons)?gate.reasons.filter(Boolean):[];
  const lines=['训练完成，但未通过质量门禁',`model_id: ${modelId}`,`AUC: ${aucText}`,`特征数: ${featureCount}`];
  if(reasons.length)lines.push(`原因: ${reasons.join('；')}`);
  lines.push('说明: 模型工件已保留，可继续回测、对比或手动决定是否注册。');
  return lines.join('\n');
}
const reasons=Array.isArray(gate?.reasons)?gate.reasons.filter(Boolean):[];
const lines=['训练未通过',`状态: ${status||'failed'}`,`model_id: ${modelId}`,`AUC: ${aucText}`,`特征数: ${featureCount}`];
if(reasons.length)lines.push(`原因: ${reasons.join('；')}`);
if(result?.error)lines.push(`详情: ${String(result.error)}`);
return lines.join('\n');
}
function bindMlNumericInputs(host=document){
const numericConfigs={
  'ml-train-days':{min:30,max:3650,step:1,decimals:0},
  'ml-forward-bars':{min:1,max:96,step:1,decimals:0},
  'ml-test-size':{min:0.05,max:0.4,step:0.01,decimals:2},
  'ml-n-estimators':{min:50,max:2000,step:10,decimals:0},
  'ml-max-depth':{min:2,max:12,step:1,decimals:0},
  'ml-learning-rate':{min:0.001,max:1,step:0.001,decimals:3},
  'ml-min-rows':{min:120,max:50000,step:10,decimals:0},
  'ml-threshold':{min:0.5,max:0.99,step:0.01,decimals:2},
  'ml-stop-loss':{min:0,max:1,step:0.001,decimals:3},
  'ml-take-profit':{min:0,max:1,step:0.001,decimals:3},
  'ml-register-allocation':{min:0,max:1,step:0.01,decimals:2},
  };
Object.entries(numericConfigs).forEach(([id,config])=>{
  const input=host.querySelector(`#${id}`);
  if(!(input instanceof HTMLInputElement)||input.dataset.mlNumericBound==='1')return;
  input.dataset.mlNumericBound='1';
  const applyNormalizedValue=()=>{
    const raw=String(input.value||'').trim();
    if(!raw)return;
    let value=Number(raw);
    if(!Number.isFinite(value))return;
    value=Math.max(config.min,Math.min(config.max,value));
    if(config.decimals===0){
      input.value=String(Math.round(value));
      return;
    }
    input.value=value.toFixed(config.decimals).replace(/0+$/,'').replace(/\.$/,'');
  };
  input.addEventListener('focus',()=>{try{input.select();}catch{}});
  input.addEventListener('blur',applyNormalizedValue);
  input.addEventListener('change',applyNormalizedValue);
});
}
async function registerMlStrategyFromModal(host=document){
const draft=collectMlRegisterDraft(host);
let model=draft.model;
if(!model&&mlWorkflowState.lastTrainResult){
  await refreshMlRegisterModelSelect(host, String(mlWorkflowState.lastTrainResult?.model_id||'').trim());
  model=getMlModelById(String(host.querySelector('#ml-model-select')?.value||'').trim());
}
if(!model)throw new Error('请先选择一个已训练模型，或先完成训练');
const modelPath=resolveMlModelPath(model);
if(!modelPath)throw new Error('所选模型缺少 model_path');
const strategyName=buildStrategyInstanceName('MLXGBoostStrategy',{prefix:'ml',suffix:draft.suffix||symbolBaseAsset(model.symbol||draft.symbol).toLowerCase()});
await api('/strategies/register',{
  method:'POST',
  body:JSON.stringify({
    name:strategyName,
    strategy_type:'MLXGBoostStrategy',
    params:{
      ...draft.strategyParams,
      model_path:modelPath,
      model_id:String(model.model_id||'').trim(),
      feature_columns:Array.isArray(model.feature_columns)?model.feature_columns:[],
    },
    symbols:[String(model.symbol||draft.symbol||'BTC/USDT').trim()||'BTC/USDT'],
    timeframe:String(model.timeframe||draft.timeframe||'1h').trim()||'1h',
    exchange:String(model.exchange||draft.exchange||'binance').trim()||'binance',
    allocation:draft.allocation,
    metadata:{
      source:'manual_ml_register',
      model_id:String(model.model_id||'').trim(),
      training_window:model.training_window||{},
    },
  }),
});
notify(`ML 策略注册成功: ${strategyName}`);
closeMlRegisterModal();
await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);
activateTab('strategies');
setTimeout(()=>openEditor(strategyName).catch(()=>{}),80);
}
async function showMlRegisterModal(strategyType='MLXGBoostStrategy'){
bindMlRegisterModalStatic();
const {modal,body,title}=getMlRegisterModalElements();
if(!modal||!body)return;
if(title)title.textContent=`${strategyType} 训练与注册`;
modal.style.display='flex';
body.className='ml-register-modal-body';
body.innerHTML='<div class="list-item">正在加载 ML 模型目录与训练参数...</div>';
await Promise.all([ensureMlModelCatalog(),ensureMlFeatureCatalog()]);
const features=defaultMlFeatureSelection();
body.innerHTML=`
  <section class="ml-modal-hero">
    <div>
      <div class="ml-modal-kicker">ML Workspace</div>
      <h4>训练模型、管理模型资产、再按结果注册策略</h4>
      <p>左边专注训练配置，右边管理已训练模型。门禁不过不会再把整次训练视为失败，你可以继续回测、比较或删除。</p>
    </div>
    <div class="ml-modal-hero-chips">
      <span class="ml-model-chip">模型数 ${esc((mlWorkflowState.models||[]).length)}</span>
      <span class="ml-model-chip">特征库 ${esc((mlWorkflowState.features||[]).length)}</span>
      <span class="ml-model-chip">策略类型 ${esc(strategyType)}</span>
    </div>
  </section>
  <div class="ml-modal-grid">
    <section class="ml-modal-panel">
      <div class="ml-panel-head">
        <div>
          <div class="ml-panel-title">训练配置</div>
          <div class="ml-panel-desc">选择币种、周期、样本窗口与特征组合，直接生成新的模型工件。</div>
        </div>
      </div>
      <div class="form-row">
        <div class="form-group">
          <label>训练币种</label>
          <select id="ml-train-symbol">${RESEARCH_DEFAULT_SYMBOLS.map(sym=>`<option value="${esc(sym)}">${esc(sym)}</option>`).join('')}</select>
        </div>
        <div class="form-group">
          <label>训练周期</label>
          <select id="ml-train-timeframe"><option value="15m">15m</option><option value="1h" selected>1h</option><option value="4h">4h</option><option value="1d">1d</option></select>
        </div>
        <div class="form-group">
          <label>交易所</label>
          <select id="ml-train-exchange"><option value="binance" selected>binance</option><option value="gate">gate</option></select>
        </div>
        <div class="form-group">
          <label>训练窗口（天）</label>
          <input id="ml-train-days" type="number" min="30" max="3650" step="1" value="365">
        </div>
      </div>
      <div class="form-row">
        <div class="form-group"><label>forward_bars</label><input id="ml-forward-bars" type="number" min="1" max="96" step="1" value="4"></div>
        <div class="form-group"><label>test_size</label><input id="ml-test-size" type="number" min="0.05" max="0.4" step="0.01" value="0.20"></div>
        <div class="form-group"><label>n_estimators</label><input id="ml-n-estimators" type="number" min="50" max="2000" step="10" value="300"></div>
        <div class="form-group"><label>max_depth</label><input id="ml-max-depth" type="number" min="2" max="12" step="1" value="5"></div>
        <div class="form-group"><label>learning_rate</label><input id="ml-learning-rate" type="number" min="0.001" max="1" step="0.001" value="0.05"></div>
        <div class="form-group"><label>min_rows</label><input id="ml-min-rows" type="number" min="120" max="50000" step="10" value="120"></div>
      </div>
      <div class="form-group">
        <label>训练特征 / 输入信号</label>
        <div class="ml-feature-grid">
          ${(mlWorkflowState.features||[]).map(item=>{
            const name=String(item?.name||'').trim();
            return `<label class="backtest-compare-item"><input type="checkbox" data-ml-feature value="${esc(name)}" ${features.includes(name)?'checked':''}><span>${esc(String(item?.label||name))}</span></label>`;
          }).join('')}
        </div>
        <div class="form-help">这些特征会真正写入训练流程，并记录到模型 manifest / metrics 中。</div>
      </div>
      <div class="inline-actions" style="margin-top:10px;">
        <button type="button" class="btn btn-primary btn-sm" id="btn-ml-train-run">开始训练</button>
        <button type="button" class="btn btn-primary btn-sm" id="btn-ml-model-refresh">刷新模型列表</button>
      </div>
      <pre id="ml-train-output" class="output-box ml-output-box">点击“开始训练”后，这里会展示训练结果摘要。</pre>
    </section>
    <section class="ml-modal-panel ml-modal-panel-side">
      <div class="ml-panel-head">
        <div>
          <div class="ml-panel-title">模型资产</div>
          <div class="ml-panel-desc">选择一个已训练模型用于注册，也可以逐个删除本地模型工件。</div>
        </div>
      </div>
      <div class="form-group">
        <label>当前选中模型</label>
        <select id="ml-model-select">${renderMlModelSelectOptions()}</select>
      </div>
      <div id="ml-model-meta" class="ml-model-meta-card">选择模型后显示其符号、周期与特征信息。</div>
      <div id="ml-model-action-list" class="ml-model-action-list">${renderMlModelActionList()}</div>
    </section>
  </div>
  <section class="ml-modal-panel ml-modal-panel-bottom">
    <div class="ml-panel-head">
      <div>
        <div class="ml-panel-title">注册参数</div>
        <div class="ml-panel-desc">模型与运行参数分离管理。下面只控制阈值、止盈止损与实例命名。</div>
      </div>
    </div>
    <div class="form-row">
      <div class="form-group"><label>信号阈值</label><input id="ml-threshold" type="number" min="0.50" max="0.99" step="0.01" value="0.55"></div>
      <div class="form-group"><label>止损</label><input id="ml-stop-loss" type="number" min="0" max="1" step="0.001" value="0.025"></div>
      <div class="form-group"><label>止盈</label><input id="ml-take-profit" type="number" min="0" max="1" step="0.001" value="0.06"></div>
      <div class="form-group"><label>资金占比</label><input id="ml-register-allocation" type="number" min="0" max="1" step="0.01" value="${DEFAULT_STRATEGY_ALLOCATION}"></div>
      <div class="form-group"><label>实例后缀</label><input id="ml-register-suffix" type="text" placeholder="例如 btc_1h_v2"></div>
    </div>
    <div class="inline-actions" style="margin-top:10px;">
      <button type="button" class="btn btn-primary" id="btn-ml-register-strategy">注册到策略池</button>
    </div>
    <pre id="ml-register-preview" class="output-box ml-output-box">实例预览加载中...</pre>
  </section>
`;
body.querySelector('#ml-model-select')?.addEventListener('change',()=>{
  syncMlModelActionSelection(body);
  updateMlRegisterModelMeta(body);
  updateMlRegisterDraftMeta(body);
});
body.querySelectorAll('input,select').forEach(el=>{
  if(String(el.id||'').startsWith('ml-'))el.addEventListener('change',()=>updateMlRegisterDraftMeta(body));
});
body.querySelector('#btn-ml-model-refresh')?.addEventListener('click',async()=>{
  try{await refreshMlRegisterModelSelect(body);}catch(err){notify(`刷新模型列表失败: ${err.message}`,true);}
});
body.querySelector('#btn-ml-train-run')?.addEventListener('click',async()=>{
  const btn=body.querySelector('#btn-ml-train-run');
  try{
    if(btn){btn.disabled=true;btn.textContent='训练中...';}
    const result=await trainMlModelFromModal(body);
    const gate=result?.result?.gate||result?.gate||{};
    if(String(result?.status||'').trim()==='completed'&&gate?.passed===false)notify('ML 训练已完成，但未通过质量门禁；模型已保留，可继续回测或删除',true);
    else if(String(result?.status||'').trim()==='completed')notify('ML 模型训练完成');
    else notify('ML 训练未完成，请检查返回结果',true);
  }catch(err){notify(`ML 训练失败: ${err.message}`,true);}
  finally{if(btn){btn.disabled=false;btn.textContent='开始训练';}}
});
body.querySelector('#btn-ml-register-strategy')?.addEventListener('click',async()=>{
  const btn=body.querySelector('#btn-ml-register-strategy');
  try{
    if(btn){btn.disabled=true;btn.textContent='注册中...';}
    await registerMlStrategyFromModal(body);
  }catch(err){notify(`ML 策略注册失败: ${err.message}`,true);}
  finally{if(btn){btn.disabled=false;btn.textContent='注册到策略池';}}
});
bindMlModelActionList(body);
bindMlNumericInputs(body);
syncMlModelActionSelection(body);
updateMlRegisterModelMeta(body);
updateMlRegisterDraftMeta(body);
}
function getBacktestRegisterOptions(){
const allocation=Math.max(0,Math.min(1,Number(document.getElementById('backtest-register-allocation')?.value||DEFAULT_STRATEGY_ALLOCATION)));
const autoStart=!!document.getElementById('backtest-register-auto-start')?.checked;
const suffix=normalizeInstanceSuffixText(document.getElementById('backtest-register-suffix')?.value||'');
return{allocation,autoStart,suffix};
}
function resizePlotlyIn(root=document){
if(typeof Plotly==='undefined'||!Plotly?.Plots?.resize)return;
const scope=(root&&root.querySelectorAll)?root:document;
scope.querySelectorAll('.js-plotly-plot').forEach(el=>{
if(!isVisibleEl(el))return;
try{Plotly.Plots.resize(el);}catch{}
});
}
function schedulePlotlyResize(root=document){
const seq=++plotlyResizeSeq;
const run=()=>{if(seq!==plotlyResizeSeq)return;resizePlotlyIn(root);};
try{requestAnimationFrame(run);}catch{setTimeout(run,0);}
setTimeout(run,80);
setTimeout(run,220);
}
function preparePlotlyHost(el){
if(!el)return;
el.style.display='block';
el.style.alignItems='';
el.style.justifyContent='';
el.style.position=el.style.position||'relative';
}
function clearPlotlyHost(el){
if(!el)return;
if(typeof Plotly!=='undefined'&&typeof Plotly.purge==='function'){
  try{Plotly.purge(el);}catch{}
}
el.replaceChildren();
}
async function api(ep,opt={}){const o=opt||{};const tmo=Math.max(1000,Number(o.timeoutMs||12000));const {timeoutMs,...rest}=o;const c=new AbortController();const timer=setTimeout(()=>c.abort(),tmo);try{const r=await fetch(`${API_BASE}${ep}`,{...rest,signal:c.signal,headers:{'Content-Type':'application/json',...(rest.headers||{})}});const ct=(r.headers.get('content-type')||'').toLowerCase();let d={};if(ct.includes('application/json')){d=await r.json();}else{const t=await r.text();d=t?{detail:t}:{};}if(r.status===401){const now=Date.now();if(!window.__uiAuthReloadAt||now-window.__uiAuthReloadAt>60000){window.__uiAuthReloadAt=now;try{notify('本地会话已过期，正在自动刷新页面重新认证…',true);}catch(_){/* notify 未就绪时静默 */}setTimeout(()=>location.reload(),800);}throw new Error('会话已过期(401)，正在自动重新认证');}if(!r.ok)throw new Error(d.detail||d.error||`接口请求失败(${r.status})`);return d;}catch(e){if(e?.name==='AbortError')throw new Error(`接口超时(${tmo}ms): ${ep}`);throw e;}finally{clearTimeout(timer);}}
function markBootFailure(err){const msg=err?.message||String(err||'未知错误');if(state.bootCompleted){console.error('runtime error:',err);notify(`运行期异常: ${msg}`,true);return;}if(state.bootFailed)return;state.bootFailed=true;console.error('bootstrap failed:',err);const st=document.getElementById('system-status'),m=document.getElementById('trading-mode'),ex=document.getElementById('exchanges-list');if(st){st.textContent='初始化失败';st.className='status-badge negative';}showTradingMode(m,null);if(ex)ex.innerHTML=`<div class=\"list-item\">页面初始化失败: ${esc(msg)}</div>`;notify(`前端初始化失败: ${msg}`,true);}
function getActiveTabName(){
return String(document.querySelector('.tab-btn.active')?.dataset?.tab||document.querySelector('.tab-content.active')?.id||'dashboard').trim()||'dashboard';
}
async function ensureDataTabInitialized(){
if(uiLoadState.dataInitialized)return;
uiLoadState.dataInitialized=true;
loadDataSymbolOptions(document.getElementById('data-exchange')?.value||'binance',['data-symbol']);
loadDataSymbolOptions(document.getElementById('download-exchange')?.value||'binance',['download-symbol']);
loadManagedDataSourceStatus().catch(err=>console.warn('loadManagedDataSourceStatus failed',err?.message||err));
  loadBacktestSymbolOptions('binance');
  loadBacktestComputeRuntime().catch(()=>{});
scheduleKlineRealtime();
setTimeout(()=>{loadDataStorageHealth(null,{skipStorage:true}).catch(err=>console.warn('loadDataStorageHealth failed',err?.message||err));},900);
setTimeout(()=>{if(document.getElementById('candlestick-chart')&&!marketDataState.bars.length){loadKlinesByForm().catch(()=>{});}},500);
}
async function loadBacktestComputeRuntime(){
  const status=document.getElementById('backtest-compute-status');
  try{
    const d=await api('/backtest/runtime',{timeoutMs:8000});
    const c=d?.compute||{};
    const gpu=Array.isArray(c.available)&&c.available.includes('gpu');
    if(status)status.textContent=gpu?`GPU 可用${c.gpu_name?` · ${c.gpu_name}`:''}，自动模式会优先使用 GPU。`:'未发现 GPU，自动模式使用 CPU。';
  }catch(err){
    if(status)status.textContent='设备检测失败，回测仍可使用 CPU。';
  }
}
function markTabBootstrap(tabName){
const tab=String(tabName||'').trim();
if(!tab)return;
tabBootstrapState.startedAt[tab]=Date.now();
}
function isTabBootstrapping(tabName,windowMs=TAB_BOOTSTRAP_GRACE_MS){
const tab=String(tabName||'').trim();
if(!tab)return false;
const startedAt=Number(tabBootstrapState.startedAt[tab]||0);
return startedAt>0&&(Date.now()-startedAt)<Math.max(0,Number(windowMs||0));
}
function refreshDashboardCore(){
return Promise.allSettled([loadSummary(),loadPositions(),loadOrders(),loadOpenOrders(),loadRisk(),loadModeInfo(),loadStrategySummary()]);
}
function refreshDashboardPrimary(){
return Promise.allSettled([loadSummary(),loadOrders(),loadOpenOrders(),loadRisk(),loadModeInfo()]);
}
function refreshTradingCore(){
return Promise.allSettled([loadSummary(),loadPositions(),loadOrders(),loadOpenOrders(),loadRisk()]);
}
function refreshTradingSecondary(){
return Promise.allSettled([loadConditionalOrders(),loadAccounts(),loadModeInfo(),loadLiveTradeReview({showLoading:false,minIntervalMs:15000})]);
}
function refreshStrategiesCore({event=false}={}){
  if(document.hidden||getActiveTabName()!=='strategies')return;
  if(event){
    // Coalesce bursts, including events that arrive while an older snapshot is still in flight.
    if(strategyBoard.eventTimer)return;
    const delay=Math.max(0,(strategyBoard.lastEventRefresh||0)+2000-Date.now());
    if(delay||strategyBoard.summaryPending){
      strategyBoard.eventTimer=setTimeout(()=>{
        strategyBoard.eventTimer=null;refreshStrategiesCore({event:true});
      },Math.max(delay,500));
      return;
    }
    strategyBoard.lastEventRefresh=Date.now();
  }
  // A heartbeat never triggers HTTP. Only trade events bypass the short summary cache.
  const tasks=[loadStrategyBoard(),loadStrategySummary({force:event,maxAgeMs:6000})];
  if(event&&_monitorCurrentName&&document.getElementById('strategy-engine-pool')?.open)tasks.push(refreshStrategyMonitor());
  return Promise.allSettled(tasks);
}
function refreshStrategiesSecondary(){
  const tasks=[loadStrategyHealth()];
  const pool=document.getElementById('strategy-engine-pool');
  if(pool?.open&&!pool.contains(document.activeElement))tasks.push(loadStrategies());
  return Promise.allSettled(tasks);
}
function replaceStuckLoading(containerId,message){
const box=document.getElementById(containerId);
if(!box)return;
const text=String(box.textContent||'').trim();
if(!text||!/(加载中|获取中|显示在这里|请稍候)/.test(text))return;
box.innerHTML=`<div class="list-item">${esc(message)}</div>`;
}
function scheduleDashboardSecondaryLoads(delayMs=DASHBOARD_SECONDARY_LOAD_DELAY_MS){
if(dashboardSecondaryTimer)clearTimeout(dashboardSecondaryTimer);
dashboardSecondaryTimer=setTimeout(()=>{
  dashboardSecondaryTimer=null;
  if(document.hidden||getActiveTabName()!=='dashboard')return;
  const group=sharedPollGroupForTab('dashboard');
  if(group&&!canRunSharedPolling(group))return;
  Promise.allSettled([loadStrategySummary(),loadPnlHeatmap(),loadNotificationCenter(),loadAuditLogs()]).catch(()=>{});
},Math.max(0,Number(delayMs||0)));
}
function scheduleDashboardSlowHints(delayMs=18000){
if(dashboardSlowHintTimer)clearTimeout(dashboardSlowHintTimer);
dashboardSlowHintTimer=setTimeout(()=>{
  dashboardSlowHintTimer=null;
  if(document.hidden||getActiveTabName()!=='dashboard')return;
  replaceStuckLoading('risk-panel','风控快照响应较慢，后台稍后重试...');
  replaceStuckLoading('exchanges-list','资产快照响应较慢，后台稍后重试...');
  replaceStuckLoading('holdings-pie','资产分布暂未返回，后台稍后重试...');
  replaceStuckLoading('dashboard-unstructured-list','新闻整理较慢，后台稍后重试...');
  replaceStuckLoading('audit-log-list','审计日志响应较慢，后台稍后重试...');
},Math.max(0,Number(delayMs||0)));
}
function scheduleTradingSecondaryLoads(delayMs=TRADING_SECONDARY_LOAD_DELAY_MS){
if(tradingSecondaryTimer)clearTimeout(tradingSecondaryTimer);
tradingSecondaryTimer=setTimeout(()=>{
  tradingSecondaryTimer=null;
  if(document.hidden||getActiveTabName()!=='trading')return;
  const group=sharedPollGroupForTab('trading');
  if(group&&!canRunSharedPolling(group))return;
  refreshTradingSecondary().catch(()=>{});
},Math.max(0,Number(delayMs||0)));
}
async function loadDashboardTabData(){
loadPositions().catch(()=>{});
await refreshDashboardPrimary();
scheduleDashboardSecondaryLoads();
scheduleDashboardSlowHints();
}
async function loadTradingTabData(){
await refreshTradingCore();
scheduleTradingSecondaryLoads();
}
function renderResearchTrackers(d){
window.ResearchTrackers?.render(d);
}
async function loadResearchTrackers(refresh=false){
try{renderResearchTrackers(await api('/ai/research-trackers?summary=true'+(refresh?'&refresh=true':''),{timeoutMs:45000}));return true;}
catch(e){window.ResearchTrackers?.setError(e.message);return false;}
}
// Ledgers settle on the scale of hours, so a two-minute-old snapshot is fresh enough for every caller.
let researchTrackersLoadedAt=0,researchTrackersFailedAt=0,researchTrackersInFlight=null;
function refreshResearchTrackersIfStale(maxAgeMs=120000){
if(researchTrackersInFlight)return researchTrackersInFlight;
const now=Date.now();
if(maxAgeMs>0&&(now-researchTrackersLoadedAt<maxAgeMs||now-researchTrackersFailedAt<10000))return Promise.resolve();
researchTrackersInFlight=loadResearchTrackers(maxAgeMs===0).then(ok=>{
  if(ok){researchTrackersLoadedAt=Date.now();researchTrackersFailedAt=0;}
  else researchTrackersFailedAt=Date.now();
}).finally(()=>{researchTrackersInFlight=null;});
return researchTrackersInFlight;
}
window.refreshResearchTrackersIfStale=refreshResearchTrackersIfStale;
async function loadStrategiesTabData(){
// Don't put the mirror board behind the strategy catalog or the exchange-backed summary.
await Promise.allSettled([loadStrategyBoard(),loadStrategies(),loadStrategySummary({maxAgeMs:6000}),loadStrategyHealth()]);
}
async function loadDataTabData(){
await ensureDataTabInitialized();
}
async function loadResearchTabData(){
  await loadResearchSymbolOptions(getResearchExchange());
  renderResearchStatusCards();
}
async function loadAiResearchTabData(){
  setTimeout(()=>{refreshAiResearchModules().catch(err=>console.warn('loadAiResearchTabData failed:',err?.message||err));},0);
}
async function loadAiAgentTabData(){
  setTimeout(()=>{refreshAiResearchModules().catch(err=>console.warn('loadAiAgentTabData failed:',err?.message||err));},0);
}
async function loadAltcoinRadarTabBridge(force=false){
  if(typeof window.__loadAltcoinRadarTabData!=='function'){
    console.warn('altcoin radar bridge unavailable');
    return;
  }
  await window.__loadAltcoinRadarTabData(force);
}
async function loadArbitrageTabData(force=false){
  if(!window.ArbitrageResearch){
    notify('套利页脚本未加载，请刷新页面',true);
    return;
  }
  const scan=(!arbitrageState.initialized||force)?scanArbitragePairsRanking():null;
  arbitrageState.initialized=true;
  await ensureStrategyCatalog(force);
  if(document.getElementById('arb-verify')?.open)renderArbitragePanel();
  await scan;
}
async function loadBacktestTabData(){
  loadDataSymbolOptions('binance',['backtest-symbol']);
  await ensureBacktestStrategySelect().catch(e=>console.error(e));
  initBacktestComparePicker(true);
  bindBacktestModeControls();
  bindFactorBacktestControls();
  ensureFactorBacktestPanels().catch(e=>console.warn('ensureFactorBacktestPanels failed:',e?.message||e));
}
async function ensureTabLoaded(tabName,{force=false}={}){
const tab=String(tabName||'').trim();
if(!tab)return;
if(!force&&uiLoadState.tabs[tab]){
  if(tab==='strategies'){
    scheduleMarks();
    if(Date.now()-(strategyBoard.received||0)>3000)return refreshStrategiesCore();
  }
  return;
}
if(uiLoadState.inFlight[tab])return uiLoadState.inFlight[tab];
const loaders={
  dashboard:loadDashboardTabData,
  trading:loadTradingTabData,
  strategies:loadStrategiesTabData,
  data:loadDataTabData,
  'ai-research':loadAiResearchTabData,
  'ai-agent':loadAiAgentTabData,
  research:loadResearchTabData,
  'altcoin-radar':()=>loadAltcoinRadarTabBridge(false),
  arbitrage:()=>loadArbitrageTabData(false),
  backtest:loadBacktestTabData,
};
const loader=loaders[tab];
if(!loader){uiLoadState.tabs[tab]=true;return;}
const task=(async()=>{
  try{
    markTabBootstrap(tab);
    await loader();
    uiLoadState.tabs[tab]=true;
  }finally{
    delete uiLoadState.inFlight[tab];
  }
})();
uiLoadState.inFlight[tab]=task;
return task;
}

function runRequestSingleFlight(key,taskFactory){
const requests=uiLoadState.requests||(uiLoadState.requests={});
if(requests[key])return requests[key];
const task=Promise.resolve().then(taskFactory).finally(()=>{if(requests[key]===task)delete requests[key];});
requests[key]=task;
return task;
}
function runSummaryTaskSingleFlight(slot,taskFactory,options={}){
const taskKey=String(slot||'').trim();
if(!taskKey)return Promise.resolve().then(taskFactory);
const startedAtKey=`${taskKey}StartedAt`;
const resultKey=`${taskKey}LastResult`;
const resultAtKey=`${taskKey}LastResultAt`;
const maxAgeMs=Math.max(0,Number(options?.maxAgeMs??SUMMARY_TASK_REUSE_MAX_AGE_MS)||0);
const existingTask=summaryFetchState[taskKey];
const existingStartedAt=Number(summaryFetchState[startedAtKey]||0);
if(options?.reuseLastResult){
  const lastResult=summaryFetchState[resultKey];
  const lastResultAt=Number(summaryFetchState[resultAtKey]||0);
  if(lastResult&&lastResultAt&&Date.now()-lastResultAt<=maxAgeMs)return Promise.resolve(lastResult);
}
if(existingTask){
  const ageMs=Date.now()-existingStartedAt;
  if(ageMs<=maxAgeMs)return existingTask;
}
const task=Promise.resolve().then(taskFactory).then(value=>{
  if(summaryFetchState[taskKey]===task){
    summaryFetchState[resultKey]=value;
    summaryFetchState[resultAtKey]=Date.now();
  }
  return value;
}).finally(()=>{
  if(summaryFetchState[taskKey]===task){
    summaryFetchState[taskKey]=null;
    summaryFetchState[startedAtKey]=0;
  }
});
summaryFetchState[taskKey]=task;
summaryFetchState[startedAtKey]=Date.now();
return task;
}
function getSummaryTaskLastResult(slot,maxAgeMs=SUMMARY_RESULT_CACHE_MAX_AGE_MS){
const taskKey=String(slot||'').trim();
if(!taskKey)return null;
const result=summaryFetchState[`${taskKey}LastResult`];
const at=Number(summaryFetchState[`${taskKey}LastResultAt`]||0);
if(!result||!at)return null;
if(Date.now()-at>Math.max(0,Number(maxAgeMs||0)))return null;
return result;
}
async function settleWithin(promise,timeoutMs){
let timer=null;
try{
  return await Promise.race([
    Promise.resolve(promise).then(value=>({status:'fulfilled',value}),reason=>({status:'rejected',reason})),
    new Promise(resolve=>{timer=setTimeout(()=>resolve({status:'pending'}),Math.max(0,Number(timeoutMs||0)));}),
  ]);
}finally{
  if(timer)clearTimeout(timer);
}
}
async function runBusyButton(btn,busyText,fn){
if(btn&&btn.disabled)return;
const oldText=btn?btn.textContent:'';
try{
  if(btn){btn.disabled=true;if(busyText)btn.textContent=busyText;}
  return await fn();
}finally{
  if(btn){btn.disabled=false;btn.textContent=oldText;}
}
}

function activateTab(tabName){
if(!tabName)return;
const b=document.querySelector(`.tab-btn[data-tab="${tabName}"]`);
if(!b)return;
document.querySelectorAll('.tab-btn').forEach(x=>{x.classList.remove('active');x.removeAttribute('aria-current');});
document.querySelectorAll('.tab-content').forEach(x=>x.classList.remove('active'));
b.classList.add('active');
b.setAttribute('aria-current','page');
const nav=b.parentElement;
if(nav.scrollWidth>nav.clientWidth)nav.scrollLeft=b.offsetLeft-(nav.clientWidth-b.offsetWidth)/2;
const panel=document.getElementById(b.dataset.tab);
panel?.classList.add('active');
if(panel)schedulePlotlyResize(panel);
if(tabName==='ai-research'||tabName==='ai-agent'){
  setTimeout(()=>{refreshAiResearchModules();},0);
}
ensureTabLoaded(tabName).catch(err=>console.error(`tab load failed: ${tabName}`,err));
}
function initTabs(){
document.querySelector('.tab-btn.active')?.setAttribute('aria-current','page');
document.querySelectorAll('.tab-btn').forEach(b=>b.onclick=()=>activateTab(b.dataset.tab));
const qs=new URLSearchParams(window.location.search||'');
const byQuery=String(qs.get('tab')||'').trim();
const byHash=String((window.location.hash||'').replace(/^#/,'')).trim();
if(byQuery)activateTab(byQuery);else if(byHash)activateTab(byHash);
window.addEventListener('hashchange',()=>{const t=String((window.location.hash||'').replace(/^#/,'')).trim();if(t)activateTab(t);});
window.addEventListener('resize',()=>{schedulePlotlyResize(document.querySelector('.tab-content.active')||document);if(equityChart?.type==='fallback')renderEquityFallback(equityChart.rows||[]);});
}
function initClock(){const f=()=>{const t=document.getElementById('current-time');if(t)t.textContent=fmtDateTime(new Date());};f();setInterval(f,1000);}
function renderMarketDataStatus(marketWs,{statusStale=false}={}){
const el=document.getElementById('market-data-status');
if(!el)return;
const mw=marketWs&&typeof marketWs==='object'?marketWs:{};
const mode=String(mw.mode||'off').trim().toLowerCase();
const enabled=!!mw.enabled;
const configured=!!mw.configured_enabled;
const forceRest=!!mw.force_rest;
const feedHealthy=!!mw.feed_healthy;
const hubHealthy=!!mw.hub_healthy;
const wsHubHealthy=!!mw.ws_hub_healthy;
const allStaleCount=Number(mw.stale_symbol_count||0);
const wsStaleRaw=mw.ws_stale_symbol_count;
const wsStaleCount=Number(wsStaleRaw==null?allStaleCount:wsStaleRaw);
const staleCount=(enabled&&mode!=='off')?wsStaleCount:allStaleCount;
// 与 ws_quality_guard 同语义：单个冷门币自然无成交≠行情故障；
// 仅当全部 WS 符号同时过期（分母未知则保守沿用旧行为）才判 stale。
const wsSymbolCount=Number(mw.ws_symbol_count||0);
const allWsStale=staleCount>0&&(wsSymbolCount<=0||staleCount>=wsSymbolCount);
const fallbackCount=Number(mw.rest_fallback_count||0);
const violationCount=Number(mw.shadow_compare_violation_count||0);
const markPriceEnabled=!!mw.mark_price_enabled;
const auxiliarySymbolCount=Number(mw.auxiliary_symbol_count||0);
const channelCounts=(mw.channel_counts&&typeof mw.channel_counts==='object')?mw.channel_counts:{};
const channelSummary=Object.entries(channelCounts).map(([k,v])=>`${k}:${v}`).join(',');
let text='行情: REST';
let tone='';
if(statusStale){
  text='行情: 状态延迟';
  tone='warning';
}else if(forceRest){
  text='行情: REST';
  tone='';
}else if(!enabled||mode==='off'){
  text=configured?'行情: REST':'行情: REST';
  tone='';
}else if(allWsStale){
  text='行情: stale';
  tone='negative';
}else if(mode==='shadow'){
  text=(feedHealthy||wsHubHealthy)?'行情: WS shadow':'行情: REST shadow';
  tone=(feedHealthy||wsHubHealthy)?'warning':'';
}else if(mode==='ui_primary'||mode==='strategy_primary'){
  if(feedHealthy&&wsHubHealthy){
    text=mode==='strategy_primary'?'行情: WS strategy':'行情: WS primary';
    if(staleCount>0)text+=`（${staleCount}币静默）`;
    tone='connected';
  }else{
    text='行情: REST fallback';
    tone='warning';
  }
}
el.textContent=text;
el.className=`status-badge market-data-status${tone?` ${tone}`:''}`;
el.dataset.marketWsMode=mode||'off';
el.dataset.marketWsEnabled=enabled?'true':'false';
el.title=[
  `mode=${mode||'off'}`,
  `enabled=${enabled}`,
  `force_rest=${forceRest}`,
  `feed_healthy=${feedHealthy}`,
  `hub_healthy=${hubHealthy}`,
  `ws_hub_healthy=${wsHubHealthy}`,
  `ws_stale_symbols=${Number.isFinite(wsStaleCount)?wsStaleCount:0}`,
  `stale_symbols_total=${Number.isFinite(allStaleCount)?allStaleCount:0}`,
  `mark_price_enabled=${markPriceEnabled}`,
  `auxiliary_symbols=${Number.isFinite(auxiliarySymbolCount)?auxiliarySymbolCount:0}`,
  `channels=${channelSummary||'none'}`,
  `rest_fallback_count=${Number.isFinite(fallbackCount)?fallbackCount:0}`,
  `shadow_violations=${Number.isFinite(violationCount)?violationCount:0}`
].join(' | ');
}
function modeLabel(mode){
  return mode==='paper'?'模拟盘':mode==='live'?'实盘':'未知';
}
function showTradingMode(badge,mode){
  if(!badge)return;
  badge.dataset.mode=mode||'';
  badge.textContent=modeLabel(mode);
}
async function loadSystemStatus(){
if(state._systemStatusInFlight)return;
state._systemStatusInFlight=true;
try{
const s=await api('/status',{timeoutMs:16000});
const modeChanged=state._systemStatusLast?.trading_mode!==s.trading_mode;
const switching=modeChanged&&!!state._systemStatusLast?.trading_mode;
state._systemStatusLast=s;
if(switching){clearAccountPanels();softRefresh(100);}
if(modeChanged){refreshMirrorActivity(state.summary);renderStrategyOverview();}
state._systemStatusFailCount=0;
state._systemStatusLastOkAt=Date.now();
const st=document.getElementById('system-status'),m=document.getElementById('trading-mode');
if(st){
  st.textContent=s.status==='running'?(state.wsConnected?'运行中 · WS':'运行中 · 轮询'):(s.status||'状态未知');
  st.className=s.status==='running'?'status-badge connected':'status-badge warning';
}
showTradingMode(m,s.trading_mode);
renderMarketDataStatus(s.market_ws);
const exCountEl=document.getElementById('exchange-status-count');
if(exCountEl){
const totalRaw=Number(s?.total_exchange_count??Object.keys(s?.exchange_status||{}).length);
const total=Number.isFinite(totalRaw)?Math.max(0,totalRaw):0;
const connectedRaw=Number(s?.exchange_count??(Array.isArray(s?.exchanges)?s.exchanges.length:0));
const connected=Number.isFinite(connectedRaw)?Math.max(0,connectedRaw):0;
if(total>0)exCountEl.textContent=`${connected}/${total}`;
}
}catch(e){
state._systemStatusFailCount=Number(state._systemStatusFailCount||0)+1;
const st=document.getElementById('system-status'),m=document.getElementById('trading-mode');
const last=state._systemStatusLast||null;
const lastOkAt=Number(state._systemStatusLastOkAt||0);
const recentOk=lastOkAt>0 && (Date.now()-lastOkAt)<=45000;
const errMessage=String(e?.message||e||'');
const isStatusTimeout=/接口超时\(\d+ms\): \/status/.test(errMessage);
if(st)st.className=last?'status-badge warning':'status-badge negative';
if(last){
  if(st)st.textContent=(state._systemStatusFailCount>=3 || !recentOk)?`状态延迟，重试中`:'运行中';
  showTradingMode(m,last.trading_mode);
  renderMarketDataStatus(last.market_ws,{statusStale:state._systemStatusFailCount>=3||!recentOk});
}else{
  if(st)st.textContent='状态未知，重试中';
  showTradingMode(m,null);
  renderMarketDataStatus(null,{statusStale:true});
}
const shouldWarn=!isStatusTimeout||!recentOk||Number(state._systemStatusFailCount||0)>=3;
if(shouldWarn&&Number(state._systemStatusFailCount||0)%4===1){
  console.warn('loadSystemStatus failed:', errMessage);
}
}finally{
state._systemStatusInFlight=false;
}
}

// Whole stored history, downsampled server-side; re-read at most once a minute per mode.
const EQUITY_HISTORY_HOURS=24*365*2;
const EQUITY_HISTORY_POINTS=1500;
const EQUITY_HISTORY_REFRESH_MS=60000;
function equityWindow(period,now=Date.now()){
const end=klineShanghaiAxisIso(now);
const start=new Date(equityAxisMs(end));
if(period==='3m'){
  const day=start.getUTCDate();
  start.setUTCDate(1);
  start.setUTCMonth(start.getUTCMonth()-3);
  const last=new Date(Date.UTC(start.getUTCFullYear(),start.getUTCMonth()+1,0)).getUTCDate();
  start.setUTCDate(Math.min(day,last));
}else start.setUTCDate(start.getUTCDate()-Number(period));
return [start.toISOString().slice(0,-1),end];
}
function initEquity(){
const host=document.getElementById('equity-chart');
if(!host)return;
equityChart={type:typeof Plotly==='undefined'?'fallback':'plotly',host,rows:[],drawn:false};
const controls=document.getElementById('equity-ranges');
if(controls)controls.onclick=event=>{
  const period=event.target.closest('[data-period]')?.dataset.period;
  if(!period||!equityChart.history)return;
  equityChart.period=period;
  equityChart.revision=(equityChart.revision||0)+1;
  drawEquity(equityChart.history,equityChart.mode);
};
if(equityChart.type==='fallback')renderEquityFallback([]);
}
function equityAxisMs(value){
// x values are Shanghai wall-clock strings without a zone; compare them in that same frame
const text=String(value??'').trim().replace(' ','T');
return Date.parse(/[zZ]$/.test(text)?text:`${text}Z`);
}
function fitEquityYAxis(ev){
const host=equityChart?.host,rows=equityChart?.x||[],ys=equityChart?.y||[];
if(!host||!rows.length||!ev||ev['yaxis.range[0]']!==undefined||ev['yaxis.range']!==undefined)return;
if(ev['xaxis.autorange']){Plotly.relayout(host,{'yaxis.autorange':true});return;}
const range=Array.isArray(ev['xaxis.range'])?ev['xaxis.range']:[ev['xaxis.range[0]'],ev['xaxis.range[1]']];
if(range[0]===undefined||range[1]===undefined)return;
const lo=equityAxisMs(range[0]),hi=equityAxisMs(range[1]);
let min=Infinity,max=-Infinity;
rows.forEach((x,i)=>{const t=equityAxisMs(x);if(t>=lo&&t<=hi){min=Math.min(min,ys[i]);max=Math.max(max,ys[i]);}});
if(!Number.isFinite(min))return;
const pad=Math.max((max-min)*0.08,Math.abs(max)*0.0005,1);
Plotly.relayout(host,{'yaxis.range':[min-pad,max+pad]});
}
function buildEquityRows(hist){
if(!hist?.length)return [];
const max=3000;
const sampled=hist.length>max?hist.filter((_,i)=>i===hist.length-1||i%Math.ceil(hist.length/max)===0):hist;
return sampled.map(x=>({timestamp:x.timestamp,total:Number(x.total_usd||0)})).filter(x=>Number.isFinite(x.total)&&x.total>0&&toDate(x.timestamp));
}
function renderEquityFallback(rows){
const host=equityChart?.host||document.querySelector('.equity-chart-fallback');
if(!host)return;
if(!rows?.length){host.innerHTML='<div class="list-item">所选时段暂无净值数据</div>';return;}
const width=720,height=260,left=18,right=18,top=18,bottom=34;
const innerWidth=Math.max(1,width-left-right);
const innerHeight=Math.max(1,height-top-bottom);
const totals=rows.map(x=>x.total);
const minVal=Math.min(...totals);
const maxVal=Math.max(...totals);
const spanBase=maxVal-minVal;
const span=spanBase>0?spanBase:Math.max(Math.abs(maxVal)*0.08,1);
const yMin=minVal-(spanBase>0?0:span/2);
const yMax=maxVal+(spanBase>0?0:span/2);
const mapX=idx=>left+(rows.length===1?innerWidth/2:(idx/(rows.length-1))*innerWidth);
const mapY=value=>top+((yMax-value)/(yMax-yMin))*innerHeight;
const points=rows.map((row,idx)=>`${mapX(idx).toFixed(2)},${mapY(row.total).toFixed(2)}`).join(' ');
const areaPoints=`${left},${height-bottom} ${points} ${width-right},${height-bottom}`;
const first=rows[0];
const last=rows[rows.length-1];
const delta=last.total-first.total;
const deltaPct=first.total>0?(delta/first.total)*100:0;
const stroke=delta>=0?'#3fb950':'#f85149';
const fill=delta>=0?'rgba(63,185,80,.18)':'rgba(248,81,73,.18)';
const latestX=mapX(rows.length-1).toFixed(2);
const latestY=mapY(last.total).toFixed(2);
host.innerHTML=`<svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" style="display:block;width:100%;height:260px;border-radius:10px;background:linear-gradient(180deg, rgba(22,34,50,.96), rgba(17,25,37,.92));"><defs><linearGradient id="equity-area-gradient" x1="0" x2="0" y1="0" y2="1"><stop offset="0%" stop-color="${fill}" /><stop offset="100%" stop-color="rgba(99,110,123,0.02)" /></linearGradient></defs><line x1="${left}" y1="${top}" x2="${left}" y2="${height-bottom}" stroke="rgba(148,163,184,.18)" stroke-width="1" /><line x1="${left}" y1="${height-bottom}" x2="${width-right}" y2="${height-bottom}" stroke="rgba(148,163,184,.18)" stroke-width="1" /><line x1="${left}" y1="${top}" x2="${width-right}" y2="${top}" stroke="rgba(148,163,184,.08)" stroke-dasharray="4 4" stroke-width="1" /><line x1="${left}" y1="${height-bottom}" x2="${width-right}" y2="${height-bottom}" stroke="rgba(148,163,184,.08)" stroke-dasharray="4 4" stroke-width="1" /><polygon points="${areaPoints}" fill="url(#equity-area-gradient)" /><polyline points="${points}" fill="none" stroke="${stroke}" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" /><circle cx="${latestX}" cy="${latestY}" r="4.5" fill="${stroke}" /><text x="${left}" y="14" fill="#8ea3ba" font-size="12">${esc(fmtAxisDateTime(first.timestamp))}</text><text x="${width-right}" y="14" text-anchor="end" fill="#8ea3ba" font-size="12">${esc(fmtAxisDateTime(last.timestamp))}</text><text x="${left}" y="${height-10}" fill="#e8eef9" font-size="14">最新净值 $${last.total.toFixed(2)}</text><text x="${width-right}" y="${height-10}" text-anchor="end" fill="${stroke}" font-size="13">${delta>=0?'+':''}${delta.toFixed(2)} (${deltaPct.toFixed(2)}%)</text><text x="${width-right}" y="${top+14}" text-anchor="end" fill="#8ea3ba" font-size="12">高点 $${maxVal.toFixed(2)}</text><text x="${width-right}" y="${height-bottom-6}" text-anchor="end" fill="#8ea3ba" font-size="12">低点 $${minVal.toFixed(2)}</text></svg>`;
}
function drawEquity(hist,mode){
if(!equityChart)return;
equityChart.history=hist;
equityChart.mode=mode;
const period=equityChart.period||'all';
const now=Date.now();
const rows=buildEquityRows(hist).filter(r=>toMs(r.timestamp)<=now).sort((a,b)=>toMs(a.timestamp)-toMs(b.timestamp));
const range=period==='all'&&rows.length
  ?[klineShanghaiAxisIso(Math.min(toMs(rows[0].timestamp),now-60000)),klineShanghaiAxisIso(now)]
  :equityWindow(period==='all'?'1':period,now);
const visible=period==='all'?rows:rows.filter(r=>equityAxisMs(klineShanghaiAxisIso(toMs(r.timestamp)))>=equityAxisMs(range[0]));
document.querySelectorAll('#equity-ranges button').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.period===period)));
equityChart.rows=rows;
const readout=document.getElementById('equity-readout');
if(readout){
  readout.hidden=!rows.length;
  if(rows.length){
    const last=rows.at(-1),change=last.total-(visible[0]||last).total;
    const money=v=>v.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
    readout.innerHTML=`<strong>$${money(last.total)}</strong>`
      +`<span class="${change>0?'positive':change<0?'negative':'u-hint'}" title="相对首个净值快照的变化，包含资金进出">较期初 ${change>0?'+':''}${money(change)}</span>`
      +`<time>截至 ${esc(fmtAxisDateTime(last.timestamp))}</time>`;
  }
}
if(equityChart.type==='fallback'){equityChart.rows=visible;renderEquityFallback(visible);return;}
const host=equityChart.host;
if(!visible.length){
if(equityChart.drawn)Plotly.purge(host);
equityChart.drawn=false;
host.innerHTML='<div class="list-item">暂无净值数据</div>';
return;
}
if(!equityChart.drawn)host.innerHTML='';
equityChart.x=rows.map(r=>klineShanghaiAxisIso(toMs(r.timestamp)));
equityChart.y=rows.map(r=>r.total);
const color=MarketDisplay.color('chart-aqua');
const trace={type:'scatter',mode:'lines',x:equityChart.x,y:equityChart.y,name:'净值',line:{color,width:2.3},
hovertemplate:'%{x|%Y-%m-%d %H:%M}<br>净值 $%{y:,.2f}<extra></extra>'};
const layout={paper_bgcolor:'transparent',plot_bgcolor:'transparent',font:{color:'#c6d4e8',size:12},
margin:{l:48,r:16,t:10,b:8},showlegend:false,dragmode:'pan',hovermode:'x',uirevision:`equity-${mode||'paper'}-${period}-${equityChart.revision||0}`,
xaxis:plotlyTimeAxis({rangeslider:{visible:true,thickness:0.09,bgcolor:MarketDisplay.color('panel-bg-deep'),borderwidth:0},
range,autorange:false}),
yaxis:{tickprefix:'$',separatethousands:true,automargin:true,autorange:true}};
{
  const totals=visible.map(row=>row.total),low=Math.min(...totals),high=Math.max(...totals);
  const pad=Math.max((high-low)*0.08,Math.abs(high)*0.0005,1);
  Object.assign(layout.yaxis,{autorange:false,range:[low-pad,high+pad]});
}
Plotly.react(host,MarketDisplay.curveSeries([trace]),MarketDisplay.curveLayout(layout,host),{responsive:true,displaylogo:false,scrollZoom:true,
modeBarButtonsToRemove:['lasso2d','select2d','autoScale2d','toggleSpikelines']});
if(!equityChart.drawn){host.on('plotly_relayout',fitEquityYAxis);equityChart.drawn=true;}
}
const DASHBOARD_MIN_HOLDING_USDT=2;
function visibleDashboardHolding(row){
  const value=Number(row?.usd_value);
  return Number.isFinite(value)&&value>=DASHBOARD_MIN_HOLDING_USDT;
}
function drawPie(dist,mode){
  const box=document.getElementById('holdings-pie');
  if(!box)return;
  const top=(dist||[]).filter(visibleDashboardHolding).slice(0,10);
  const previousPlot=box.querySelector('.allocation-plot');
  if(!top.length){
    if(previousPlot?.data) Plotly.purge(previousPlot);
    const message=dist?.length?`暂无达到 ${DASHBOARD_MIN_HOLDING_USDT} USDT 的持仓`:'暂无资产数据';
    box.innerHTML=`<div class="list-item">${message}</div>`;
    return;
  }
  if(!previousPlot){
    box.innerHTML='<div class="allocation-plot" aria-hidden="true"></div><ul class="allocation-key" aria-label="所示持仓占比"></ul>';
  }
  const values=top.map(row=>Number(row.usd_value));
  const total=values.reduce((sum,value)=>sum+value,0);
  const hasContractMargin=mode==='live'&&(dist||[]).some(row=>String(row.currency).endsWith('(合约)'));
  const labels=top.map(row=>hasContractMargin&&row.currency==='USDT'?'USDT（其余）':String(row.currency));
  const colors=MarketDisplay.palette;
  box.querySelector('.allocation-key').innerHTML=top.map((row,i)=>`<li><i style="background:${colors[i]}"></i><span>${esc(labels[i])}</span><strong>${(values[i]/total*100).toFixed(1)}%</strong></li>`).join('');
  const plot=box.querySelector('.allocation-plot');
  if(typeof Plotly==='undefined'){plot.textContent='持仓占比';return;}
  Plotly.react(plot,[{
    type:'pie',labels:labels.map(esc),values,hole:.75,sort:false,direction:'clockwise',textinfo:'none',
    marker:{colors:[...colors],line:{color:MarketDisplay.color('card-bg'),width:2}},
    hovertemplate:'%{label}<br>%{value:,.2f} USDT · %{percent}<extra></extra>',
  }],MarketDisplay.chartLayout({
    margin:{l:4,r:4,t:4,b:4},showlegend:false,
    annotations:[{x:.5,y:.5,xref:'paper',yref:'paper',showarrow:false,
      text:`<b>${top.length}</b><br>项持仓`,font:{size:13,color:MarketDisplay.color('text-bright')}}],
  }),{displayModeBar:false,displaylogo:false,responsive:true});
  schedulePlotlyResize(document.getElementById('dashboard')||document);
}

function hasLivePositionSnapshot(balance){
  return (balance?.mode||balance?.active_account_type)==='live'&&Boolean(balance?.risk_report?.live_positions)
    &&!balance.display_equity_fallback_source
    &&!Object.values(balance.exchanges||{}).some(row=>row?.live_mirrors?.length&&!row.connected);
}

function renderRisk(r,{mode='paper',liveDailyPnl=null,liveBalance=null}={}){
const p=document.getElementById('risk-panel');if(!p)return;
if(!r){p.innerHTML='<div class="list-item">正在同步风控数据…</div>';return;}
const e=r.equity||{},a=r.alerts||[],c=`risk-${r.risk_level||'low'}`;
const detailsOpen=p.querySelector?.('details')?.open,reset=document.getElementById('risk-reset-btn');
if(reset)reset.style.display=r.trading_halted?'':'none';
const live=mode==='live';
const livePositions=r.live_positions||{};
const allLiveOpen=Number(e.total_open_unrealized_pnl_usd??livePositions.unrealized_pnl_usd??e.current_unrealized_pnl_usd??0);
const engineOpen=Number(e.system_unrealized_pnl_usd??e.current_unrealized_pnl_usd??0);
const nonEngineOpen=Number(e.external_unrealized_pnl_usd??livePositions.external_unrealized_pnl_usd??(allLiveOpen-engineOpen));
const totalPositionCount=Number(livePositions.position_count||0);
const enginePositionCount=Number(livePositions.system_position_count||0);
const nonEnginePositionCount=Number(livePositions.external_position_count||0);
const subaccounts=Object.values(liveBalance?.exchanges||{}).filter(x=>x?.sub_account&&Array.isArray(x.live_mirrors)&&x.live_mirrors.length);
const subaccountIssue=subaccounts.some(x=>!x.connected||x.error||x.warning);
const mirrorRows=subaccounts.filter(x=>x.connected&&!x.error&&Number.isFinite(Number(x.unrealized_usd)));
const mirrorOpen=mirrorRows.length===subaccounts.length&&subaccounts.length?mirrorRows.reduce((sum,x)=>sum+Number(x.unrealized_usd||0),0):null;
const mirrorPositionCount=mirrorRows.reduce((sum,x)=>sum+Number(x.position_count||0),0);
const otherNonEngineOpen=mirrorOpen==null?null:nonEngineOpen-mirrorOpen;
const dailyTotal=live?liveDailyPnl:(e.daily_total_pnl_usd??e.daily_pnl_usd);
const dailyTotalRatio=Number((e.daily_total_pnl_ratio??e.daily_pnl_ratio)??0);
const dailyText=dailyTotal==null?'—':`${Number(dailyTotal).toFixed(2)} USDT (${(dailyTotalRatio*100).toFixed(2)}%)`;
const stopBasis=e.daily_stop_basis_usd??(live?null:dailyTotal);
const stopBasisRatio=Number((e.daily_stop_basis_ratio??e.daily_pnl_ratio)??0);
const stopText=stopBasis==null?'—':`${Number(stopBasis).toFixed(2)} USDT (${(stopBasisRatio*100).toFixed(2)}%)`;
const snapshotIssue=live&&(liveDailyPnl==null||liveBalance?.stale||liveBalance?.display_equity_fallback_source||subaccountIssue);
const scopeNote=live?`日内净值变化按全部账户权益差计算，可能受转入/转出影响；主引擎熔断依据只计主引擎策略，镜像子账户按各镜像自己的日亏限制管理。${snapshotIssue?'当前完整账户快照未就绪或有子账户读取问题，日内总变化暂不显示或可能滞后。':''}`:'';
p.innerHTML=`
<div class="list-item"><span>风险等级</span><span class="${c}">${esc(({low:'低',medium:'中',high:'高',critical:'严重'})[r.risk_level||'low']||r.risk_level)}</span></div>
<div class="list-item"><span>风控熔断</span><span>${r.trading_halted?'已触发':'未触发'}</span></div>
<div class="list-item"><span>${live?'全部账户日内净值变化':'日内总盈亏'}</span><span>${dailyText}</span></div>
<div class="list-item"><span>最大回撤</span><span>${(Number(e.max_drawdown||0)*100).toFixed(2)}%</span></div>
<div class="list-item"><span>杠杆上限</span><span>${Number(r.limits?.max_leverage||0).toFixed(2)}x</span></div>
<div class="list-item"><span>近期告警</span><span>${a.length} 条</span></div>
${a.slice(-3).map(x=>`<div class="list-item"><span>${esc(x.title)}</span><span>${esc(x.timestamp?.substring(11,19)||'')}</span></div>`).join('')}
<details class="ui-disclosure" data-ui-disclosure="true"${detailsOpen?' open':''}><summary>盈亏与熔断明细</summary><div class="ui-disclosure-body">
<div class="list-item"><span>熔断依据</span><span>${stopText}</span></div>
${live?`<div class="list-item"><span>全部实盘持仓浮盈亏</span><span class="${allLiveOpen>=0?'positive':'negative'}">${allLiveOpen.toFixed(2)} USDT · ${totalPositionCount} 仓</span></div>
<div class="list-item"><span>主引擎浮盈亏（熔断口径）</span><span class="${engineOpen>=0?'positive':'negative'}">${engineOpen.toFixed(2)} USDT · ${enginePositionCount} 仓</span></div>
${mirrorOpen!=null?`<div class="list-item"><span>镜像子账户浮盈亏</span><span class="${mirrorOpen>=0?'positive':'negative'}">${mirrorOpen.toFixed(2)} USDT · ${mirrorPositionCount} 仓</span></div>`:''}
<div class="list-item"><span>${mirrorOpen!=null?'其他非引擎持仓浮盈亏':'镜像及其他非引擎浮盈亏'}</span><span class="${(otherNonEngineOpen??nonEngineOpen)>=0?'positive':'negative'}">${(otherNonEngineOpen??nonEngineOpen).toFixed(2)} USDT · ${mirrorOpen==null?nonEnginePositionCount:Math.max(0,nonEnginePositionCount-mirrorPositionCount)} 仓</span></div>`
:`<div class="list-item"><span>当前持仓浮盈亏</span><span class="${Number(e.current_unrealized_pnl_usd||0)>=0?'positive':'negative'}">${Number(e.current_unrealized_pnl_usd||0).toFixed(2)} USDT</span></div>`}
<div class="list-item"><span>${live?'主引擎今日已实现盈亏':'今日已实现盈亏'}</span><span class="${Number(e.daily_realized_pnl_usd||0)>=0?'positive':'negative'}">${Number(e.daily_realized_pnl_usd||0).toFixed(2)} USDT</span></div>
${scopeNote?`<p class="u-hint">${esc(scopeNote)}</p>`:''}
</div></details>`;}

function hasRenderableBalanceSnapshot(balancePayload){
const payload=(balancePayload&&typeof balancePayload==='object')?balancePayload:{};
const activeUsd=Number(payload?.active_account_usd_estimate??payload?.total_usd_estimate??NaN);
if(Number.isFinite(activeUsd)&&activeUsd>0)return true;
const paperBalances=Array.isArray(payload?.paper_account?.balances)?payload.paper_account.balances:[];
if(paperBalances.length)return true;
const exchanges=(payload?.exchanges&&typeof payload.exchanges==='object')?payload.exchanges:{};
return Object.keys(exchanges).some(key=>{
  const row=exchanges[key]||{};
  if(Number(row?.total_usd||0)>0)return true;
  return Array.isArray(row?.balances)&&row.balances.length>0;
});
}

function resolveActiveAccountUsdEstimate(displayBalances,mergedRisk,activeType){
const directCandidates=[
  displayBalances?.active_account_usd_estimate,
  displayBalances?.total_usd_estimate,
];
for(const candidate of directCandidates){
  const numeric=Number(candidate??NaN);
  if(Number.isFinite(numeric)&&numeric>0)return numeric;
}
const riskEquity=Number(mergedRisk?.equity?.current??NaN);
if(Number.isFinite(riskEquity)&&riskEquity>0)return riskEquity;
const riskInput=Number(displayBalances?.risk_equity_input??NaN);
if(Number.isFinite(riskInput)&&riskInput>0)return riskInput;
if(activeType==='paper'){
  const paperEquity=Number(displayBalances?.paper_equity_estimate??displayBalances?.virtual_account_usd_estimate??NaN);
  if(Number.isFinite(paperEquity)&&paperEquity>0)return paperEquity;
}else{
  const liveTotal=Number(displayBalances?.real_account_usd_estimate??NaN);
  if(Number.isFinite(liveTotal)&&liveTotal>0)return liveTotal;
  const liveStart=Number(displayBalances?.live_day_start_equity??NaN);
  const livePnl=Number(displayBalances?.live_daily_total_pnl_usd??NaN);
  if(Number.isFinite(liveStart)&&liveStart>0){
    return liveStart+(Number.isFinite(livePnl)?livePnl:0);
  }
}
for(const candidate of [...directCandidates,riskEquity,riskInput]){
  const numeric=Number(candidate??NaN);
  if(Number.isFinite(numeric))return numeric;
}
return NaN;
}

// A live mirror's Binance sub-account: which mirrors use it (dry run or live) and its open futures positions.
function subAccountMeta(i){
const live=new Set(Array.isArray(i?.live_mirrors)?i.live_mirrors:[]);
const mirrors=(Array.isArray(i?.mirrors)?i.mirrors:[]).map(n=>`${esc(n)}（${live.has(n)?'实盘':'空跑'}）`).join('、')||'无';
const parts=[`<div class="balance-item"><span class="currency">镜像</span><span class="amount">${mirrors}</span></div>`];
if(i?.connected&&Number.isFinite(Number(i?.position_count))){
  const pnl=Number(i.unrealized_usd||0);
  const held=(state.positions||[]).filter(r=>r.mirror&&i.mirrors?.includes(r.mirror));
  const cash=PositionFunding.matchedCash(held,i.positions);
  if(cash!=null&&!i.warning&&!state.positionReadFailed)parts.push(`<div class="balance-item"><span class="currency">含资金费盈亏</span><span class="amount">${(pnl+cash).toFixed(2)} USDT · 资金费 ${cash.toFixed(4)}</span></div>`);
  parts.push(`<div class="balance-item"><span class="currency">合约持仓</span><span class="amount">${Number(i.position_count||0)} 个 · 交易所浮盈 <span class="${pnl>=0?'positive':'negative'}">${pnl.toFixed(2)}</span> USDT</span></div>`);
}
return `<div class="balance-list">${parts.join('')}</div>`;}

function dashboardBalanceRows(balances){
  const held=(balances||[]).filter(row=>Number(row.total)>0);
  if(!held.length)return '<div class="balance-item">无资产</div>';
  const visible=held.filter(visibleDashboardHolding);
  if(!visible.length)return `<div class="balance-item">暂无达到 ${DASHBOARD_MIN_HOLDING_USDT} USDT 的持仓</div>`;
  const stable=row=>['USDT','USDC'].includes(String(row.currency||'').toUpperCase());
  const pick=[...visible.filter(stable),...visible.filter(row=>!stable(row))].slice(0,12);
  return pick.map(row=>`<div class="balance-item"><span class="currency">${esc(row.currency)}</span><span class="amount">${Number(row.total).toFixed(6)} (~$${Number(row.usd_value).toFixed(2)})</span></div>`).join('');
}
function renderExchanges(b,modeOverride=''){
  const el=document.getElementById('exchanges-list');
  if(!el)return;
  const mode=resolveRuntimeModeSnapshot({balanceMode:modeOverride||b?.mode||b?.active_account_type});
  const ex=b?.exchanges||{},keys=Object.keys(ex);
  if(mode==='paper'){
    const statusRows=keys.map(k=>{const i=ex[k]||{};return `<div class="list-item"><span>${k.toUpperCase()}</span><span class="status-badge ${i.connected?'connected':''}">${i.connected?'已连接':'未连接'}</span></div>`;}).join('')||'<div class="list-item">暂无交易所连接</div>';
    const i=b?.paper_account||{};
    const rows=dashboardBalanceRows(i.balances);
    el.innerHTML=`<div class="exchange-section"><div class="exchange-header"><span class="exchange-name">PAPER</span><span class="exchange-usd">$${Number(i.total_usd||0).toFixed(2)}</span><span class="status-badge connected">模拟仓</span></div><div class="balance-list">${rows}</div></div><div class="exchange-section"><div class="exchange-header"><span class="exchange-name">交易所连接状态</span></div><div class="balance-list">${statusRows}</div></div>`;
    return;
  }
  if(!keys.length){el.innerHTML='<div class="list-item">暂无交易所连接</div>';return;}
  el.innerHTML=keys.map(k=>{
    const i=ex[k]||{};
    const name=esc(i.label||k.toUpperCase());
    if(!i.connected)return `<div class="exchange-section"><div class="exchange-header"><span class="exchange-name">${name}</span><span class="status-badge${i.sub_account?' warning':''}"${i.error?` title="${esc(i.error)}"`:''}>${esc(i.note||(i.sub_account?'读取失败':'未连接'))}</span></div>${i.sub_account?subAccountMeta(i):''}</div>`;
    const rows=dashboardBalanceRows(i.balances);
    return `<div class="exchange-section"><div class="exchange-header"><span class="exchange-name">${name}</span><span class="exchange-usd">$${Number(i.total_usd||0).toFixed(2)}</span><span class="status-badge connected"${i.warning?` title="${esc(i.warning)}"`:''}>${i.sub_account?(i.warning?'镜像子账户 · 缓存':'镜像子账户'):'已连接'}</span></div>${i.sub_account?subAccountMeta(i):''}<div class="balance-list">${rows}</div></div>`;
  }).join('');
}

function refreshEquityHistory(mode){
  return runRequestSingleFlight(`equityHistory:${mode}`,async()=>{
    const data=await api(`/trading/balances/history?hours=${EQUITY_HISTORY_HOURS}&exchange=all&max_points=${EQUITY_HISTORY_POINTS}&mode=${encodeURIComponent(mode)}`,{timeoutMs:8000}).catch(()=>null);
    if(!Array.isArray(data?.history)||!state.lastSummarySnapshot)return;
    state.lastSummarySnapshot.historyByMode[mode]=data.history;
    state.equityHistoryAt={...state.equityHistoryAt,[mode]:Date.now()};
    if(state.summaryMode===mode&&getActiveTabName()==='dashboard')drawEquity(data.history,mode);
  });
}

async function loadSummary({balancesOnly=false}={}){
if(summaryLoadPromise)return summaryLoadPromise;
summaryLoadPromise=(async()=>{
try{
const prevSnapshot=(state.lastSummarySnapshot&&typeof state.lastSummarySnapshot==='object')?state.lastSummarySnapshot:{};
const prevStats=(prevSnapshot.stats&&typeof prevSnapshot.stats==='object')?prevSnapshot.stats:{};
const prevBalances=(prevSnapshot.balances&&typeof prevSnapshot.balances==='object')?prevSnapshot.balances:{};
const prevHistoryByMode=(prevSnapshot.historyByMode&&typeof prevSnapshot.historyByMode==='object')?prevSnapshot.historyByMode:{};
const statsTask=balancesOnly?Promise.resolve(null):runSummaryTaskSingleFlight('statsTask',()=>api('/trading/stats',{timeoutMs:TRADING_STATS_TIMEOUT_MS}),{maxAgeMs:SUMMARY_TASK_REUSE_MAX_AGE_MS});
const balancesTask=runSummaryTaskSingleFlight('balancesTask',()=>api('/trading/balances',{timeoutMs:SUMMARY_BALANCES_TIMEOUT_MS}),{maxAgeMs:SUMMARY_TASK_REUSE_MAX_AGE_MS});
const [sr,br]=await Promise.all([
  settleWithin(statsTask,SUMMARY_STATS_SETTLE_TIMEOUT_MS),
  settleWithin(balancesTask,SUMMARY_BALANCES_SETTLE_TIMEOUT_MS),
]);
const statsFresh=(sr.status==='fulfilled'&&sr.value&&typeof sr.value==='object')?sr.value:null;
const balancesFresh=(br.status==='fulfilled'&&br.value&&typeof br.value==='object')?br.value:null;
const statsLateCache=getSummaryTaskLastResult('statsTask');
const balancesLateCache=getSummaryTaskLastResult('balancesTask');
const stats=statsFresh||statsLateCache||prevStats||{};
const b=balancesFresh||balancesLateCache||prevBalances||{};
const statusMode=normalizeRuntimeMode(state?._systemStatusLast?.trading_mode);
const statsMode=normalizeRuntimeMode(stats?.trading_mode);
const balanceMode=normalizeRuntimeMode(b?.mode??b?.active_account_type);
const activeType=resolveRuntimeModeSnapshot({statusMode,statsMode,balanceMode});
const s=statsMode&&statsMode!==activeType?{}:stats;
const staleCrossModeBalance=Boolean(balanceMode&&balanceMode!==activeType);
const displayBalances=staleCrossModeBalance?{}:b;
const historyMode=activeType==='live'?'live':'paper';
const historyDue=!Array.isArray(prevHistoryByMode?.[historyMode])||(Date.now()-Number(state.equityHistoryAt?.[historyMode]||0))>=EQUITY_HISTORY_REFRESH_MS;
// History can be many seconds behind a balance read. It must not hold the header or the next refresh.
const modeChanged=state.summaryMode!==historyMode;
state.summaryMode=historyMode;
state.lastSummarySnapshot={stats:s,balances:b,historyByMode:state.lastSummarySnapshot?.historyByMode||{}};
const hasBalanceSnapshot=hasRenderableBalanceSnapshot(displayBalances);
const hasStatsSnapshot=!!(s&&typeof s==='object'&&Object.keys(s).length);
const mergedRisk=staleCrossModeBalance?null:(displayBalances?.risk_report||s?.risk||null);
const activeUsd=resolveActiveAccountUsdEstimate(displayBalances,mergedRisk,activeType);
const balanceWarning=String(displayBalances?.warning||'').trim();
const mergedEquity=(mergedRisk?.equity||{});
const liveSnapshot=activeType==='live'&&hasLivePositionSnapshot(displayBalances);
const alpha=window.dashboardAlpha?.summary(activeType,displayBalances);
const livePosCount=Number(displayBalances?.live_position_count||0)+(alpha?.count||0);
const statPosCount=Number(s?.positions?.position_count||0);
document.getElementById('open-positions').textContent=activeType==='live'?(liveSnapshot?livePosCount:'—'):(hasStatsSnapshot?statPosCount:'—');
const recentOrderCount=(activeType==='live'&&Array.isArray(state.orders))?state.orders.length:(s?.orders?.total_orders||0);
document.getElementById('open-orders').textContent=hasStatsSnapshot||activeType==='live'?recentOrderCount:'--';
const exObj=displayBalances?.exchanges||{},exKeys=Object.keys(exObj).filter(k=>!exObj[k]?.sub_account),exConnected=exKeys.filter(k=>Boolean(exObj[k]?.connected)).length;
const exCountEl=document.getElementById('exchange-status-count');
if(exCountEl)exCountEl.textContent=`${exConnected}/${exKeys.length||0}`;
const modeEl=document.getElementById('active-account-mode');
if(modeEl)modeEl.textContent=modeLabel(activeType);
const pnlSource=activeType==='live'?(liveSnapshot?displayBalances.live_unrealized_pnl_usd:null)
  :(mergedEquity.current_unrealized_pnl_usd??s?.positions?.total_unrealized_pnl);
const pnl=Number(pnlSource),pnlKnown=pnlSource!=null&&Number.isFinite(pnl),p=document.getElementById('total-pnl');
state.accountDisplay={balance:displayBalances,activeUsd:activeUsd+(alpha?.value||0),pnl:pnlKnown?pnl:null,
  stale:!balancesFresh||!!displayBalances.stale||!!displayBalances.display_equity_fallback_source||staleCrossModeBalance};
renderAccountMarks();
if(p){
  p.title=activeType==='live'?(pnlKnown?`交易所浮盈亏，匹配完整时计入已结资金费。账户估值不重复加减。${displayBalances.stale?' · 缓存':''}`:'等待完整的交易所持仓快照'):'';
}
if(hasBalanceSnapshot){
  if(!balancesOnly||modeChanged||!displayBalances.from_cache)renderExchanges(displayBalances,activeType);
  const distribution=displayBalances?.distribution||[];
  if(!balancesOnly||modeChanged)drawPie(alpha?.rows.length?[...distribution,...alpha.rows].sort((a,b)=>b.usd_value-a.usd_value):distribution,activeType);
}else if(balanceWarning){
  const ex=document.getElementById('exchanges-list');
  if(ex)ex.innerHTML=`<div class="list-item">${esc(balanceWarning)}</div>`;
  const pie=document.getElementById('holdings-pie');
  if(pie)pie.innerHTML=`<div class="list-item">资产分布暂不可用：${esc(balanceWarning)}</div>`;
}else if(staleCrossModeBalance){
  const ex=document.getElementById('exchanges-list');
  if(ex)ex.innerHTML='<div class=\"list-item\">资产快照仍在切换到当前模式，稍后自动刷新...</div>';
  const pie=document.getElementById('holdings-pie');
  if(pie)pie.innerHTML='<div class=\"list-item\">资产分布正在按当前模式重新同步...</div>';
}else{
  const ex=document.getElementById('exchanges-list');
  if(ex)ex.innerHTML='<div class=\"list-item\">正在同步资产…</div>';
  const pie=document.getElementById('holdings-pie');
  if(pie)pie.innerHTML='<div class=\"list-item\">正在同步资产分布…</div>';
}
if(!balancesOnly&&getActiveTabName()==='dashboard'){
  if(modeChanged||!equityChart?.rows?.length)drawEquity(prevHistoryByMode[historyMode]||[],historyMode);
  if(historyDue)void refreshEquityHistory(historyMode);
  void loadEquityAttribution(activeType);
}
renderRisk(mergedRisk,{mode:activeType,liveDailyPnl:liveSnapshot?displayBalances.live_daily_total_pnl_usd:null,liveBalance:displayBalances});
if(!hasBalanceSnapshot&&sr.status==='rejected'&&br.status==='rejected'){const ex=document.getElementById('exchanges-list');if(ex)ex.innerHTML='<div class="list-item">资产暂不可用，正在重试…</div>';}
}catch(e){console.error(e);const ex=document.getElementById('exchanges-list');if(ex)ex.innerHTML='<div class=\"list-item\">资产加载失败，正在重试...</div>';}
finally{summaryLoadPromise=null;}
})();
return summaryLoadPromise;
}
async function loadStats(){return loadSummary();}
async function loadEquityAttribution(mode){
  return runRequestSingleFlight('equityAttribution',async()=>{
    const el=document.getElementById('equity-attribution');if(!el)return;
    try{
      const data=await api('/trading/balances/attribution',{timeoutMs:8000});
      if(data.mode!==mode){el.textContent='账户模式已变化，等待重新核对。';return;}
      const money=value=>{const raw=Number(value),n=Math.abs(raw)<0.00005?0:raw;return Number.isFinite(n)?`${n>=0?'+':''}${n.toFixed(4)} USDT`:'--';};
      const rows=Array.isArray(data.strategies)?data.strategies:[];
      if(data.mode!=='paper'){
        const netMoney=value=>value==null?'—':`${liveMirrorPnl(value)} USDT`;
        const table=rows.length?`<div style="overflow-x:auto;margin-top:10px;"><table style="width:100%;min-width:500px;"><thead><tr><th>策略</th><th>已实现</th><th>持仓净盈亏</th><th>已平仓手续费</th><th>累计净贡献</th></tr></thead><tbody>${rows.map(row=>`<tr><td>${esc(row.strategy)}<small style="display:block;">平仓 ${Number(row.closed_count)} · 持仓 ${Number(row.open_count)}</small></td><td>${esc(money(row.realized_pnl))}</td><td title="${esc(row.marked_at?`估值 ${fmtAxisDateTime(row.marked_at)}`:'')}">${esc(netMoney(row.unrealized_pnl))}${row.open_count?`<small style="display:block">${esc(row.funding_pending?'资金费待核对':Number.isFinite(row.open_funding_usd)?'含资金费 '+money(row.open_funding_usd):'')}</small>`:''}</td><td>${esc(money(-row.fees))}</td><td>${esc(netMoney(row.net_pnl))}</td></tr>`).join('')}</tbody></table></div>`:'<div class="list-item"><span>实盘镜像</span><span class="u-hint">还没有实盘成交</span></div>';
        el.innerHTML=`${rows.length?`<div class="list-item"><span>实盘镜像累计净贡献</span><span>${esc(netMoney(data.attributed_pnl))}</span></div>`:''}${table}<p style="color:var(--text-secondary);font-size:12px;line-height:1.6;">${esc(data.scope_note||'')}</p>`;
        return;
      }
      el.innerHTML=`<div class="list-item"><span>初始资金</span><span>${esc(Number(data.initial_equity).toFixed(2))} USDT</span></div>
        <div class="list-item"><span>策略净贡献</span><span>${esc(money(data.attributed_pnl))}</span></div>
        <div class="list-item"><span>历史结转 / 未归因差额</span><span>${esc(money(data.carry_forward_difference))}</span></div>
        <div style="overflow-x:auto;margin-top:10px;"><table style="width:100%;min-width:500px;"><thead><tr><th>策略</th><th>已实现</th><th>当前浮盈</th><th>已扣手续费</th><th>净贡献</th></tr></thead><tbody>${rows.map(row=>`<tr><td>${esc(row.strategy==='AI_AutonomousAgent'?'AI 自治代理':row.strategy)}<small style="display:block;">平仓 ${Number(row.closed_count)} · 持仓 ${Number(row.open_count)}</small></td><td>${esc(money(row.realized_pnl))}</td><td>${esc(money(row.unrealized_pnl))}</td><td>${esc(money(-row.fees))}</td><td>${esc(money(row.net_pnl))}</td></tr>`).join('')||'<tr><td colspan="5">暂无可归属的策略记录</td></tr>'}</tbody></table></div>
        <p style="color:var(--text-secondary);font-size:12px;line-height:1.6;">${esc(data.scope_note)} 结转差额不计作策略盈利。</p>`;
    }catch(err){el.textContent=`策略归因暂不可用：${err.message||err}`;}
  });
}
async function loadBalances(){return loadSummary();}
async function loadBanlances(){return loadSummary();}
async function loadRisk(){try{return await loadSummary();}catch{}}
function normalizeRuntimeMode(value){const text=String(value||'').trim().toLowerCase();return text==='live'||text==='paper'?text:'';}
function resolveRuntimeModeSnapshot({statusMode='',statsMode='',balanceMode=''}={}){return normalizeRuntimeMode(statusMode)||normalizeRuntimeMode(statsMode)||normalizeRuntimeMode(balanceMode)||'paper';}
function renderPnlHeatmap(data){
const box=document.getElementById('pnl-heatmap');
if(!box)return;
const previous=box.querySelector('#pnl-heatmap-plot');
if(previous)clearPlotlyHost(previous);
const note=String(data?.note||'').trim();
if(!data?.times?.length||!data?.symbols?.length||!data?.matrix?.length){box.innerHTML=`<div class="list-item">${esc(note||'暂无已平仓盈亏数据，请先运行策略或手动交易。')}</div>`;return;}
if(typeof Plotly==='undefined'){box.innerHTML='<div class="list-item">图表库未加载，热力图暂不可用。</div>';return;}
const flat=(data.matrix||[]).flat().map(v=>Number(v||0)).filter(v=>Number.isFinite(v));
if(!flat.length){box.innerHTML='<div class="list-item">热力图数据为空。</div>';return;}
const absMax=flat.reduce((max,value)=>Math.max(max,Math.abs(value)),0);
if(absMax===0){box.innerHTML='<div class="list-item">最近区间内有记录，但净盈亏基本为 0。</div>';return;}
const bucket=data.bucket==='hour'?'hour':'day';
const yLabels=(data.times||[]).map(t=>fmtHeatmapBucket(t,bucket));
const xLabels=(data.symbols||[]).map(s=>String(s||'').replace('/USDT','').replace('/USD','').replace('/PERP',''));
const zmax=Math.max(absMax,1e-8),zmin=-zmax;
box.innerHTML=`${note?`<div class="heatmap-note">${esc(note)}</div>`:''}<div id="pnl-heatmap-plot"></div>`;
const plotEl=document.getElementById('pnl-heatmap-plot');
if(!plotEl)return;
Plotly.react(plotEl,[{
type:'heatmap',
x:xLabels,
y:yLabels,
z:data.matrix,
colorscale:[[0,'#b13a48'],[0.5,'#1f2a3a'],[1,'#1f9d63']],
zmid:0,
zmin,
zmax,
colorbar:{title:{text:esc(data.value_title||'PnL'),font:{size:11}},thickness:9,len:1,xpad:5,ypad:0,tickfont:{size:10}},
xgap:xLabels.length>60?0:1,
ygap:yLabels.length>40?0:1,
hovertemplate:`币种=%{x}<br>时间=%{y}<br>${esc(String(data?.value_hover||'PnL'))}=%{z:.6f}<extra></extra>`,
}],MarketDisplay.chartLayout({
autosize:true,
margin:{l:54,r:12,t:5,b:30},
xaxis:{type:'category',tickangle:xLabels.length>12?-70:-40,automargin:true,tickfont:{size:10}},
yaxis:{type:'category',nticks:10,automargin:true,tickfont:{size:11}},
}),{responsive:true,displaylogo:false,scrollZoom:true});
}
async function loadPnlHeatmap(){return runRequestSingleFlight('pnlHeatmap',async()=>{try{const d=Number(document.getElementById('pnl-heatmap-days')?.value||30),b=document.getElementById('pnl-heatmap-bucket')?.value||'day';const summaryStats=state?.lastSummarySnapshot?.stats||{};const summaryBalances=state?.lastSummarySnapshot?.balances||{};const mode=resolveRuntimeModeSnapshot({statusMode:normalizeRuntimeMode(state?._systemStatusLast?.trading_mode),statsMode:normalizeRuntimeMode(summaryStats?.trading_mode),balanceMode:normalizeRuntimeMode(summaryBalances?.mode??summaryBalances?.active_account_type)});const r=await api(`/trading/pnl/heatmap?days=${Math.max(1,d)}&bucket=${encodeURIComponent(b)}&mode=${encodeURIComponent(mode)}`,{timeoutMs:12000});renderPnlHeatmap(r);}catch(e){const box=document.getElementById('pnl-heatmap');if(box)box.innerHTML=`<div class="list-item">热力图加载失败: ${esc(e.message)}</div>`;}});}

function fmtNum(v,digits=4){
const n=Number(v);
if(!Number.isFinite(n))return'--';
return n.toFixed(digits);
}

function reviewMoney(value){
  return Number.isFinite(value)?(value>0?'+':'')+value.toLocaleString('zh-CN',{maximumFractionDigits:4}):'—';
}

function liveReviewSummary(payload,hours,strategy){
  const rows=payload.positions;
  let totals=payload.position_summary;
  // Older servers only return the visible rows. Keep their scope explicit until the next service reload.
  if(!totals){
    const closed=rows.filter(row=>row.status==='closed');
    const valued=closed.filter(row=>Number.isFinite(row.net_pnl_usd));
    const open=rows.filter(row=>row.status==='open').length;
    totals={closed:closed.length,open,unverified:rows.length-closed.length-open,
      closed_net_usd:valued.reduce((sum,row)=>sum+row.net_pnl_usd,0),
      missing_pnl:closed.length-valued.length,funding_pending:closed.some(row=>row.funding_pending)};
  }
  const {closed,open,unverified,missing_pnl,funding_pending,closed_net_usd}=totals;
  const count=closed+open+unverified;
  const windowLabel=hours>=48&&hours%24===0?`近${hours/24}天`:`近${hours}小时`;
  const label=`${windowLabel}已平仓净盈亏（USD）`;
  const net=closed&&!missing_pnl&&!payload.positions_partial?closed_net_usd:null;
  const notes=[strategy?`策略 · ${strategy}`:'',
    count>rows.length?`共 ${count} 条，明细仅列最近 ${rows.length} 条`:'',
    !payload.position_summary&&rows.length>=200?'仅统计列表内仓位':'',
    unverified?`${unverified} 个仓位待核对`:'',missing_pnl?`${missing_pnl} 笔平仓缺少盈亏`:'',
    funding_pending?'部分资金费待结算':'',payload.positions_partial?'镜像账本暂不可读':''].filter(Boolean);
  return {closed,open,net,label,note:notes.join(' · ')};
}

function renderLiveTradeReview(payload,hours=payload.hours||168,strategy=''){
  const summary=document.getElementById('live-review-summary');
  const tbody=document.getElementById('live-review-tbody');
  const review=liveReviewSummary(payload,hours,strategy);
  state.liveReview=review;
  renderStrategyOverview();
  if(!summary||!tbody)return;
  const positions=payload.positions;
  const snapshot=JSON.stringify([positions,review]);
  if(tbody._reviewSnapshot===snapshot)return;
  tbody._reviewSnapshot=snapshot;
  const {closed,open:held,net,label,note}=review;
  const num=(value,digits=8)=>Number.isFinite(value)
    ?value.toLocaleString('zh-CN',{maximumFractionDigits:digits}):'—';
  const money=reviewMoney;
  const sign=value=>value>0?'positive':value<0?'negative':'';
  const time=value=>value?esc(fmtDateTime(value)):'—';
  const chip=(label,value,cls='')=>`<div class="live-review-chip"><span class="k">${label}</span><span class="v ${cls}">${value}</span></div>`;
  summary.innerHTML=chip('已平仓',closed)+chip('持仓中',held)
    +chip(label,money(net),sign(net))
    +(note?`<div class="live-review-summary-note">${esc(note)}</div>`:'');
  if(!positions.length){
    tbody.innerHTML='<tr><td colspan="7">这个范围内暂无实盘仓位复盘记录</td></tr>';
    tbody.dataset.hasData='1';
    return;
  }
  const expanded=new Set(Array.from(tbody.querySelectorAll('[data-review-toggle][aria-expanded="true"]'),el=>el.dataset.reviewToggle));
  const actionLabels={open:'开仓',add:'加仓',reduce:'减仓',close:'平仓',unknown:'待核对'};
  const statusLabels={open:'持仓中',closed:'已平仓',incomplete:'记录不全',unverified:'仓位待核对'};
  const rows=positions.map((row,index)=>{
    const fills=Array.isArray(row.fills)?row.fills:[];
    const externalClose=row.status==='closed'&&row.source==='live_mirror'&&fills.some(f=>f.action==='close'&&f.reason==='manual_external');
    const open=expanded.has(String(row.id));
    const entry=row.opened_at?`<strong>${MarketDisplay.priceMarkup(row.entry_price)}</strong><small>${time(row.opened_at)}</small>`:'开仓记录缺失';
    const exit=row.closed_qty?`<strong>${MarketDisplay.priceMarkup(row.exit_price)}</strong><small>${time(row.closed_at||row.last_exit_at)}</small>`:'—';
    const floating=row.status==='open'?`<small>浮动 <span class="${sign(row.floating_pnl_usd)}">${money(row.floating_pnl_usd)}</span></small>`:'';
    const costs=[`手续费 ${num(row.fee_usd,4)}`,row.slippage_usd?`滑点 ${num(row.slippage_usd,4)}`:'',
      PositionFunding.settled(row)].filter(Boolean);
    const detailRows=fills.map(fill=>`<li class="live-review-fill">
      <div class="live-review-fill-event"><strong>${actionLabels[fill.action]||'待核对'}</strong><small>${time(fill.at)}</small></div>
      <div><small>数量</small>${num(fill.quantity)}</div>
      <div><small>价格</small>${MarketDisplay.priceMarkup(fill.price)}</div>
      <div><small>手续费</small>${num(fill.fee,4)}</div>
      <div><small>净额</small><span class="${sign(fill.pnl)}">${money(fill.pnl)}</span></div>
      <div class="live-review-order"><small>订单</small>${esc(fill.order_id||'—')}</div>
    </li>`).join('');
    return `<tr class="live-review-position" role="row">
      <td class="live-review-instrument" role="cell"><strong>${esc(row.symbol||'—')}</strong><span class="live-review-side">${row.side==='long'?'多':row.side==='short'?'空':'—'}</span>
        <small>${esc(row.strategy||'—')} · ${esc(row.account_id||'—')} · ${esc(String(row.exchange||'').toUpperCase())}</small></td>
      <td class="live-review-state" role="cell"><span class="live-review-status ${row.status==='open'?'is-open':''}">${statusLabels[row.status]||statusLabels.incomplete}</span>${externalClose?'<small>外部手动平仓</small>':''}</td>
      <td class="live-review-entry" role="cell" data-label="开仓">${entry}</td>
      <td class="live-review-exit" role="cell" data-label="平仓">${exit}</td>
      <td class="live-review-quantity" role="cell" data-label="已平 / 开仓数量"><strong>${num(row.closed_qty)} / ${num(row.opened_qty||null)}</strong>${row.remaining_qty>0?`<small>剩余 ${num(row.remaining_qty)}</small>`:''}</td>
      <td class="live-review-pnl" role="cell" data-label="已实现净盈亏（USD）"><strong class="${sign(row.net_pnl_usd)}">${money(row.net_pnl_usd)}</strong>${floating}</td>
      <td class="live-review-action" role="cell"><button type="button" class="btn btn-sm live-review-toggle" data-review-toggle="${esc(String(row.id))}" aria-expanded="${open}" aria-controls="live-review-detail-${index}">${open?'收起':'展开'} ${fills.length} 笔</button></td>
    </tr><tr class="live-review-detail" role="row" id="live-review-detail-${index}" ${open?'':'hidden'}><td colspan="7" role="cell">
      <div class="live-review-costs">${esc(costs.join(' · '))}${row.source==='engine'?' · 按成交重建':''}</div>
      <ol class="live-review-fills">${detailRows}</ol>
    </td></tr>`;
  }).join('');
  if(tbody.innerHTML!==rows)tbody.innerHTML=rows;
  tbody.dataset.hasData='1';
}

async function loadLiveTradeReview(){
const opts=arguments[0]||{};
const showLoading=opts.showLoading!==false;
const force=!!opts.force;
const minIntervalMs=Math.max(0,Number(opts.minIntervalMs||0));
const now=Date.now();
const hours=Math.max(1,Math.min(24*365,Number(document.getElementById('live-review-hours')?.value||168)));
const strategy=String(document.getElementById('live-review-strategy')?.value||'').trim();
const reqKey=`${hours}|${strategy}`;
if(!force&&loadLiveTradeReview._inflight&&loadLiveTradeReview._inflightKey===reqKey){
  return loadLiveTradeReview._inflight;
}
if(!force&&minIntervalMs>0&&loadLiveTradeReview._lastReqKey===reqKey&&now-Number(loadLiveTradeReview._lastSuccessAt||0)<minIntervalMs){
  return;
}
const tbody=document.getElementById('live-review-tbody');
const hadStableData=!!(tbody&&tbody.dataset.hasData==='1'&&loadLiveTradeReview._lastReqKey===reqKey);
if(!hadStableData&&tbody){
  loadLiveTradeReview._lastReqKey=null;
  tbody._reviewSnapshot=null;
  tbody.dataset.hasData='';
  tbody.innerHTML=showLoading?'<tr><td colspan="7">加载中...</td></tr>':'';
  document.getElementById('live-review-summary').textContent='';
  state.liveReview=null;
  renderStrategyOverview();
}
const requestId=Symbol();
loadLiveTradeReview._requestId=requestId;
const task=(async()=>{
  try{
    let ep=`/trading/analytics/live-trade-review?hours=${hours}&limit=200&by_position=true`;
    if(strategy)ep+=`&strategy=${encodeURIComponent(strategy)}`;
    const fetchReview=()=>api(ep,{timeoutMs:15000});
    const d=hours===168&&!strategy&&!force
      ?await runSummaryTaskSingleFlight('dashboardMirrorReview',fetchReview,{reuseLastResult:true,maxAgeMs:15000})
      :await fetchReview();
    if(loadLiveTradeReview._requestId!==requestId)return;
    if(!Array.isArray(d?.positions)){
      throw new Error(Array.isArray(d?.items)?'当前 Web 服务尚未加载仓位复盘接口':'服务暂未返回仓位复盘数据');
    }
    renderLiveTradeReview(d,hours,strategy);
    loadLiveTradeReview._lastSuccessAt=Date.now();
    loadLiveTradeReview._lastReqKey=reqKey;
  }catch(e){
    if(loadLiveTradeReview._requestId!==requestId)return;
    if(!hadStableData){
      state.liveReview={label:'实盘已平仓净盈亏',note:'复盘加载失败'};
      renderStrategyOverview();
      if(tbody)tbody.innerHTML=`<tr><td colspan="7">复盘记录加载失败: ${esc(e.message)}</td></tr>`;
    }else{
      if(tbody._reviewSnapshot!==null){
        tbody._reviewSnapshot=null;
        state.liveReview.note=[state.liveReview.note,'刷新失败，保留上次结果'].filter(Boolean).join(' · ');
        document.getElementById('live-review-summary').insertAdjacentHTML('beforeend','<div class="live-review-summary-note">刷新失败，保留上次结果</div>');
        renderStrategyOverview();
      }
      console.warn('live trade review refresh failed:',e);
    }
  }
})();
loadLiveTradeReview._inflightKey=reqKey;
loadLiveTradeReview._inflight=task;
try{
  await task;
}finally{
  if(loadLiveTradeReview._inflight===task)loadLiveTradeReview._inflight=null;
}
}

function positionCloseKey(p){return[String(p.exchange||''),String(p.symbol||''),String(p.side||''),String(p.account_id||''),String(p?.metadata?.source||'local')].join('|');}
async function closePositionFromRow(btn){
try{
  if(!btn)return;
  const p={
    exchange:String(btn.dataset.exchange||'').trim(),
    symbol:String(btn.dataset.symbol||'').trim(),
    side:String(btn.dataset.side||'').trim(),
    account_id:String(btn.dataset.accountId||'').trim()||undefined,
    source:String(btn.dataset.source||'').trim()||'local',
    quantity:Number(btn.dataset.quantity||0)||undefined
  };
  const key=[p.exchange,p.symbol,p.side,p.account_id||'',p.source||'local'].join('|');
  if(state.closingPositions[key])return;
  const sideText=p.side==='long'?'多':(p.side==='short'?'空':p.side);
  const srcText=p.source==='exchange_live'?'交易所实盘持仓':'系统持仓';
  if(!confirm(`确认一键平仓？\n${p.exchange} ${p.symbol} ${sideText}\n${[p.account_id,btn.dataset.strategy].filter(Boolean).join(' · ')||srcText}`))return;
  state.closingPositions[key]=true;
  btn.disabled=true;
  btn.textContent='平仓中...';
  const resp=await api('/trading/positions/close',{method:'POST',timeoutMs:45000,body:JSON.stringify(p)});
  notify(`已提交平仓: ${p.symbol} (${sideText})`);
  await Promise.allSettled([loadPositions(),loadOrders(),loadStats(),loadBalances()]);
  const out=document.getElementById('order-output');
  if(out && resp) out.textContent=JSON.stringify(resp,null,2);
}catch(e){
  notify(`平仓失败: ${e.message}`,true);
}finally{
  try{
    if(btn){
      const p={
        exchange:String(btn.dataset.exchange||'').trim(),
        symbol:String(btn.dataset.symbol||'').trim(),
        side:String(btn.dataset.side||'').trim(),
        account_id:String(btn.dataset.accountId||'').trim()||'',
        source:String(btn.dataset.source||'').trim()||'local',
      };
      const key=[p.exchange,p.symbol,p.side,p.account_id,p.source].join('|');
      delete state.closingPositions[key];
      state.positionStructure=null;
    }
  }catch{}
  loadPositions().catch(()=>{});
}
}
function setMetric(el,text){if(el&&el.textContent!==text)el.textContent=text;}
function renderAccountMarks(){
  const d=state.accountDisplay;
  if(!d)return;
  const {balance,activeUsd,pnl,stale}=d;
  // Cash and available margin always come from REST. Only floating P&L is marked between snapshots.
  const delta=state.wsConnected&&!stale&&pnl!=null?PositionMarks.accountDelta(balance):null;
  const value=pnl==null?null:pnl+(delta??0);
  let display=value;
  const note=document.getElementById('position-funding-total');
  if(note){
    const positions=state.positions||[];
    const visible=balance.mode==='live'&&state.positionSnapshot?.mode==='live'&&!state.positionReadFailed;
    const text=visible?[PositionFunding.total(positions),!stale&&PositionFunding.upcoming(positions)].filter(Boolean).join(' · '):'';
    const cash=text&&!stale&&value!=null&&positions.length===balance.live_position_count
      ?PositionFunding.matchedCash(positions,balance.live_mark_basis):null;
    if(cash!=null)display=value+cash;
    setMetric(document.getElementById('pnl-label'),cash!=null?'持仓盈亏（含资金费）':'持仓浮盈亏');
    note.hidden=!text;
    note.title='交易所浮盈亏单列。已入账资金费已反映在钱包余额，账户估值不重复加减。';
    setMetric(note,cash!=null?`浮盈亏 ${fmt(value)} U · ${text}`:text);
  }
  const p=document.getElementById('total-pnl');
  setMetric(document.getElementById('active-account-value'),Number.isFinite(activeUsd)?fmt(activeUsd):'--');
  setMetric(document.getElementById('pnl-source'),delta!=null?'标记价估算':'');
  setMetric(p,display==null?'—':fmt(display));
  if(p)p.className=`value ${display==null?'':display>=0?'positive':'negative'}`.trim();
  updateSnapshotAge();
}
function updateSnapshotAge(){
  const d=state.accountDisplay;
  if(!d)return;
  const rows=Object.values(d.balance.exchanges||{}).filter(r=>r.connected);
  const age=Math.max(0,Math.floor((Date.now()-Number(d.balance.snapshot_ms))/1000+Math.max(0,...rows.map(r=>Number(r.cache_age_sec)||0))));
  const stale=d.stale||age>30||rows.some(r=>r.warning)||Object.values(d.balance.exchanges||{}).some(r=>r.live_mirrors?.length&&!r.connected);
  const ageEl=document.getElementById('balance-age');
  setMetric(ageEl,Number.isFinite(age)?`${stale?'缓存 · ':''}${age}s 前`:'待同步');
  if(ageEl)ageEl.title='资金快照时间，含已连接账户中最久的缓存；非可用余额实时推送';
}
function positionValue(value){return value!=null&&Number.isFinite(Number(value))?mirrorMoneyFormat.format(Math.abs(Number(value))):'—';}
function positionStrategyLabel(p){
  if(p.source!=='live_mirror')return p.strategy||'';
  if(p.mirror==='positioning')return 'Positioning';
  return p.strategy||p.mirror||'实盘镜像';
}
function positionCheckLabel(p,now=Date.now()){
  if(p.position_mismatch)return '仓位不一致 · 待核对';
  const checked=Date.parse(p.position_checked_at);
  if(!(checked>=Date.parse(p.opened_at))||checked>now+5000)return '等待交易所核对';
  return (now-checked>90000?'核对延迟 · 上次 ':'仓位核对 ')+fmtDateTime(p.position_checked_at);
}
function renderPositionMarks(){
  const t=document.getElementById('positions-tbody');
  if(!t||!state.positionSnapshot||t.rows.length!==state.positions.length||state.positionReadFailed)return;
  let total=Number(state.positionSnapshot.stats?.total_value), marked=0;
  state.positions.forEach((p,i)=>{
    const cells=t.rows[i].cells;
    if(cells.length<8)return;
    const mirror=p.source==='live_mirror',unvalued=mirror&&p.pnl_valued===false;
    if(mirror)setMetric(cells[1].querySelector('[data-position-check]'),positionCheckLabel(p));
    const projection=state.wsConnected?PositionMarks.project(p,state.positionSnapshot.mode):null;
    const price=unvalued?null:projection?.price??p.current_price;
    const pnl=unvalued?null:projection?.pnl??p.unrealized_pnl;
    if(projection){total+=projection.value-Number(p.value);marked++;}
    const priceCell=cells[4],pnlCell=cells[6];
    if(priceCell.dataset.price!==String(price)){
      priceCell.dataset.price=String(price);
      priceCell.innerHTML=liveMirrorPrice(price);
    }
    priceCell.title=projection?(state.positionSnapshot.mode==='live'?'合约标记价':'最新成交价'):'持仓快照';
    setMetric(cells[5],positionValue(projection?.value??p.value));
    setMetric(pnlCell.querySelector('[data-position-net]'),mirror?liveMirrorPnl(pnl):pnl==null?'—':fmt(pnl));
    setMetric(pnlCell.querySelector('[data-settled]'),PositionFunding.settled(p));
    const forecast=pnlCell.querySelector('[data-forecast]');
    const now=Date.now();
    setMetric(forecast,PositionFunding.next(p,now,pnl));
    if(forecast)forecast.style.color=PositionFunding.impact(p,now,pnl)?.alert?'var(--warning, #d97706)':'';
    pnlCell.className=pnl==null?'':Number(pnl)>=0?'positive':'negative';
    pnlCell.title=(mirror?'账本持仓净盈亏，已扣入场费':'持仓盈亏')+(Number.isFinite(p.funding_usd)?' · 含已结资金费':'')
      +(p.funding_pending?' · 资金费待核对':'')+(p.funding_asof_ms?' · 核对至 '+fmtAxisDateTime(p.funding_asof_ms):'')
      +(projection?' · 行情估算':p.marked_at?` · 估值 ${fmtAxisDateTime(p.marked_at)}`:'')+' · 下期预估未计入';
  });
  setMetric(document.getElementById('positions-total-value'),positionValue(total));
  setMetric(document.getElementById('positions-age'),marked?`行情估算 ${marked}/${state.positions.length}`:'持仓快照');
}
let marksFrame=0;
function scheduleMarks(){
  if(marksFrame||document.hidden)return;
  marksFrame=requestAnimationFrame(()=>{
    marksFrame=0;
    const tab=getActiveTabName();
    if(tab==='trading')renderPositionMarks();
    if(tab==='dashboard')renderAccountMarks();
    if(tab==='strategies')renderStrategyMarks();
  });
}
async function loadPositions({preview=false}={}){return runRequestSingleFlight('positions',async()=>{
  const t=document.getElementById('positions-tbody');
  try{
    const resp=await api(preview?'/trading/positions?preview=true':'/trading/positions',{timeoutMs:TRADING_POSITIONS_TIMEOUT_MS});
    if(resp.mode&&state._systemStatusLast?.trading_mode&&resp.mode!==state._systemStatusLast.trading_mode)return;
    const previousMirrors=(state.positions||[]).filter(p=>p.source==='live_mirror');
    state.positionSnapshot=resp;
    state.positions=resp.positions||[];
    if(getActiveTabName()==='trading'&&previousMirrors.some(old=>!state.positions.some(p=>
      p.source==='live_mirror'&&p.mirror===old.mirror&&p.account_id===old.account_id&&p.symbol===old.symbol
      &&p.side===old.side&&p.opened_at===old.opened_at))){
      void loadLiveTradeReview({showLoading:false,force:true});
    }
    state.positionReadFailed=false;
    if(getActiveTabName()==='dashboard')renderAccountMarks();
    if(!t)return;
    // Keep the same row and action button while only mark, value and P&L change.
    const structure=JSON.stringify([resp.mode,state.positions.map(p=>[positionCloseKey(p),p.quantity,p.entry_price,p.strategy,p.mirror,p.source,!!state.closingPositions[positionCloseKey(p)]])]);
    if(state.positionStructure!==structure){
      t.innerHTML=state.positions.map(p=>{
        const source=p?.metadata?.source||'local';
        const busy=!!state.closingPositions[positionCloseKey(p)];
        const owner=positionStrategyLabel(p);
        const check=p.source==='live_mirror'?'<small style="display:block" data-position-check></small>':'';
        const sideText=p.side==='long'?'多':p.side==='short'?'空':(p.side||'-');
        const sourceTag=source==='exchange_live'?'<span class="status-badge" style="margin-left:6px;background:var(--neutral);">实盘同步</span>':'';
        return `<tr><td>${esc(p.exchange||'-')} ${esc(p.symbol)}${sourceTag}</td><td class="u-hint">${esc(p.account_id||'—')}${owner?`<strong style="display:block" title="${esc(p.strategy||owner)}">${esc(owner)}</strong>`:''}${check}</td><td>${esc(sideText)}</td>`
          +`<td>${liveMirrorPrice(p.entry_price)}</td><td></td><td></td><td><span data-position-net></span><small class="u-hint" style="display:block" data-settled></small><small class="u-hint" style="display:block" data-forecast></small></td>`
          +`<td><button class="btn btn-danger btn-sm" ${busy?'disabled':''} onclick="closePositionFromRow(this)" data-exchange="${esc(p.exchange||'')}" data-symbol="${esc(p.symbol||'')}" data-side="${esc(p.side||'')}" data-account-id="${esc(String(p.account_id||''))}" data-strategy="${esc(owner)}" data-source="${esc(source)}" data-quantity="${Number(p.quantity||0)}">${busy?'平仓中...':'一键平仓'}</button></td></tr>`;
      }).join('')||'<tr><td colspan="8">暂无持仓</td></tr>';
      state.positionStructure=structure;
    }
    if(state.positions.length)renderPositionMarks();
    else{
      setMetric(document.getElementById('positions-total-value'),positionValue(resp.stats?.total_value));
      setMetric(document.getElementById('positions-age'),'');
    }
  }catch(e){
    console.error(e);
    state.positionStructure=null;
    state.positionReadFailed=true;
    if(getActiveTabName()==='dashboard')renderAccountMarks();
    setMetric(document.getElementById('positions-age'),'同步失败 · 等待重试');
    setMetric(document.getElementById('positions-total-value'),'—');
    if(t)t.innerHTML=`<tr><td colspan="8">持仓加载失败：${esc(e.message||'未知错误')}</td></tr>`;
  }
});}
async function loadOrders(){return runRequestSingleFlight('orders',async()=>{try{
state.orders=(await api('/trading/orders?include_history=true&limit=200',{timeoutMs:TRADING_ORDERS_TIMEOUT_MS})).orders||[];
const summaryOrderEl=document.getElementById('open-orders');
if(summaryOrderEl&&resolveRuntimeModeSnapshot({statusMode:normalizeRuntimeMode(state?._systemStatusLast?.trading_mode)})==='live')summaryOrderEl.textContent=state.orders.length;
const t=document.getElementById('orders-tbody');
if(!t)return;
const view=document.getElementById('orders-view-filter')?.value||'all';
const rows=state.orders.filter(o=>{
const s=String(o.strategy||'').trim().toLowerCase();
const isManual=!s||s==='manual';
const isStrategy=!isManual;
if(view==='strategy')return isStrategy;
if(view==='manual')return isManual;
return true;
});
if(!rows.length){t.innerHTML='<tr><td colspan="8">暂无订单</td></tr>';return;}
t.innerHTML=rows.map(o=>{
const strategy=(o.strategy&&String(o.strategy).trim())?String(o.strategy):'manual';
const sourceBadge=strategy==='manual'
?'<span class="status-badge">手动</span>'
:`<span class="status-badge connected">策略</span> ${esc(strategy)}`;
const reason=o.reject_reason?esc(o.reject_reason):'';
const feeUsd=Number(o.paper_fee_usd||0);
const slipBps=Number(o.paper_slippage_bps||0);
const slipUsd=Number(o.paper_slippage_cost_usd||0);
const costMemo=(feeUsd>0||slipBps>0)?`费用:$${feeUsd.toFixed(4)} | 滑点:${slipBps.toFixed(2)}bps ($${slipUsd.toFixed(4)})`:'';
const sl=Number(o.stop_loss||0),tp=Number(o.take_profit||0),trig=Number(o.trigger_price||0),trailPct=Number(o.trailing_stop_pct||0),trailDist=Number(o.trailing_stop_distance||0);
const protectMemo=[
  sl>0?`SL:${MarketDisplay.priceMarkup(sl)}`:'',
  tp>0?`TP:${MarketDisplay.priceMarkup(tp)}`:'',
  trig>0?`触发:${MarketDisplay.priceMarkup(trig)}`:'',
  trailPct>0?`追踪:${(trailPct*100).toFixed(2)}%`:'',
  trailDist>0?`追踪距:${MarketDisplay.priceMarkup(trailDist)}`:''
].filter(Boolean).join(' / ');
const memo=[reason,costMemo,protectMemo].filter(Boolean).join(' | ');
const statusCell=`${mapSide(o.side)}/${mapOrderStatus(o.status)}${reason?`<div class="order-reject-reason">${reason}</div>`:''}`;
return `<tr><td>${esc(o.exchange||'-')} ${esc(o.symbol||'')}</td><td>${sourceBadge}</td><td>${esc(o.account_id||'main')}</td><td>${statusCell}</td><td>${MarketDisplay.priceMarkup(o.price)}</td><td>${Number(o.amount||0)}</td><td>${o.status==='open'?`<button class="btn btn-danger btn-sm" onclick="cancelOrder(${jsArg(o.id)},${jsArg(o.symbol)},${jsArg(o.exchange||'binance')})">撤销</button>`:'<span style="color:var(--text-sub)">--</span>'}</td><td>${memo||'--'}</td></tr>`;
}).join('');
}catch(e){console.error(e);const t=document.getElementById('orders-tbody');if(t)t.innerHTML=`<tr><td colspan="8">订单加载失败：${esc(e.message||'未知错误')}</td></tr>`;}});}
async function loadOpenOrders(){return runRequestSingleFlight('openOrders',async()=>{try{
const payload=await api('/trading/orders?include_history=false&limit=200',{timeoutMs:TRADING_OPEN_ORDERS_TIMEOUT_MS});
const rows=(payload.orders||[]);
const t=document.getElementById('open-orders-tbody');
if(!t)return;
const fb=payload.cache_fallback||{};
const note=fb.used?`<div class="order-reject-reason">使用缓存 ${Number(fb.age_sec||0).toFixed(1)}s：${esc(fb.reason||'交易所暂不可用')}</div>`:(fb.reason?`<div class="order-reject-reason">交易所同步异常：${esc(fb.reason)}</div>`:'');
if(!rows.length){t.innerHTML=`<tr><td colspan="8">暂无当前委托${note}</td></tr>`;return;}
t.innerHTML=rows.map(o=>{
const strategy=(o.strategy&&String(o.strategy).trim())?String(o.strategy):'manual';
const sourceBadge=strategy==='manual'
?'<span class="status-badge">手动</span>'
:`<span class="status-badge connected">策略</span> ${esc(strategy)}`;
const statusCell=`${mapSide(o.side)}/${mapOrderStatus(o.status)}`;
const sl=Number(o.stop_loss||0),tp=Number(o.take_profit||0),trig=Number(o.trigger_price||0),trailPct=Number(o.trailing_stop_pct||0),trailDist=Number(o.trailing_stop_distance||0);
const protect=[
  sl>0?`SL ${MarketDisplay.priceMarkup(sl)}`:'',
  tp>0?`TP ${MarketDisplay.priceMarkup(tp)}`:'',
  trig>0?`触发 ${MarketDisplay.priceMarkup(trig)}`:'',
  trailPct>0?`追踪 ${(trailPct*100).toFixed(2)}%`:'',
  trailDist>0?`追踪距 ${MarketDisplay.priceMarkup(trailDist)}`:''
].filter(Boolean);
const protectCell=protect.length?protect.map(x=>`<div>${x}</div>`).join(''):'--';
return `<tr><td>${esc(o.exchange||'-')} ${esc(o.symbol||'')}</td><td>${sourceBadge}</td><td>${esc(o.account_id||'main')}</td><td>${statusCell}</td><td>${MarketDisplay.priceMarkup(o.price)}</td><td>${Number(o.amount||0)}</td><td>${protectCell}</td><td><button class="btn btn-danger btn-sm" onclick="cancelOrder(${jsArg(o.id)},${jsArg(o.symbol)},${jsArg(o.exchange||'binance')})">撤销</button></td></tr>`;
}).join('')+(note?`<tr><td colspan="8">${note}</td></tr>`:'');
}catch(e){
console.error(e);
const t=document.getElementById('open-orders-tbody');
if(t)t.innerHTML=`<tr><td colspan="8">当前委托加载失败：${esc(e.message||'未知错误')}</td></tr>`;
}});}
function bindOrderView(){
const v=document.getElementById('orders-view-filter'),b=document.getElementById('btn-refresh-orders');
if(v)v.onchange=()=>loadOrders();
if(b)b.onclick=()=>loadOrders();
const bo=document.getElementById('btn-refresh-open-orders');
if(bo)bo.onclick=()=>loadOpenOrders();
}
function bindLiveTradeReview(){
const btn=document.getElementById('btn-refresh-live-review');
const hours=document.getElementById('live-review-hours');
const strategy=document.getElementById('live-review-strategy');
const reviewBody=document.getElementById('live-review-tbody');
reviewBody?.addEventListener('click',event=>{
  const button=event.target.closest('[data-review-toggle]');
  if(!button)return;
  const detail=document.getElementById(button.getAttribute('aria-controls'));
  if(!detail)return;
  const expanded=button.getAttribute('aria-expanded')==='true';
  detail.hidden=expanded;
  button.setAttribute('aria-expanded',String(!expanded));
  button.textContent=button.textContent.replace(/^(展开|收起)/,expanded?'展开':'收起');
});
if(btn)btn.onclick=()=>loadLiveTradeReview({showLoading:true,force:true});
if(hours)hours.onchange=()=>loadLiveTradeReview({showLoading:true,force:true});
if(strategy)strategy.addEventListener('keydown',e=>{
  if(e.key==='Enter'){
    e.preventDefault();
    loadLiveTradeReview({showLoading:true,force:true});
  }
});
}
async function cancelOrder(id,symbol,exchange){
const key=`${exchange||'binance'}:${symbol||''}:${id||''}`;
state.cancelingOrders=state.cancelingOrders||{};
if(state.cancelingOrders[key])return;
if(!confirm(`确认撤销订单？\n${exchange||'binance'} ${symbol||''}\n${id||''}`))return;
state.cancelingOrders[key]=true;
try{
await api(`/trading/order/${encodeURIComponent(id)}?symbol=${encodeURIComponent(symbol)}&exchange=${encodeURIComponent(exchange||'binance')}`,{method:'DELETE'});
notify('订单已撤销');
await Promise.allSettled([loadOrders(),loadOpenOrders(),loadConditionalOrders()]);
}catch(e){notify(`撤销失败: ${e.message}`,true);}
finally{delete state.cancelingOrders[key];}
}

async function switchStrategyRuntimeMode(name,mode,isRunning,sel){
  const revert=mode==='live'?'paper':'live';
  if(isRunning){notify('运行中不可切换模式，请先停止策略',true);if(sel)sel.value=revert;return;}
  if(mode==='live'){
    if(!confirm(`确认把「${name}」切换为【实盘】？\n\n实盘模式会用真实资金下单。强烈建议先把资金占比设到很小（如 0.01）再启动。`)){if(sel)sel.value='paper';return;}
  }
  try{
    await api(`/strategies/${encodeURIComponent(name)}/runtime-mode`,{method:'PUT',timeoutMs:15000,body:JSON.stringify({runtime_mode:mode,confirm_live:mode==='live'})});
    notify(`「${name}」已切换为${mode==='live'?'实盘':'模拟'}模式`);
    await Promise.all([loadStrategies(),loadStrategySummary?.({force:true})].filter(Boolean));
  }catch(e){notify(`切换模式失败: ${e.message}`,true);if(sel)sel.value=revert;}
}
// Live mirrors (core/live_mirror) copy paper trackers' decisions into orders. They run in the ledger daemon, not in the
// strategy pool. A card opens a panel with the account readiness check and the mirror's own controls; going live is
// refused by the server unless every blocking check passes and the confirmation text is typed.
const liveMirrorUI={readiness:{},busy:false,rows:[],records:{},book:{},recordRequests:{}};
const mirrorBookNames={live:'实盘',dry_run:'空跑',demo:'模拟盘'};
const mirrorMoneyFormat=new Intl.NumberFormat('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:2});

function liveMirrorPrice(value){
  return Number(value)>0?MarketDisplay.priceMarkup(value):'—';
}

function liveMirrorPnl(value){
  if(value==null||!Number.isFinite(Number(value)))return '—';
  const visible=Number(Number(value).toFixed(2));
  return `${visible>0?'+':''}${mirrorMoneyFormat.format(visible||0)}`;
}

function liveMirrorCurvePoints(curve, returns=false){
  return (curve||[]).filter(p=>(returns?p.cumulative_return:p.equity)!=null)
    .map(p=>({...p,ms:toMs(p.at),value:returns?Number(p.cumulative_return)*100:Number(p.equity)}))
    .filter(p=>Number.isFinite(p.ms)&&Number.isFinite(p.value))
    .sort((a,b)=>a.ms-b.ms);
}

function liveMirrorRecordsHtml(r,latest){
  const modes=r.books||[];
  const books=modes.length>1?`<div class="mirror-book-toggle" role="group" aria-label="查看账本">${modes.map(m=>`<button type="button" aria-pressed="${m===r.mode}" data-mirror-act="book-${esc(m)}">${esc(mirrorBookNames[m]||m)}</button>`).join('')}</div>`:'';
  const head=`<div class="mirror-section-head"><h4 class="mirror-section-title">资金曲线</h4>${books}</div>`;
  if(r.loading)return `${head}<p class="u-hint mirror-empty" role="status">读取账本…</p>`;
  if(r.error)return `${head}<p class="u-hint mirror-empty" role="status">账本读取失败。<button type="button" class="btn btn-sm" data-mirror-act="records">重试</button></p>`;
  if(!r.exists)return `${head}<p class="u-hint mirror-empty">暂无账本记录</p>`;
  const tone=n=>n>0?'positive':n<0?'negative':'';
  const pnlCell=v=>`<span class="${tone(Number(v))}">${liveMirrorPnl(v)}</span>`;
  const waitingMark=Boolean(r.open&&latest?.kind!=='marked');
  const net=r.net_pnl_usdt;
  const hasPnl=latest&&net!=null&&Number.isFinite(net)&&(r.closed>0||latest.kind==='marked');
  const summary=r.mode==='live'?`<div class="mirror-equity-summary"><strong>${r.capital_usdt==null?'等待子账户权益':`${mirrorMoneyFormat.format(r.capital_usdt)} <small>USDT</small>`}</strong>`
    +`${r.return_pct!=null?`<span data-live-return class="${tone(r.return_pct)}" title="按每笔开仓资金占比加权后连乘的策略收益率，不等于子账户权益变化；金额盈亏看累计净盈亏 USDT">仓位加权复合收益 ${liveMirrorPnl(r.return_pct)}%</span>`:r.open?'<span class="u-hint">复合收益待估值</span>':''}`
    +`${r.realized_usdt!=null?`<span class="${tone(r.realized_usdt)}">累计已平仓 ${reviewMoney(r.realized_usdt)} USDT</span>`:''}`
    +`${net!=null?`<span data-live-net class="${tone(net)}" title="已平仓净盈亏加当前未平仓估值；不含账户转入转出或其他非镜像交易">累计净盈亏 ${liveMirrorPnl(net)} USDT</span>`:r.open?'持仓待估值':''}`
    +`${r.account_value_at?`<time class="u-hint" datetime="${esc(r.account_value_at)}">子账户权益 · ${esc(fmtAxisDateTime(r.account_value_at))}</time>`:''}</div>`
    :latest?`<div class="mirror-equity-summary"><strong>${mirrorMoneyFormat.format(latest.value)} <small>USDT</small></strong>`
    +`${hasPnl?`<span class="${tone(net)}" title="累计策略净盈亏，含持仓估值">${liveMirrorPnl(net)} (${liveMirrorPnl(r.return_pct)}%)</span>`:''}`
    +`${waitingMark?'<span class="u-hint">已结算资金 · 持仓待估值</span>':`<time class="u-hint" datetime="${esc(latest.at)}">${latest.kind==='marked'?'估值':'截至'} ${esc(fmtAxisDateTime(latest.at))}</time>`}</div>`:'';
  const statusName={open:'持仓',closed:'已平',missed:'未跟上',void:'作废',pending:'待开'};
  const reasonName={time:'到期',stop:'止损',mode_switch:'切换模式',manual_flatten:'手动平仓',manual_external:'外部手动平仓',paper_closed:'跟纸面平',
    late:'超过入场时限',below_min_size:'低于最小下单量',gross_cap:'超出总敞口',max_open_legs:'超出最多持仓',symbol_busy:'同币已有持仓',
    account_symbol_conflict:'同账户其他镜像持有该币',kill_switch:'总开关停',paused:'暂停开新仓',draining:'退出实盘中',
    partial_fill:'部分成交',net_below_min:'净额低于最小下单额',paper_did_not_open:'纸面没开'};
  const why=code=>{const text=String(code||'');if(text.startsWith('halted:'))return '停开新仓';return reasonName[text.split(':')[0]]||text;};
  const when=v=>esc(fmtAxisDateTime(v)||'—');
  const pair=t=>`<b>${esc(t.symbol)}</b> <span class="${t.side==='多'?'positive':'negative'}">${esc(t.side)}</span>`;
  const trades=r.trades||[];
  const fills=trades.filter(t=>t.status==='open'||t.status==='closed').map(t=>{
    const open=t.status==='open';
    const reason=open?'':why(t.exit_reason);
    const funding=PositionFunding.settled(t);
    const fundingLine=(funding?`<small class="u-hint" style="display:block">${esc(funding)}</small>`:'')
      +(open?`<small data-forecast class="u-hint" style="display:block">${esc(PositionFunding.next(t))}</small>`:'')
      +(PositionFunding.entry(t)?`<small class="u-hint" style="display:block">${esc(PositionFunding.entry(t))}</small>`:'');
    return `<tr role="row"${open&&t.leg_id!=null?` data-leg="${esc(t.leg_id)}"`:""}><td role="cell">${when(t.exit_at||t.entry_at)}</td><td role="cell">${pair(t)}</td><td role="cell">${open?'持仓':'已平'}${reason?` <small class="u-hint">· ${esc(reason)}</small>`:''}</td>`
      +`<td role="cell" class="num" data-label="入场价">${liveMirrorPrice(t.entry_price)}</td><td role="cell" class="num" data-label="${open?'标记价':'出场价'}">${liveMirrorPrice(open?t.mark_price:t.exit_price)}</td><td role="cell" class="num" data-label="净盈亏 USDT">${pnlCell(t.pnl)}${fundingLine}</td></tr>`;
  }).join('');
  const signals=trades.filter(t=>t.status!=='open'&&t.status!=='closed').map(t=>`<tr><td>${when(t.planned_open)}</td><td>${pair(t)}</td><td>${esc(statusName[t.status]||t.status)}</td><td>${esc([why(t.miss_reason),PositionFunding.entry(t)].filter(Boolean).join(' · ')||'—')}</td></tr>`).join('');
  const orders=(r.orders||[]).map(o=>`<tr><td>${when(o.at)}</td><td>${esc(o.symbol)}</td><td>${esc(o.side)}${o.reduce_only?'（只减仓）':''}</td><td class="num">${esc(String(o.qty))}</td><td class="num">${liveMirrorPrice(o.price)}</td><td class="num">${Number(o.fee).toFixed(4)}</td></tr>`).join('');
  const table=(columns,rows,fills=false)=>`<div class="mirror-table-wrap"><table role="table" class="mirror-trades${fills?' mirror-fills':''}"><thead><tr>${columns}</tr></thead><tbody role="rowgroup">${rows}</tbody></table></div>`;
  const actual=latest?'<div class="mirror-curve" data-mirror-curve="amount" aria-label="实际资金曲线"></div>'
    :`<p class="u-hint mirror-empty">${r.mode==='live'?'等待交易所子账户权益快照':'暂无可绘制的资金记录'}</p>`;
  const comparison=r.mode==='live'&&r.virtual_curve?.length
    ?'<h4 class="mirror-section-title">无追加资金收益 · 实盘与纸盘</h4><div class="mirror-curve" data-mirror-curve="return" aria-label="无追加资金收益与纸盘对比"></div>':'';
  return `${head}${summary}${actual}${comparison}`
    +(fills?`<h4 class="mirror-section-title mirror-trades-title">交易记录</h4>${table('<th>时间</th><th>交易对</th><th>状态</th><th class="num">入场价</th><th class="num">出场 / 标记价</th><th class="num">净盈亏 USDT</th>',fills,true)}`:'<p class="u-hint mirror-empty">暂无成交</p>')
    +(signals?`<details class="ui-disclosure mirror-extra" data-mirror-record-section="signals"><summary>未成交信号</summary>${table('<th>计划入场</th><th>交易对</th><th>状态</th><th>原因</th>',signals)}</details>`:'')
    +(orders?`<details class="ui-disclosure mirror-extra" data-mirror-record-section="orders"><summary>成交订单</summary>${table('<th>时间</th><th>交易对</th><th>方向</th><th class="num">数量</th><th class="num">成交均价</th><th class="num">手续费</th>',orders)}</details>`:'');
}

function drawLiveMirrorCurve(box,series,returns=false){
  if(!box||!series.length)return;
  if(typeof Plotly==='undefined'){box.innerHTML='<p class="u-hint">图表组件暂不可用</p>';return;}
  const css=getComputedStyle(document.documentElement);
  const color=css.getPropertyValue('--accent').trim();
  const grid=css.getPropertyValue('--border-subtle').trim(),text=css.getPropertyValue('--text-sub').trim();
  const kinds={start:'收益基准',entry:'入场',closed:'已结算',marked:'含持仓浮盈',account:'子账户权益',as_of:'已结算'};
  const first=series[0].points[0].value;
  const flat=series.every(s=>s.points.every(p=>p.value===first));
  const pad=Math.max(Math.abs(first)*0.002,0.01);
  const traces=series.map(({name,points,paper})=>({name,type:'scatter',mode:points.length<=24?'lines+markers':'lines',
    x:points.map(p=>klineShanghaiAxisIso(p.ms)),y:points.map(p=>p.value),
    customdata:points.map(p=>[fmtAxisDateTime(p.at),kinds[p.kind]||'资金',esc(p.symbol||'')]),
    line:{color:paper?'#45c9ac':color,width:2,shape:paper?'hv':'linear'},marker:{size:4},
    hovertemplate:`%{customdata[0]}<br>%{y:,.2f}${returns?'%':' USDT'}<br>%{customdata[1]} %{customdata[2]}<extra>%{fullData.name}</extra>`}));
  const layout={margin:{l:58,r:16,t:12,b:38},paper_bgcolor:'transparent',plot_bgcolor:'transparent',showlegend:returns,
    legend:{orientation:'h',y:1.02,yanchor:'bottom'},
    font:{color:text,size:11},xaxis:plotlyTimeAxis({showgrid:false,tickangle:0,automargin:true,nticks:box.clientWidth<480?3:8}),
    yaxis:{gridcolor:grid,tickformat:',.2f',ticksuffix:returns?'%':'',automargin:true,zeroline:returns,
      ...(flat?{range:[first-pad,first+pad]}:{})}};
  Plotly.react(box,MarketDisplay.curveSeries(traces),MarketDisplay.curveLayout(layout,box),{displayModeBar:false,responsive:true}).catch(()=>{
    if(box.isConnected){clearPlotlyHost(box);box.innerHTML='<p class="u-hint">资金曲线暂无法绘制</p>';}
  });
}

function renderLiveMirrorRecords(box,r){
  const expanded=new Set(Array.from(box.querySelectorAll('[data-mirror-record-section][open]'),el=>el.dataset.mirrorRecordSection));
  box.querySelectorAll('[data-mirror-curve]').forEach(clearPlotlyHost);
  const points=liveMirrorCurvePoints(r.curve);
  const last=points.at(-1),updated=toMs(r.updated_at);
  if(r.mode!=='live'&&last&&r.open===0&&updated>last.ms)points.push({...last,at:r.updated_at,ms:updated,kind:'as_of'});
  box.innerHTML=liveMirrorRecordsHtml(r,points.at(-1));
  for(const el of box.querySelectorAll('[data-mirror-record-section]'))el.open=expanded.has(el.dataset.mirrorRecordSection);
  drawLiveMirrorCurve(box.querySelector('[data-mirror-curve="amount"]'),points.length?[{name:r.mode==='live'?'子账户实际权益':'账本权益',points}]:[]);
  const comparison=[
    {name:'实盘 · 无追加资金',points:liveMirrorCurvePoints(r.virtual_curve,true)},
    {name:'纸盘 · 对应信号',points:liveMirrorCurvePoints(r.paper_curve,true),paper:true},
  ].filter(s=>s.points.length);
  drawLiveMirrorCurve(box.querySelector('[data-mirror-curve="return"]'),comparison,true);
}

function applyLiveMirrorRecords(card,records){
  const name=card.dataset.mirror,viewMode=liveMirrorUI.book[name]||card.dataset.mode;
  if(records.mode!==viewMode)return;
  const previous=liveMirrorUI.records[name];
  if(records.error&&previous?.mode===viewMode&&previous.exists)return;
  if(previous?.mode===viewMode&&toMs(records.updated_at)<toMs(previous.updated_at))return;
  liveMirrorUI.records[name]=records;
  scheduleMarks();
  const box=card.querySelector('[data-mirror-records]');
  const differs=['mode','exists','error','capital_usdt','account_value_at','return_pct','journal_seq','marked_at','realized_usdt','net_pnl_usdt','open','closed','open_funding_usd','funding_pending']
    .some(key=>previous?.[key]!==records[key])||previous?.paper_curve?.at(-1)?.cumulative_return!==records.paper_curve?.at(-1)?.cumulative_return;
  if(differs||!box.querySelector('[data-mirror-curve]'))renderLiveMirrorRecords(box,records);
}

async function loadLiveMirrorRecords(pool,name){
  const card=pool.querySelector(`.live-mirror-card[data-mirror="${CSS.escape(name)}"]`);
  if(!card)return;
  const box=card.querySelector('[data-mirror-records]');
  const mode=liveMirrorUI.book[name]||card.dataset.mode;
  const previous=liveMirrorUI.records[name];
  const books=[...new Set([...(previous?.books||[]),card.dataset.mode,mode])];
  const request={};
  liveMirrorUI.recordRequests[name]=request;
  if(previous?.mode!==mode||!box.querySelector('[data-mirror-curve]'))renderLiveMirrorRecords(box,{mode,books,loading:true});
  let records;
  try{
    records=await api(`/strategies/live-mirrors/${encodeURIComponent(name)}/records?mode=${encodeURIComponent(mode)}`);
  }catch{
    records={mode,books,error:true};
  }
  if(liveMirrorUI.recordRequests[name]!==request||!box.isConnected)return;
  applyLiveMirrorRecords(card,records);
  refreshStrategyBoard();
}
async function liveMirrorCall(ep,opt={}){
  const r=await fetch(`${API_BASE}${ep}`,{method:opt.method||'GET',headers:{'Content-Type':'application/json'},body:opt.body?JSON.stringify(opt.body):undefined});
  let d={};try{d=await r.json();}catch(_){d={};}
  return {ok:r.ok,status:r.status,data:d};
}
function liveMirrorErrorText(res){
  const det=res?.data?.detail;
  if(det&&typeof det==='object'){
    if(det.error==='not_ready')return '实盘条件没有全部通过，见下面的检查结果';
    if(det.error==='book_not_flat')return det.message||'先平掉持仓再切换模式';
    if(det.error==='confirmation_text_mismatch')return '确认文字不对，没有切换';
    return det.message||det.error||`请求失败(${res.status})`;
  }
  return typeof det==='string'?det:`请求失败(${res?.status})`;
}
function liveMirrorChecks(rd){
  if(!rd)return '';
  const icon=c=>c.ok===true?'✅':c.ok===false?'❌':'❔';
  const rows=(rd.checks||[]).map(c=>`<div class="list-item" style="padding:4px 0;"><span>${icon(c)} ${esc(c.label)}${c.blocking?'':'（建议）'}</span><span class="u-hint">${esc(c.detail)}</span></div>`).join('');
  return `<p><b>${rd.ready?'✅ 条件通过：仪表盘切到实盘时这个镜像一起切':'❌ 条件没通过：仪表盘切到实盘时这个镜像留在空跑'}</b> <span class="u-hint">检查于 ${esc(rd.checked_at||'')}</span></p>${rows}`;
}
function liveMirrorDetail(m,controlsOpen){
  const rules=(m.rule||[]).filter(r=>r.label!=='模式').map(r=>`<dt>${esc(r.label)}</dt><dd>${esc(r.text)}</dd>`).join('');
  const context=[mirrorBookNames[m.mode],m.account_label||m.account].filter(Boolean).join(' · ');
  const capitalControl=m.account_equity_pct!=null
    ?`<span class="u-hint">合约钱包余额 × ${esc(String(m.account_equity_pct))}% · ${m.capital_usdt==null?'等待读取余额':`${esc(String(m.capital_usdt))} USDT`}</span>`
    :`<label class="u-hint">策略资金 <input type="number" min="0.01" step="0.01" value="${esc(String(m.capital_usdt??''))}" data-mirror-capital> USDT</label><button type="button" class="btn btn-sm" data-mirror-act="capital">保存资金</button>`;
  const controls=`<div class="mirror-controls">`
    +capitalControl
    +(m.pending_account_equity_pct!=null?`<span class="u-hint">待确认 · 合约钱包余额 × ${esc(String(m.pending_account_equity_pct))}%</span>`:'')
    +`<button type="button" class="btn btn-sm" data-mirror-act="${m.paused?'unpause':'pause'}">${m.paused?'恢复开新仓':'暂停开新仓'}</button>`
    +`${m.halt?'<button type="button" class="btn btn-sm" data-mirror-act="resume">解除停开新仓</button>':''}`
    +`${m.account?'<button type="button" class="btn btn-sm" data-mirror-act="check">检查实盘条件</button>':''}`
    +`<button type="button" class="btn btn-danger btn-sm" data-mirror-act="flatten">平掉全部持仓</button></div>`;
  return `<div class="live-mirror-detail"><div data-mirror-records></div>`
    +`<details class="ui-disclosure mirror-settings" data-mirror-controls${controlsOpen?' open':''}><summary>规则与管理</summary>`
    +`<div class="ui-disclosure-body"><p class="u-hint">${esc(context)}</p>${controls}`
    +`<p class="u-hint" data-mirror-msg role="status"></p><div data-mirror-checks>${liveMirrorChecks(liveMirrorUI.readiness[m.name])}</div>`
    +`${rules?`<dl class="mirror-rules">${rules}</dl>`:''}</div></details></div>`;
}
// ---- Strategy tab: one board for everything that runs (tracker strategies run by the mirror executor, engine
// strategies from the pool), a detail panel for the selected one, the engine pool folded below. -------------------
const strategyBoard={rows:[],selected:null,bound:false,received:0,summaryAt:0,request:0};
function strategyBoardRows(){
  const summary=state.summary||{},perf=summary.strategy_performance||{};
  const rows=[];
  (liveMirrorUI.rows||[]).filter(m=>m.enabled||m.draining).forEach(m=>{
    const key=`mirror:${m.name}`,current=liveMirrorUI.records[m.name];
    const viewingCurrent=key===strategyBoard.selected&&(liveMirrorUI.book[m.name]||m.mode)===m.mode&&current?.mode===m.mode;
    const useDetail=viewingCurrent&&current.exists&&!(toMs(current.updated_at)<toMs(m.updated_at))
      &&!(Number(current.journal_seq)<Number(m.journal_seq));
    const snapshot=useDetail?current:m;
    const capital=m.mode==='live'?(useDetail?current.capital_usdt:m.account_value_usdt):m.capital_usdt;
    const capitalAt=useDetail?current.account_value_at:m.account_value_at;
    rows.push({kind:'mirror',key,name:m.name,title:m.title,type:'跟踪器策略',executor:'镜像执行器',mode:m.mode,
      description:m.description,
      account:m.account_label||m.account||'未配账户',capital,capitalAt,ret:snapshot.return_pct,dd:snapshot.max_drawdown_pct,
      pnl:snapshot.net_pnl_usdt,realized:snapshot.realized_usdt,closed:snapshot.closed,open:snapshot.open,status:m.status_label,
      funding:snapshot.open_funding_usd,fundingPending:snapshot.funding_pending,
      basis:snapshot.mark_basis,factor:snapshot.return_factor,received:strategyBoard.received,detail:useDetail,
      stale:!m.runner_active||!!m.blocked||strategyBoard.failed,
      halt:m.halt,paused:m.paused,blocked:m.blocked,draining:m.draining,row:m,error:m.error_active?m.last_error:null});
  });
  (summary.running||[]).filter(s=>s.executor!=='live_mirror').forEach(s=>{
    const mode=s.runtime_mode||s.mode||'paper',saved=perf[s.name];
    const p=saved&&(!saved.mark_mode||saved.mark_mode===mode)?saved:null;
    const stale=(summary.stale_running||[]).some(x=>x.strategy===s.name);
    rows.push({
    kind:'engine',key:`engine:${s.name}`,name:s.name,title:s.name,type:s.strategy_type||'引擎策略',executor:'引擎策略池',
    description:strategyDescription(s.description||p?.description),
    mode,account:s.runtime?.account_id||s.account_id||'main',capital:p?.capital_base,
    ret:p?.return_pct,dd:p?.max_drawdown_pct,pnl:p?Number(p.realized_pnl||0)+Number(p.unrealized_pnl||0):null,
    funding:p?.open_funding_usd,fundingPending:p?.funding_pending,
    closed:p?.trade_count,open:p?.open_positions,status:stale?'运行延迟':'运行中',row:s,
    basis:p?.mark_basis,received:strategyBoard.summaryAt,stale:stale||strategyBoard.summaryFailed});});
  const order={live:0,demo:1,dry_run:2,paper:3};
  return rows.sort((a,b)=>(order[a.mode]??5)-(order[b.mode]??5)||String(a.title).localeCompare(String(b.title),'zh-CN'));
}
function renderStrategyOverview(){
  const el=document.getElementById('strategy-overview');if(!el)return;
  const summary=state.summary||{},rows=strategyBoard.rows;
  const live=rows.filter(r=>r.mode==='live'),dry=rows.filter(r=>r.mode!=='live');
  const livePnl=live.length&&live.every(r=>Number.isFinite(r.pnl))?live.reduce((s,r)=>s+r.pnl,0):null;
  const review=state.liveReview;
  const closedPnl=review?.net;
  const alerts=rows.filter(r=>r.halt||r.blocked||r.error||r.stale).length;
  const engineReg=Number(summary.registered_count||0),engineRun=rows.filter(r=>r.kind==='engine').length;
  const mode=normalizeRuntimeMode(state?._systemStatusLast?.trading_mode);
  const chip=(label,value,cls='',note='')=>`<div class="strategy-chip ${cls}"><span class="label">${esc(label)}</span><span class="value">${value}</span>${note?`<span class="label">${esc(note)}</span>`:''}</div>`;
  const html=chip('交易模式',mode==='live'?'实盘':mode==='paper'?'模拟盘':'—',mode==='live'?'is-live':'')
    +chip('实盘 / 非实盘策略',`${live.length} / ${dry.length} 个`)
    +chip(review?.label||'实盘已平仓净盈亏（USD）',review?`<span class="${closedPnl>0?'positive':closedPnl<0?'negative':''}">${reviewMoney(closedPnl)}</span>`:'加载中…','',
      review?[review.closed!=null?`实盘复盘 · ${review.closed} 笔`:'',review.note].filter(Boolean).join(' · '):'')
    +chip('运行中实盘累计净盈亏（含持仓）',!live.length?'—':livePnl==null?'待估值':`<span data-running-net class="${livePnl>=0?'positive':'negative'}">${liveMirrorPnl(livePnl)} USDT</span>`)
    +chip('引擎策略池',`运行 ${engineRun} / 已注册 ${engineReg}`)+chip('需要关注',`${alerts} 个`,alerts?'is-warn':'');
  if(el._overviewHTML!==html){
    el.innerHTML=html;el._overviewHTML=html;
    if(typeof scheduleMarks==='function')scheduleMarks();
  }
  const meta=document.getElementById('strategy-engine-pool-meta');
  if(meta)meta.textContent=`按 K 线出信号的策略 · 已注册 ${engineReg} · 运行 ${engineRun} · 可注册 ${(state.availableStrategyTypes||[]).length} 个 · 注册、参数、批量运行、导入导出、下单前 AI 复核`;
}
function renderStrategyBoardTable(){
  const tb=document.getElementById('strategy-board-tbody');if(!tb)return;
  const pct=strategyPct;
  const modeName={live:'实盘',dry_run:'空跑',demo:'模拟盘',paper:'模拟盘'};
  const html=strategyBoard.rows.map(r=>{
    const mode=r.mode==='live'?'<span class="status-badge warning">实盘</span>':`<span class="u-hint">${esc(modeName[r.mode]||r.mode||'—')}</span>`;
    const pnl=Number(r.pnl),pnlTxt=r.pnl!=null&&Number.isFinite(pnl)?`<span data-board-net class="${pnl>=0?'positive':'negative'}">${liveMirrorPnl(pnl)}</span>`:'—';
    const dd=Number(r.dd),ddTxt=r.dd!=null&&Number.isFinite(dd)?`${dd.toFixed(2)}%`:'—';
    const status=r.draining?esc(r.status||'退出实盘中'):r.halt?'<span class="negative">停开新仓</span>':r.blocked?'<span class="negative">未启动</span>':r.paused?'暂停新仓'
      :esc(String(r.status||'').replace(/^(实盘|空跑|模拟盘) · /,''));
    const warn=r.error?` <span class="strategy-board-warn" title="${esc(r.error)}">⚠ 出错</span>`:'';
    const capText=r.capital==null?'—':`${mirrorMoneyFormat.format(r.capital)} USDT`;
    const capTitle=r.capitalAt?`子账户总权益 · ${fmtAxisDateTime(r.capitalAt)}`:'';
    const returnTitle=r.kind==='mirror'&&r.mode==='live'?'按每笔开仓资金占比加权后连乘的策略收益率，不等于子账户权益变化；绝对盈亏看累计净盈亏 USDT':'';
    return `<tr class="strategy-board-row${r.key===strategyBoard.selected?' is-selected':''}" data-strategy-key="${esc(r.key)}" tabindex="0">`
      +`<td class="strategy-board-name"><b>${esc(r.title)}</b>${r.description?`<span class="strategy-description">${esc(r.description)}</span>`:''}</td><td class="u-hint">${esc(r.type)}<br>${esc(r.executor)}</td><td>${mode}</td>`
      +`<td class="u-hint" title="${esc(capTitle)}">${esc(r.account||'—')} · ${capText}</td><td title="${returnTitle}"><span data-board-return>${pct(r.ret)}</span></td><td title="${returnTitle}">${ddTxt}</td>`
      +`<td>${pnlTxt}${r.mode==='live'&&r.open&&(r.fundingPending||r.funding)?`<br><small class="u-hint">${r.fundingPending?'持仓资金费待核对':'持仓资金费 '+reviewMoney(r.funding)}</small>`:''}${r.mode==='live'&&r.realized!=null?`<br><small class="u-hint">累计已平仓 ${reviewMoney(r.realized)}</small>`:''}</td><td>${Number(r.closed||0)} / ${Number(r.open||0)}</td><td>${status}${warn}</td></tr>`;
  }).join('')||'<tr><td colspan="9" class="u-hint">没有运行中的策略</td></tr>';
  StrategyRealtime.patchTable(tb,html);
  scheduleMarks();
}
function strategyPct(v){
  return v==null||!Number.isFinite(Number(v))?'—':`${Number(v)>=0?'+':''}${Number(v).toFixed(2)}%`;
}
function strategyNumber(el,value,text){
  if(!el)return;
  setMetric(el,text);
  const tone=value>0?'positive':value<0?'negative':'';
  if(el.className!==tone)el.className=tone;
}
function renderStrategyMarks(){
  const now=Date.now(),tb=document.getElementById('strategy-board-tbody');
  if(!tb)return;
  let updated=0,held=0,net=0,hasEstimate=false;
  const rows=strategyBoard.rows;
  const pool=document.getElementById('strategy-engine-pool');
  const cards=new Map(pool?.open?Array.from(pool.querySelectorAll('[data-engine-name]'),el=>[el.dataset.engineName,el]):[]);
  for(const [i,row] of rows.entries()){
    const current=state.wsConnected?StrategyRealtime.project(row,now):null;
    const pnl=current?.pnl??row.pnl,ret=current?.ret??row.ret;
    if(row.open>0)held++;
    if(current)updated++;
    if(row.mode==='live'){
      net+=pnl;
      if(current)hasEstimate=true;
    }
    const tr=tb.rows[i];
    if(!tr||tr.dataset.strategyKey!==row.key)continue;
    if(row.open>0){
      strategyNumber(tr.querySelector('[data-board-net]'),pnl,`${current?'≈ ':''}${liveMirrorPnl(pnl)}`);
      setMetric(tr.querySelector('[data-board-return]'),`${current?.ret!=null?'≈ ':''}${strategyPct(ret)}`);
    }
    if(row.detail&&row.mode==='live'&&row.key===strategyBoard.selected)renderMirrorMarks(row,current);
    if(row.kind==='engine'&&cards.has(row.name)){
      const card=cards.get(row.name),runtime=state.summary.runtime?.[row.name]||row.row.runtime||{};
      setMetric(card.querySelector('[data-runtime-age]'),fmtDurationSec(runtime.uptime_seconds||0));
      for(const [key,label] of [['run_count','run'],['signal_count','sig'],['error_count','err']]){
        setMetric(card.querySelector(`[title="${key}"]`),`${label}:${runtime[key]||0}`);
      }
      const pct=card.querySelector('[data-runtime-return]');
      setMetric(pct,`${current?.ret!=null?'≈ ':''}${strategyPct(ret)}`);
      if(pct)pct.className=`v ${ret==null?'':ret>=0?'positive':'negative'}`;
    }
  }
  strategyNumber(document.querySelector('#strategy-overview [data-running-net]'),net,`${hasEstimate?'≈ ':''}${liveMirrorPnl(net)} USDT`);
  const badge=document.getElementById('strategy-freshness');
  if(badge){
    const age=Math.max(0,Math.floor((now-strategyBoard.received)/1000));
    const snapshot=strategyBoard.received?`账本同步 ${age}s 前`:'等待账本';
    const degraded=strategyBoard.failed||strategyBoard.summaryFailed||(strategyBoard.received&&age>=30)
      ||rows.some(r=>r.stale||(r.received&&now-r.received>StrategyRealtime.snapshotTTL));
    const feed=!state.wsConnected?'轮询':held?`行情估算 ${updated}/${held}`:'无持仓';
    setMetric(badge,`${degraded?'快照未更新 · ':''}${snapshot} · ${feed}`);
    badge.title='≈ 按最新行情估算，覆盖数按有持仓的策略计。资金、回撤、已平仓盈亏和历史曲线来自快照。';
  }
  renderMonitorMarks(now);
}
function renderMirrorMarks(row,current){
  const card=document.querySelector('#strategy-detail .live-mirror-card');
  if(!card||card.dataset.mirror!==row.name||card.dataset.mode!==row.mode)return;
  const records=liveMirrorUI.records[row.name];
  if(!records||records.mode!==row.mode||(liveMirrorUI.book[row.name]||row.mode)!==row.mode)return;
  const net=current?.pnl??row.pnl,ret=current?.ret??row.ret;
  strategyNumber(card.querySelector('[data-live-net]'),net,`累计净盈亏 ${current?'≈ ':''}${liveMirrorPnl(net)} USDT`);
  strategyNumber(card.querySelector('[data-live-return]'),ret,`仓位加权复合收益 ${current?.ret!=null?'≈ ':''}${liveMirrorPnl(ret)}%`);
  const trades=new Map((records.trades||[]).filter(t=>t.status==='open').map(t=>[String(t.leg_id),t]));
  for(const tr of card.querySelectorAll('tr[data-leg]')){
    const base=trades.get(tr.dataset.leg);
    if(!base)continue;
    const mark=current?.legs.get(tr.dataset.leg),price=mark?.price??base.mark_price,pnl=mark?.pnl??base.pnl;
    const cell=tr.cells[4];
    if(cell.dataset.price!==String(price)){
      cell.dataset.price=String(price);
      cell.innerHTML=liveMirrorPrice(price);
    }
    cell.title=mark?'合约标记价 · '+fmtAxisDateTime(mark.at):'账本估值';
    strategyNumber(tr.cells[5].querySelector('span'),pnl,`${mark?'≈ ':''}${liveMirrorPnl(pnl)}`);
    setMetric(tr.cells[5].querySelector('[data-forecast]'),PositionFunding.next(base,Date.now(),pnl));
  }
}
function refreshStrategyBoard(){
  if(!document.getElementById('strategy-board-tbody'))return;
  strategyBoard.rows=strategyBoardRows();
  renderStrategyOverview();
  renderStrategyBoardTable();
  if((strategyBoard.received||strategyBoard.failed)&&!strategyBoard.rows.some(r=>r.key===strategyBoard.selected)){
    if(strategyBoard.rows.length)selectStrategy(strategyBoard.rows[0].key);
    else if(strategyBoard.selected){strategyBoard.selected=null;renderStrategyDetail(null);}
  }
}
function loadStrategyBoard({force=false}={}){
  if(!force&&strategyBoard.pending)return strategyBoard.pending;
  const request=++strategyBoard.request;
  const pending=fetchStrategyBoard(request).finally(()=>{
    if(strategyBoard.pending===pending)strategyBoard.pending=null;
  });
  strategyBoard.pending=pending;
  return pending;
}
async function fetchStrategyBoard(request){
  void loadLiveTradeReview({showLoading:false,minIntervalMs:15000});
  const card=document.querySelector('#strategy-detail .live-mirror-card');
  const name=card?.dataset.mirror,mode=card?.dataset.mode;
  const selected=name&&(liveMirrorUI.book[name]||mode)===mode?name:null;
  try{
    const query=selected?`?selected=${encodeURIComponent(selected)}`:'';
    const d=await api(`/strategies/live-mirrors${query}`,{timeoutMs:15000});
    if(request!==strategyBoard.request)return;
    if(!Array.isArray(d?.mirrors))throw new Error('策略账本未返回');
    globalThis.PaperRiskComparison?.render(document.getElementById('paper-risk-comparison'),d.risk_comparison);
    const previous=liveMirrorUI.rows.find(m=>m.name===name);
    liveMirrorUI.rows=d.mirrors;
    strategyBoard.received=Date.now();strategyBoard.failed=false;
    const latest=d.mirrors.find(m=>m.name===name);
    if(card?.isConnected&&latest){
      if(latest.mode!==mode)delete liveMirrorUI.book[name];
      const controlsChanged=['mode','paused','draining','runner_active','blocked','error_active','last_error','account']
        .some(k=>previous?.[k]!==latest[k])||previous?.halt?.reason!==latest.halt?.reason;
      if(latest.book&&latest.mode===mode)applyLiveMirrorRecords(card,latest.book);
      if(controlsChanged&&!liveMirrorUI.busy){
        refreshStrategyBoard();
        if(strategyBoard.selected===`mirror:${name}`)renderStrategyDetail(strategyBoard.selected,{reload:false});
      }
    }
  }catch(e){
    if(request!==strategyBoard.request)return;
    strategyBoard.failed=true;
    globalThis.PaperRiskComparison?.render(document.getElementById('paper-risk-comparison'),null);
    console.warn('策略账本刷新失败',e);
  }
  bindStrategyBoard();
  refreshStrategyBoard();
}
function bindStrategyBoard(){
  if(strategyBoard.bound)return;
  const tb=document.getElementById('strategy-board-tbody'),box=document.getElementById('strategy-detail');
  if(!tb||!box)return;
  strategyBoard.bound=true;
  const pick=e=>{const row=e.target.closest('[data-strategy-key]');if(row)selectStrategy(row.dataset.strategyKey);};
  tb.addEventListener('click',pick);
  tb.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();pick(e);}});
  box.addEventListener('click',e=>{
    const engine=e.target.closest('[data-engine-open]')?.dataset.engineOpen;
    if(engine){const pool=document.getElementById('strategy-engine-pool');if(pool)pool.open=true;void openEditor(engine).then(()=>document.getElementById('strategy-edit-panel')?.scrollIntoView({behavior:'smooth',block:'start'}));return;}
    void onLiveMirrorClick(e,box);
  });
}
function selectStrategy(key){
  strategyBoard.selected=key;
  refreshStrategyBoard();
  renderStrategyDetail(key,{reload:true});
}
function liveMirrorErrorLine(m){
  if(!m.error_active||!m.last_error)return '';
  const when=esc(fmtAxisDateTime(m.last_error_at)||''),where=esc(m.last_error_where||'');
  return `<p class="u-hint strategy-board-warn">${where}连续出错 ${Number(m.error_streak||0)} 次（最近 ${when}）：${esc(m.last_error)}</p>`;
}
function renderStrategyDetail(key,{reload=true}={}){
  const box=document.getElementById('strategy-detail'),title=document.getElementById('strategy-detail-title'),badge=document.getElementById('strategy-detail-badge');
  const r=strategyBoard.rows.find(x=>x.key===key);
  if(!box)return;
  const previous=box.querySelector('.live-mirror-card');
  const controlsOpen=previous?.dataset.mirror===r?.name&&previous?.querySelector('[data-mirror-controls]')?.open;
  box.querySelectorAll('[data-mirror-curve]').forEach(clearPlotlyHost);
  if(!r){box.innerHTML='<p class="u-hint">选择策略查看详情</p>';if(title)title.textContent='策略详情';if(badge)badge.innerHTML='';return;}
  if(title)title.textContent=r.title;
  if(badge)badge.innerHTML=r.mode==='live'?'<span class="status-badge warning">实盘</span>':`<span class="u-hint">${esc({dry_run:'空跑',demo:'模拟盘',paper:'模拟盘'}[r.mode]||r.mode||'')}</span>`;
  if(r.kind!=='mirror'){
    box.innerHTML=`<p class="u-hint">${esc(r.description||r.type)} · ${esc(r.account||'main')}</p><button type="button" class="btn btn-sm" data-engine-open="${esc(r.name)}">查看参数与信号</button>`;
    return;
  }
  const m=r.row;
  const haltReason={daily_loss:'触发日亏损限制',position_mismatch:'持仓对账不符',errors:'连续请求失败',partial_fill:'部分成交',
    stop_unplaceable:'止损单挂单失败',unexpected_stop_fill:'止损单意外成交',stop_fill_mismatch:'止损成交数量不符'}[m.halt?.reason];
  const halt=m.halt?(haltReason?`已停开新仓（${haltReason}）`:'已停开新仓'):'';
  const status=[m.draining?'正在退出实盘，继续管理余仓':'',halt||(m.paused?'已暂停开新仓':''),
    m.blocked?'镜像暂未启动':!m.runner_active?'镜像状态暂未更新':''].filter(Boolean);
  box.innerHTML=`<div class="live-mirror-card is-open" data-mirror="${esc(m.name)}" data-mode="${esc(m.mode)}">`
    +`${m.description?`<p class="strategy-description">${esc(m.description)}</p>`:''}`
    +`${status.length?`<p class="u-hint strategy-board-warn">${esc(status.join(' · '))}</p>`:''}${liveMirrorErrorLine(m)}`
    +`${liveMirrorDetail(m,controlsOpen)}</div>`;
  const records=liveMirrorUI.records[m.name],mode=liveMirrorUI.book[m.name]||m.mode;
  const cached=records?.mode===mode&&!records.error;
  if(cached)renderLiveMirrorRecords(box.querySelector('[data-mirror-records]'),records);
  if(reload||!cached)void loadLiveMirrorRecords(box,m.name);
}
function liveMirrorMessage(pool,name,text){
  const el=pool.querySelector(`.live-mirror-card[data-mirror="${CSS.escape(name)}"] [data-mirror-msg]`);
  if(el)el.textContent=text;
}
async function onLiveMirrorClick(e,pool){
  const card=e.target.closest('.live-mirror-card');
  if(!card)return;
  const name=card.dataset.mirror;
  const act=e.target.closest('[data-mirror-act]')?.dataset.mirrorAct;
  if(!act)return;
  if(act.startsWith('book-')){liveMirrorUI.book[name]=act.slice(5);refreshStrategyBoard();return loadLiveMirrorRecords(pool,name);}
  if(act==='records')return loadLiveMirrorRecords(pool,name);
  if(liveMirrorUI.busy)return;
  const base=`/strategies/live-mirrors/${encodeURIComponent(name)}`;
  const settings=body=>liveMirrorCall(`${base}/settings`,{method:'POST',body});
  liveMirrorUI.busy=true;
  try{
    let res=null;
    if(act==='check'){
      liveMirrorMessage(pool,name,'正在检查账户…');
      res=await liveMirrorCall(`${base}/readiness`);
      if(res.ok)liveMirrorUI.readiness[name]=res.data;
    }else if(act==='capital'){
      const v=Number(card.querySelector('[data-mirror-capital]')?.value);
      if(!(v>0)){liveMirrorMessage(pool,name,'资金要大于 0');return;}
      res=await settings({capital_usdt:v});
    }else if(act==='pause'||act==='unpause'){
      res=await settings({paused:act==='pause'});
    }else if(act==='flatten'){
      const mode=card.dataset.mode;
      const label={live:'实盘',demo:'模拟盘',dry_run:'空跑'}[mode]||mode;
      if(!confirm(`确认关闭这个镜像的${label}持仓并取消待开仓？`))return;
      res=await liveMirrorCall(`${base}/flatten?expected_mode=${encodeURIComponent(mode)}`,{method:'POST'});
    }else if(act==='resume'){
      res=await liveMirrorCall(`${base}/resume`,{method:'POST'});
    }
    await loadStrategyBoard({force:true});
    renderStrategyDetail(strategyBoard.selected,{reload:act!=='check'});
    if(res&&!res.ok){liveMirrorMessage(pool,name,liveMirrorErrorText(res));return;}
    const done={check:'检查完成',capital:'资金已保存。实盘资金变更后需重新确认实盘',pause:'已暂停开新仓',unpause:'已恢复开新仓',flatten:'已提交平仓请求，请核对执行结果',resume:'已请求解除'}[act];
    if(done)liveMirrorMessage(pool,name,done);
  }catch(err){liveMirrorMessage(pool,name,`请求失败：${err?.message||err}`);}
  finally{liveMirrorUI.busy=false;}
}
async function loadStrategies(){return runRequestSingleFlight('strategies',async()=>{try{
await ensureStrategyCatalog();
const d=await api('/strategies/list',{timeoutMs:STRATEGY_LIST_TIMEOUT_MS});
const availableTypes=Array.isArray(d?.strategies)?d.strategies:[];
state.availableStrategyTypes=availableTypes;
state.strategies=d.registered||[];
strategyBoard.poolAt=Date.now();
const pool=document.getElementById('strategies-list');
const libraryKey=JSON.stringify(availableTypes);
if(pool&&(pool._libraryKey!==libraryKey||pool._catalog!==state.strategyCatalogRows)){
  pool._libraryKey=libraryKey;pool._catalog=state.strategyCatalogRows;
const catalog=backtestCompareCatalog();
const catalogRows=strategyCatalogMap();
const libraryRows=availableTypes.map(s=>{
  const row=catalogRows[s]||{};
  const m=getStrategyMeta(s);
  const groupLabel=(catalog.byValue?.[s]?.groupLabel)||mapStrategyCatToBacktestGroup(row.category||m.cat);
  const desc=String(row.usage||m.desc||s);
  const card=`<div class="strategy-card" onclick="registerStrategy(${jsArg(s)})"><div class="list-item" style="padding:0 0 6px 0;border-bottom:none;"><h4>${esc(s)}</h4><span class="status-badge">${esc(row.category||m.cat)}</span></div><p>${esc(desc)}</p><p style="font-size:11px;color:var(--text-sub);">点击卡片注册到策略池（模拟盘）</p></div>`;
  return {strategy:s,groupLabel,card};
});
if(!libraryRows.length){pool.innerHTML='<div class="list-item">暂无可用策略</div>';}
else{
  const groupedLib={};libraryRows.forEach(r=>{(groupedLib[r.groupLabel]||(groupedLib[r.groupLabel]=[])).push(r);});
  const groupOrder=[...(catalog.groups||[]).map(g=>g.label),...BACKTEST_GROUP_ORDER].filter((v,i,a)=>a.indexOf(v)===i);
  pool.innerHTML=groupOrder.filter(g=>Array.isArray(groupedLib[g])&&groupedLib[g].length).map(g=>{
    const cards=(groupedLib[g]||[]).sort((a,b)=>{
      const ai=Number(catalog.orderIndex?.[a.strategy]??9999),bi=Number(catalog.orderIndex?.[b.strategy]??9999);
      return ai-bi || String(a.strategy).localeCompare(String(b.strategy),'zh-CN');
    }).map(x=>x.card).join('');
    return `<details class="registered-category-group" open><summary><span class="title">${esc(g)}</span><span class="count">${(groupedLib[g]||[]).length} 个</span></summary><div class="registered-category-content"><div class="strategies-grid">${cards}</div></div></details>`;
  }).join('');
}
}
renderRegisteredStrategies();
if(getActiveTabName()==='backtest'&&document.getElementById('backtest-compare-strategy-list') && typeof loadBacktestComparePickerSource==='function'){
  const src=backtestCompareCurrentSource();
  if(src==='registered'){
    loadBacktestComparePickerSource('registered',{preserveSelection:true,selectAll:false,useDefault:false}).catch(()=>{});
  }
}
renderStrategyConsolePanel();
}catch(e){console.error(e);const pool=document.getElementById('strategies-list');if(pool&&/加载中/.test(String(pool.textContent||'')))pool.innerHTML=`<div class="list-item">策略目录加载失败：${esc(e.message||'未知错误')}</div>`;const grid=document.getElementById('registered-strategies-grid');if(grid&&/加载中/.test(String(grid.textContent||'')))grid.innerHTML=`<div class="list-item">已注册策略加载失败：${esc(e.message||'未知错误')}</div>`;const metaEl=document.getElementById('registered-strategy-meta');if(metaEl&&/加载中/.test(String(metaEl.textContent||'')))metaEl.textContent='策略列表加载失败，稍后自动重试';renderStrategyConsolePanel();}});}
function renderRegisteredStrategies(){
const grid=document.getElementById('registered-strategies-grid');
const metaEl=document.getElementById('registered-strategy-meta');
if(!grid)return;
const filters=getRegisteredStrategyFilters();
const filteredStrategies=(state.strategies||[]).filter(s=>{
  const stype=String(s?.strategy_type||'');
  const cat=getStrategyMeta(stype).cat;
  const sState=String(s?.state||'').toLowerCase();
  if(filters.category && cat!==filters.category)return false;
  if(filters.state && sState!==filters.state)return false;
  if(filters.search){
    const symbols=Array.isArray(s?.symbols)?s.symbols:[];
    const ownership=normalizeStrategyOwnership(s);
    const searchBlob=[
      s?.name,
      stype,
      strategyTypeShortName(stype),
      cat,
      s?.timeframe,
      ownership.label,
      ownership.detail,
      ...symbols,
      buildStrategyShortDisplayLabel(s),
    ].map(x=>String(x||'').toLowerCase()).join(' | ');
    if(!searchBlob.includes(filters.search))return false;
  }
  return true;
});
if(metaEl){
  const runningCount=(state.strategies||[]).filter(x=>String(x?.state||'')==='running').length;
  const ownershipSummary=summarizeStrategyOwnershipCounts(state.strategies||[]);
  metaEl.textContent=`已注册 ${state.strategies.length} | 运行中 ${runningCount}${ownershipSummary?` | ${ownershipSummary}`:''} | 显示 ${filteredStrategies.length}`;
}
if(!state.strategies.length){grid.innerHTML='<div class="list-item">暂无已注册策略</div>';return;}
if(!filteredStrategies.length){grid.innerHTML='<div class="list-item">没有匹配筛选条件的策略实例</div>';return;}
const typeCounts=filteredStrategies.reduce((m,s)=>{const k=String(s?.strategy_type||'未知');m[k]=(m[k]||0)+1;return m;},{});
const typeSeen={};
const grouped={};
filteredStrategies.forEach(s=>{const cat=getStrategyMeta(s?.strategy_type).cat;(grouped[cat]||(grouped[cat]=[])).push(s);});
const catOrder=['趋势','震荡','突破','均值回归','动量','反转','统计套利','Fama因子','成交量','波动率','风险','微观结构','套利','量化','ML','宏观','其他'];
const folded=new Set(Array.from(grid.querySelectorAll('details:not([open]) .title'),title=>title.textContent));
grid.innerHTML=catOrder.filter(cat=>Array.isArray(grouped[cat])&&grouped[cat].length).map(cat=>{
  const cards=(grouped[cat]||[]).map(s=>{
const stype=String(s?.strategy_type||'未知');
typeSeen[stype]=(typeSeen[stype]||0)+1;
const r=s.runtime||{},a=Number(s.allocation||0),m=getStrategyMeta(s.strategy_type);
const uptime=fmtDurationSec(r.uptime_seconds||0),accountId=String(r.account_id||s.account_id||'main');
const isolated=Boolean(r.isolated_account),runnerAlive=Boolean(r.runner_alive);
const stateName=String(s.state||'').toLowerCase();
const runnerLabel=stateName==='running'?(runnerAlive?'runner在线':'runner异常'):'runner待机';
const stateBadgeClass=stateName==='running'?(runnerAlive?'connected':'warning'):'';
const typeCount=Number(typeCounts[stype]||1),typeIndex=Number(typeSeen[stype]||1);
const shortLabel=buildStrategyShortDisplayLabel(s,typeIndex,typeCount);
const shortType=strategyTypeShortName(stype);
const symbolsArr=Array.isArray(s.symbols)?s.symbols:[];
const symbolFull=symbolsArr.length?symbolsArr.join(', '):'全部';
const symbolMain=symbolsArr.length?String(symbolsArr[0]).replace('/USDT','').replace('/USD',''):'全部';
const symbolText=symbolsArr.length>1?`${symbolMain} +${symbolsArr.length-1}`:symbolMain;
const ownership=normalizeStrategyOwnership(s);
const active=String(state.selectedStrategyName||'')===String(s.name||'');
const pnlPerf=(state.summary?.strategy_performance||{})[s.name]||{};
const rp=Number(pnlPerf.return_pct);
const rpText=Number.isFinite(rp)?`${rp.toFixed(2)}%`:'--';
return `<div data-engine-name="${esc(s.name)}" class="registered-strategy-card ${active?'active':''}" onclick="selectRegisteredStrategy(${jsArg(s.name)})">
  <div class="topline">
    <div class="name" title="${esc(String(s.name||''))}">${esc(shortLabel)}</div>
    <span class="status-badge ${stateBadgeClass}">${mapState(s.state)}</span>
  </div>
  <div class="subline">
    <div class="sub" title="${esc(String(s.name||''))}">${esc(shortType)} · 实例 ${esc(shortInstanceId(s.name))}</div>
    <span class="strategy-owner-badge ${ownership.tone}" title="${esc(ownership.detail)}">${esc(ownership.label)}</span>
  </div>
  <div class="owner-note" title="${esc(ownership.detail)}">${esc(ownership.detail)}</div>
  <div class="meta-grid">
    <div class="meta-chip"><span class="k">交易对</span><span class="v" title="${esc(symbolFull)}">${esc(symbolText)}</span></div>
    <div class="meta-chip"><span class="k">资金占比</span><span class="v">${a.toFixed(2)}</span></div>
    <div class="meta-chip"><span class="k">运行时长</span><span class="v" data-runtime-age>${esc(uptime)}</span></div>
    <div class="meta-chip"><span class="k">收益率</span><span data-runtime-return class="v ${Number.isFinite(rp)?(rp>=0?'positive':'negative'):''}">${esc(rpText)}</span></div>
    <div class="meta-chip"><span class="k">运行模式</span><span class="v"><select class="strategy-mode-select ${String(s.runtime_mode||'paper')==='live'?'is-live':''}" onclick="event.stopPropagation()" onchange="event.stopPropagation();switchStrategyRuntimeMode(${jsArg(s.name)},this.value,${stateName==='running'?'true':'false'},this)" ${stateName==='running'?'disabled title="运行中不可切换，先停止策略"':''}><option value="paper" ${String(s.runtime_mode||'paper')!=='live'?'selected':''}>模拟</option><option value="live" ${String(s.runtime_mode||'')==='live'?'selected':''}>实盘</option></select></span></div>
  </div>
  <div class="badges">
    <span title="run_count">run:${r.run_count||0}</span>
    <span title="signal_count">sig:${r.signal_count||0}</span>
    <span title="error_count">err:${r.error_count||0}</span>
    <span title="${isolated?'独立账户':'共享账户'}">${isolated?'独立':'共享'}:${esc(accountId)}</span>
    <span>${runnerLabel}</span>
  </div>
</div>`;
  }).join('');
  return `<details class="registered-category-group"${folded.has(cat)?'':' open'}>
    <summary>
      <span class="title">${esc(cat)}</span>
      <span class="count">${(grouped[cat]||[]).length} 个</span>
    </summary>
    <div class="registered-category-content">
      <div class="registered-strategy-grid">${cards}</div>
    </div>
  </details>`;
}).join('');
}
function renderStrategyConsolePanel(){
const cards=document.getElementById('strategy-console-cards');
const notes=document.getElementById('strategy-console-notes');
if(!cards)return;
const registered=Array.isArray(state.strategies)?state.strategies.length:0;
const summary=state.summary||{};
const running=Number((summary.running_count ?? (summary.running||[]).length) || 0);
const paused=Number(summary.paused_count||0);
const idle=Number(summary.idle_count||0);
const stopped=Number(summary.stopped_count||0);
const staleCount=Number((summary.stale_running_count ?? (summary.stale_running||[]).length) || 0);
const catalogRows=Array.isArray(state.strategyCatalogRows)?state.strategyCatalogRows:[];
const availableCount=catalogRows.length || (Array.isArray(state.availableStrategyTypes)?state.availableStrategyTypes.length:0);
const backtestableCount=catalogRows.filter(row=>row?.backtest_supported).length;
const autoStartCount=catalogRows.filter(row=>row?.default_start).length;
const health=state.strategyHealth||{};
const lastCheck=health?.last_check_at ? fmtDateTime(health.last_check_at) : '--';
const lastAlert=health?.last_alert_at ? fmtDateTime(health.last_alert_at) : '--';
const recentSignals=Array.isArray(summary.recent_signals)?summary.recent_signals.length:0;
cards.innerHTML=`
<div class="strategy-console-stat">
  <div class="label">策略总览</div>
  <div class="value">${registered}</div>
  <div class="hint">已注册实例 ${registered} 个，最近信号 ${recentSignals} 条</div>
</div>
<div class="strategy-console-stat">
  <div class="label">运行状态</div>
  <div class="value">${running}</div>
  <div class="hint">运行中 ${running} / 空闲 ${idle} / 暂停 ${paused} / 停止 ${stopped}</div>
</div>
<div class="strategy-console-stat">
  <div class="label">可回测策略</div>
  <div class="value">${backtestableCount || availableCount}</div>
  <div class="hint">目录共 ${availableCount} 个，默认推荐 ${autoStartCount} 个</div>
</div>
<div class="strategy-console-stat">
  <div class="label">健康告警</div>
  <div class="value" style="color:${staleCount>0?'#ffb15f':'#dfe9f7'};">${staleCount}</div>
  <div class="hint">最近检查 ${esc(lastCheck)}${lastAlert!=='--' ? ` | 近期告警 ${esc(lastAlert)}` : ''}</div>
</div>`;
if(notes){
  const hints=[
    running>0?`当前有 ${running} 个策略实例在运行`:'当前没有运行中的策略实例',
    staleCount>0?`发现 ${staleCount} 个运行异常实例，建议先执行健康检查再决定是否停机`:'运行器健康，无阻塞告警',
    backtestableCount>0?`可直接从“可用策略”卡片注册 ${backtestableCount} 个可回测策略`:'策略目录尚未完成加载',
  ];
  notes.textContent=hints.join('；');
}
}
async function registerStrategy(type){
try{
if(isMlStrategyType(type)){
  await showMlRegisterModal(type);
  return;
}
// Use catalog metadata first; library metadata is only a fallback.
const libEntry=(state.strategyLibraryRows||[]).find(r=>r.name===type);
const catalogEntry=(strategyCatalogMap()||{})[String(type||'').trim()]||{};
const hardcoded={
PairsTradingStrategy:{exchange:'binance',timeframe:'1h',symbols:['BTC/USDT','ETH/USDT']},
}[type];
const profile={
  exchange:'binance',
  timeframe:hardcoded?.timeframe||catalogEntry?.recommended_timeframe||libEntry?.default_timeframe||'15m',
  symbols:hardcoded?.symbols||(Array.isArray(catalogEntry?.recommended_symbols)&&catalogEntry.recommended_symbols.length?catalogEntry.recommended_symbols:(libEntry?.default_symbols?.length?libEntry.default_symbols:['BTC/USDT'])),
};
const name=`${type}_${Date.now()}`;
await api('/strategies/register',{method:'POST',body:JSON.stringify({name,strategy_type:type,params:{},symbols:profile.symbols,timeframe:profile.timeframe,exchange:profile.exchange,allocation:DEFAULT_STRATEGY_ALLOCATION})});
notify(`策略 ${type} 注册成功`);
await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);
activateTab('strategies');
setTimeout(()=>openEditor(name).catch(()=>{}),80);
}catch(e){notify(`策略注册失败: ${e.message}`,true);}
}
async function cloneStrategyInstance(name){
try{
const info=await api(`/strategies/${encodeURIComponent(name)}`);
const baseType=String(info?.strategy_type||'').trim();
if(!baseType){notify('无法识别策略类型',true);return;}
const suffix=new Date().toISOString().replace(/[-:TZ.]/g,'').slice(8,14);
const cloneName=`${baseType}_${suffix}_${Math.floor(Math.random()*1000).toString().padStart(3,'0')}`;
const payload={
  name: cloneName,
  strategy_type: baseType,
  params: info?.params||{},
  symbols: Array.isArray(info?.symbols)?info.symbols:['BTC/USDT'],
  timeframe: String(info?.timeframe||'1h'),
  exchange: String(info?.exchange||'binance'),
  allocation: Number(info?.allocation??DEFAULT_STRATEGY_ALLOCATION),
  runtime_limit_minutes: (info?.runtime?.runtime_limit_minutes??null),
 };
 await api('/strategies/register',{method:'POST',body:JSON.stringify(payload)});
 notify(`已复制策略实例：${cloneName}`);
 await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);
 activateTab('strategies');
 setTimeout(()=>openEditor(cloneName).catch(()=>{}),80);
}catch(e){notify(`复制策略实例失败: ${e.message}`,true);}
}
async function deleteStrategyInstance(name, ask=true){
try{
if(ask && !confirm(`确认删除策略实例？\n${name}`))return false;
await api(`/strategies/${encodeURIComponent(name)}`,{method:'DELETE'});
if(state.selectedStrategyName===name){
  state.selectedStrategyName='';
  const panel=document.getElementById('strategy-edit-panel');
  if(panel){panel.classList.remove('strategy-edit-active');panel.innerHTML='点击策略卡片后在此编辑';}
}
notify(`已删除策略实例: ${name}`);
await Promise.all([loadStrategies(),loadStrategySummary({force:true}),loadStrategyHealth()]);
return true;
}catch(e){notify(`删除策略实例失败: ${e.message}`,true);return false;}
}
async function clearAllRegisteredStrategies(){
try{
if(!state.strategies.length){notify('当前无已注册策略');return;}
if(!confirm(`确认一键清空全部已注册策略？\n共 ${state.strategies.length} 个实例，将先停止再删除。`))return;
try{await api('/strategies/stop-all',{method:'POST'});}catch{}
const names=(state.strategies||[]).map(s=>String(s.name||'')).filter(Boolean);
let ok=0,fail=0;
for(const n of names){
  try{await api(`/strategies/${encodeURIComponent(n)}`,{method:'DELETE'});ok++;}catch{fail++;}
}
state.selectedStrategyName='';
const panel=document.getElementById('strategy-edit-panel');
if(panel){panel.classList.remove('strategy-edit-active');panel.innerHTML='点击策略卡片后在此编辑';}
notify(`清空完成：成功 ${ok}，失败 ${fail}${fail?'（可重试）':''}`,fail>0);
await Promise.all([loadStrategies(),loadStrategySummary({force:true}),loadStrategyHealth()]);
}catch(e){notify(`一键清空失败: ${e.message}`,true);}
}
async function selectRegisteredStrategy(name){
state.selectedStrategyName=String(name||'');
activateTab('strategies');
await openEditor(state.selectedStrategyName);
const panel=document.getElementById('strategy-edit-panel');
if(panel)panel.scrollIntoView({behavior:'smooth',block:'nearest'});
await loadStrategies();
}
async function saveAllocation(name){const safeName=String(name||'');const i=document.querySelector(`input[data-alloc="${CSS.escape(safeName)}"]`);if(!i)return;try{await api(`/strategies/${encodeURIComponent(safeName)}/allocation`,{method:'PUT',body:JSON.stringify({allocation:Number(i.value||0)})});notify(`策略 ${safeName} 资金占比已更新`);await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);}catch(e){notify(`更新资金占比失败: ${e.message}`,true);}}
async function toggleStrategy(name,st){
const act=st==='running'?'stop':'start';
const key=`${act}:${name}`;
state.strategyBusy=state.strategyBusy||{};
if(state.strategyBusy[key])return;
if(!confirm(`确认${act==='start'?'启动':'停止'}策略？\n${name}`))return;
state.strategyBusy[key]=true;
try{await api(`/strategies/${encodeURIComponent(name)}/${act}`,{method:'POST',timeoutMs:15000});notify(`策略已${act==='start'?'启动':'停止'}`);await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);}catch(e){notify(`策略${act}失败: ${e.message}`,true);}
finally{delete state.strategyBusy[key];}
}

function strategyDescription(value){
  return String(value??'').trim().split(/[。！？\n]/,1)[0].replace(/\s+/g,' ');
}
const DASHBOARD_SIGNAL_LIMIT=20;
// Mirror executions live in the position journal, not in the strategy pool's signal buffer.
const mirrorActivity={rows:[],status:'',request:0};
function mirrorExecutions(positions,running,now=Date.now()){
  const mirrors=new Map(running.filter(s=>s.executor==='live_mirror').map(s=>[s.name,s.title||s.name]));
  const rows=[];
  for(const p of positions){
    if(p.source!=='live_mirror'||!mirrors.has(p.strategy)||!['long','short'].includes(p.side))continue;
    for(const fill of p.fills||[]){
      const ms=toMs(fill.at);
      if(!Number.isFinite(ms)||ms<now-7*86400000||!['open','add','reduce','close'].includes(fill.action))continue;
      rows.push({strategy:mirrors.get(p.strategy),symbol:p.symbol,signal_type:`${fill.action}_${p.side}`,
        timestamp:fill.at,source:'live_mirror',price:fill.price});
    }
  }
  return rows.sort((a,b)=>toMs(b.timestamp)-toMs(a.timestamp)).slice(0,DASHBOARD_SIGNAL_LIMIT);
}
async function refreshMirrorActivity(summary){
  const request=++mirrorActivity.request;
  const live=normalizeRuntimeMode(state._systemStatusLast?.trading_mode)==='live';
  if(!live||!summary.running?.some(s=>s.executor==='live_mirror')){
    mirrorActivity.rows=[];
    mirrorActivity.status='';
    renderRecentSignals(summary);
    return;
  }
  if(!mirrorActivity.rows.length)mirrorActivity.status='正在核对镜像成交…';
  renderRecentSignals(summary);
  try{
    const review=await runSummaryTaskSingleFlight('dashboardMirrorReview',()=>api(
      '/trading/analytics/live-trade-review?hours=168&limit=200&by_position=true',{timeoutMs:15000}
    ),{reuseLastResult:true,maxAgeMs:15000});
    if(request!==mirrorActivity.request)return;
    if(!Array.isArray(review?.positions))throw new Error('未返回仓位复盘');
    mirrorActivity.rows=mirrorExecutions(review.positions,summary.running);
    mirrorActivity.status=review.positions_partial?'部分成交缺失':mirrorActivity.rows.length?'':'近 7 天暂无镜像成交';
  }catch{
    if(request!==mirrorActivity.request)return;
    mirrorActivity.status=mirrorActivity.rows.length?'成交未更新':'镜像成交暂不可用';
  }
  renderRecentSignals(state.summary);
}
const dashboardSignalSides=new Map([
  ['buy',['买入','positive']],['sell',['卖出','negative']],['hold',['观望','']],
  ['open_long',['开多','positive']],['open_short',['开空','negative']],
  ['add_long',['加多','positive']],['add_short',['加空','negative']],
  ['reduce_long',['减多','negative']],['reduce_short',['减空','positive']],
  ['close_long',['平多','negative']],['close_short',['平空','positive']],
]);
function renderRecentSignals(summary){
  const list=document.getElementById('recent-signals');
  if(!list)return;
  const signals=[...(summary.recent_signals||[]),...mirrorActivity.rows]
    .sort((a,b)=>toMs(b.timestamp)-toMs(a.timestamp)).slice(0,DASHBOARD_SIGNAL_LIMIT);
  const count=document.getElementById('recent-signal-count');
  if(count)count.textContent=signals.length&&mirrorActivity.status?mirrorActivity.status:`${signals.length} 条`;
  if(!signals.length){
    list.innerHTML=`<div class="list-item u-hint">${mirrorActivity.status||'暂无近期信号'}</div>`;
    return;
  }
  list.innerHTML=signals.map(s=>{
    const strategy=esc(s.strategy||s.strategy_name||'未知策略');
    const symbol=esc(s.symbol||'-');
    const type=String(s.signal_type||'-').toLowerCase();
    const [label,tone]=dashboardSignalSides.get(type)||[type.toUpperCase(),''];
    const fill=s.source==='live_mirror';
    const source=fill?`实盘镜像成交 · ${MarketDisplay.price(s.price)}`:'策略信号';
    return `<div class="list-item signal-row">
      <strong title="${symbol}">${symbol}</strong>
      <span class="signal-side ${tone}" title="${source} · ${esc(type.toUpperCase())}">${esc(label)}</span>
      <span class="signal-strategy" title="${source} · ${strategy}"><small>${fill?'成交':'信号'}</small>${strategy}</span>
      <time title="${esc(fmtDateTime(s.timestamp))}">${esc(fmtAxisDateTime(s.timestamp))}</time>
    </div>`;
  }).join('');
}
function renderStrategySummary(d){
if(!d)return;
state.summary={...d};
showStrategySignal(d.recent_signals?.[0]);
refreshStrategyBoard();
const running=d.running||[],stale=(d.stale_running||[]);
const perf=d.strategy_performance||{};
const a=document.getElementById('active-strategies'),rt=document.getElementById('strategy-runtime-tbody');
const meta=document.getElementById('active-strategies-meta');
if(meta){
const registered=Number(d.registered_count||0),runningCount=Number(d.running_count||running.length),idle=Number(d.idle_count||0),paused=Number(d.paused_count||0),stopped=Number(d.stopped_count||0);
const mirrorCount=Number(d.live_mirror_count||0);
const count=document.getElementById('running-strategy-count');
if(count)count.textContent=`${runningCount} 个${mirrorCount?` · 含实盘镜像 ${mirrorCount}`:''}`;
meta.innerHTML=`<span>已注册 <b>${registered}</b></span><span>空闲 <b>${idle}</b></span><span>暂停 <b>${paused}</b></span><span>停止 <b>${stopped}</b></span>`;
}
if(a){
const staleTip=stale.length?`<div class="list-item"><span style="color:var(--warning-soft);">运行异常: ${stale.map(x=>esc(x.strategy)).join(', ')}</span><span>建议检查数据/连接</span></div>`:'';
a.innerHTML=(running.map(s=>{
  const p=perf[s.name]||{};
  if(s.executor==='live_mirror')return liveMirrorRunningRow(s,p);
  const rt=s.runtime||{};
  const rp=p.return_pct!=null&&Number.isFinite(Number(p.return_pct))?`${Number(p.return_pct).toFixed(2)}%`:'—';
  const dd=p.max_drawdown_pct!=null&&Number.isFinite(Number(p.max_drawdown_pct))?`${Number(p.max_drawdown_pct).toFixed(2)}%`:'—';
  const description=strategyDescription(s.description||p.description)||s.strategy_type;
  return `<div class="list-item"><div><strong>${esc(s.name)}</strong>`
    +`${description?`<span class="strategy-description">${esc(description)}</span>`:''}`
    +`<span class="strategy-description">收益率 ${rp} · 回撤 ${dd} · ${esc(rt.account_id||s.account_id||'main')}</span></div>`
    +`<span class="status-badge connected">运行中</span></div>`;
}).join('')||'<div class="list-item">暂无运行中策略</div>')+staleTip;
}
refreshMirrorActivity(d);
if(rt){
const byName=new Map((state.strategies||[]).map(item=>[String(item?.name||''),item]));
const displayStrategies=[...(state.strategies||[])];
Object.keys(perf||{}).forEach(name=>{if(!byName.has(String(name))){const p=perf[name]||{};const mirror=p.executor==='live_mirror';const run=mirror?(running.find(x=>x.name===name)||{}):{};displayStrategies.push({name:String(name),strategy_type:mirror?'跟踪器策略':String(name),description:p.description,state:mirror?(p.status||'running'):'idle',runtime:run.runtime,last_run_at:run.last_run_at,ownership:mirror?{label:`执行：镜像执行器 · ${p.account_id||''}`}:undefined});}});
rt.innerHTML=displayStrategies.length?displayStrategies.map(s=>{
  const p=perf[s.name]||{},ri=s.runtime||{},stype=s.strategy_type||s.name;
  const mirrorRow=stype==='跟踪器策略';
  const rp=p.return_pct==null?NaN:Number(p.return_pct),dd=Number(p.max_drawdown_pct);
  const realized=Number(p.realized_pnl),unrealized=Number(p.unrealized_pnl);
  const absPnl=mirrorRow?p.net_pnl:(Number.isFinite(realized)?realized:0)+(Number.isFinite(unrealized)?unrealized:0);
  const absTxt=mirrorRow?liveMirrorPnl(absPnl):Number.isFinite(absPnl)?fmt(absPnl):'--';
  const rpTxt=Number.isFinite(rp)?`${rp.toFixed(2)}%`:'--',ddTxt=Number.isFinite(dd)?`${dd.toFixed(2)}%`:'--';
  const rpCls=Number.isFinite(rp)?(rp>=0?'positive':'negative'):'',absCls=Number.isFinite(absPnl)?(absPnl>=0?'positive':'negative'):'';
  const runtimeTxt=fmtDurationSec(ri.uptime_seconds||0),lastRunTxt=s.last_run_at?fmtDateTime(s.last_run_at):'-';
  const meta=mirrorRow?{}:getStrategyMeta(stype),desc=(mirrorRow?s.description:meta.desc)||s.description||stype;
  const cat=mirrorRow?'跟踪器策略':(meta.cat||''),own=s.ownership?.label||'';
  return `<tr><td>${esc(s.name)}</td><td style="font-size:12px;color:var(--text-sub);max-width:200px;">${cat?`[${cat}] `:''}${esc(desc)}${own?`<div class="strategy-performance-source">${esc(own)}</div>`:''}</td><td class="${rpCls}">${rpTxt}</td><td>${ddTxt}</td><td class="${absCls}">${absTxt}</td><td>${runtimeTxt}</td><td>${lastRunTxt}</td><td>${p.last_update?fmtDateTime(p.last_update):'-'}</td></tr>`;
}).join(''):'<tr><td colspan="8">暂无已注册策略数据</td></tr>';
}
renderStrategyHealthAlerts(d,state.strategyHealth);
renderStrategyConsolePanel();
}
// A live mirror in the running list: run by the ledger daemon on its own sub-account, so no engine controls.
function liveMirrorRunningRow(s,p){
const rp=p.return_pct==null?NaN:Number(p.return_pct),dd=p.max_drawdown_pct==null?NaN:Number(p.max_drawdown_pct);
const rpTxt=Number.isFinite(rp)?`${rp.toFixed(2)}%`:'--',ddTxt=Number.isFinite(dd)?`${dd.toFixed(2)}%`:'--';
const badge=s.state==='halted'?'<span class="status-badge negative">停开新仓</span>':s.state==='paused'?'<span class="status-badge warning">暂停新仓</span>':'<span class="status-badge warning">实盘运行</span>';
return `<div class="list-item"><div><strong>${esc(s.title||s.name)}</strong>`
  +`${s.description?`<span class="strategy-description">${esc(s.description)}</span>`:''}`
  +`<span class="strategy-description">收益率 ${rpTxt} · 回撤 ${ddTxt} · 净盈亏 ${liveMirrorPnl(p.net_pnl)} USDT · 已平 ${Number(p.trade_count||0)}／持仓 ${Number(p.open_positions||0)}</span>`
  +`</div>${badge}</div>`;
}
function renderStrategySummaryError(e){const msg=esc(e.message||'未知错误');const a=document.getElementById('active-strategies');if(a&&(/加载中/.test(String(a.textContent||''))||!String(a.innerHTML||'').trim()))a.innerHTML=`<div class="list-item"><span>策略摘要加载失败</span><span>${msg}</span></div>`;const r=document.getElementById('recent-signals');if(r&&(/加载中/.test(String(r.textContent||''))||!String(r.innerHTML||'').trim()))r.innerHTML=`<div class="list-item"><span>近期信号加载失败</span><span>${msg}</span></div>`;const rt=document.getElementById('strategy-runtime-tbody');if(rt&&(/加载中/.test(String(rt.textContent||''))||!String(rt.innerHTML||'').trim()))rt.innerHTML=`<tr><td colspan="8">运行中策略摘要加载失败：${msg}</td></tr>`;const box=document.getElementById('strategy-health-alerts');if(box&&/加载中/.test(String(box.textContent||'')))box.innerHTML=`<div class="list-item"><span>策略健康摘要加载失败</span><span>${msg}</span></div>`;renderStrategyConsolePanel();}
function showStrategySignal(signal){
  const el=document.getElementById('strategy-last-signal');
  const at=toMs(signal?.timestamp);
  if(!el||!Number.isFinite(at)||at<=(strategyBoard.signalAt||0))return;
  strategyBoard.signalAt=at;
  const type=String(signal.signal_type||'').toLowerCase();
  const label=dashboardSignalSides.get(type)?.[0]||type;
  setMetric(el,`最近信号 · ${signal.strategy_name||signal.strategy||'—'} · ${signal.symbol||'—'} ${label} · ${fmtDateTime(at)}`);
  el.hidden=false;
}
function updateEngineRuntime(ws){
  if(!ws||getActiveTabName()!=='strategies'||document.hidden)return;
  const prev=state.summary;
  const merged=StrategyRealtime.mergeRuntime(prev,ws);
  if(merged===prev)return;
  strategyBoard.runtime=ws;
  state.summary=merged;
  showStrategySignal(ws.recent_signals?.[0]);
  // Only status/roster changes affect this table. A heartbeat must not fetch or redraw the library.
  const signature=JSON.stringify([ws.registered_count,ws.running.map(r=>[r.name,r.runtime_mode,r.account_id]),
    (ws.stale_running||[]).map(r=>r.strategy)]);
  if(signature===strategyBoard.runtimeSignature)return;
  strategyBoard.runtimeSignature=signature;
  refreshStrategyBoard();
  renderStrategyHealthAlerts(merged,state.strategyHealth);
}
async function loadStrategySummary(options={}){
  const force=!!options.force;
  const limit=Math.max(1,Math.min(100,Number(options.limit)||DASHBOARD_SIGNAL_LIMIT));
  const maxAgeMs=Math.max(0,Number(options.maxAgeMs??STRATEGY_SUMMARY_REUSE_MAX_AGE_MS)||0);
  if(strategyBoard.summaryPending&&(!force||strategyBoard.forcing))return strategyBoard.summaryPending;
  strategyBoard.forcing=force;
  const request=Symbol();
  strategyBoard.summaryRequest=request;
  const fetchSummary=async()=>{
    try{
      const d=await runSummaryTaskSingleFlight('strategySummaryTask',()=>api(`/strategies/summary?limit=${limit}${force?'&fresh=1':''}`,
        {timeoutMs:STRATEGY_SUMMARY_TIMEOUT_MS}),{maxAgeMs:force?0:maxAgeMs,reuseLastResult:!force});
      if(request!==strategyBoard.summaryRequest)return state.summary;
      strategyBoard.summaryAt=Number(summaryFetchState.strategySummaryTaskLastResultAt)||Date.now();
      strategyBoard.summaryFailed=false;
      const summary=StrategyRealtime.mergeRuntime(d,strategyBoard.runtime);
      renderStrategySummary(summary);
      return summary;
    }catch(e){
      if(request!==strategyBoard.summaryRequest)return state.summary;
      strategyBoard.summaryFailed=true;
      console.error(e);renderStrategySummaryError(e);refreshStrategyBoard();return null;
    }
  };
  const pending=fetchSummary().finally(()=>{if(strategyBoard.summaryPending===pending)strategyBoard.summaryPending=null;});
  strategyBoard.summaryPending=pending;
  return pending;
}
function renderStrategyHealthAlerts(summary,health){
const box=document.getElementById('strategy-health-alerts');if(!box)return;
const stale=(summary?.stale_running||[]);const staleCount=Number(summary?.stale_running_count||stale.length||0);const runningCount=Number(summary?.running_count||0);
const monitor=health||{};const lastCheck=monitor?.last_check_at;const lastAlert=monitor?.last_alert_at;const lastErr=monitor?.last_error;
if(staleCount<=0){
box.innerHTML=`<div class="list-item"><span>状态</span><span class="status-badge connected">健康</span></div><div class="list-item"><span>运行中策略</span><span>${runningCount}</span></div><div class="list-item"><span>最近检查</span><span>${lastCheck?fmtTime(lastCheck):'--'}</span></div>`;
state.lastHealthAlertKey='';
return;
}
const staleRows=stale.map(x=>{
  const lag=x.lag_seconds!=null?`${esc(x.lag_seconds)}s`:'--';
  return `<div class="list-item"><span>${esc(x.strategy||'未知策略')} (${esc(x.timeframe||'-')})</span><span class="health-lag">延迟 ${lag}</span></div>`;
}).join('');
box.innerHTML=`<div class="list-item"><span>异常策略数 ${staleCount}</span><span class="status-badge warning">告警</span></div>
  <div class="list-item"><span>最近检查</span><span>${lastCheck?fmtTime(lastCheck):'--'}</span></div>
  ${lastErr?`<div class="list-item"><span>监控错误</span><span class="negative">${esc(lastErr)}</span></div>`:''}
  ${staleRows}<div class="list-item"><span>近期告警</span><span>${lastAlert?fmtTime(lastAlert):'--'}</span></div>`;
const alertKey=`${staleCount}|${stale.map(x=>x.strategy).join(',')}`;
if(alertKey!==state.lastHealthAlertKey){state.lastHealthAlertKey=alertKey;notify(`【策略健康告警】异常策略 ${staleCount} 个`,true);}
}
function pushRealtimeSignal(sig){
  if(!sig)return;
  const item={strategy:sig.strategy_name||sig.strategy||'未知策略',symbol:sig.symbol||'-',
    signal_type:String(sig.signal_type||'').toLowerCase(),timestamp:sig.timestamp||new Date().toISOString()};
  const unique=new Map();
  for(const signal of [item,...(state.summary.recent_signals||[])]){
    const key=`${signal.strategy||signal.strategy_name}|${signal.symbol}|${String(signal.signal_type||'').toLowerCase()}|${signal.timestamp}`;
    if(!unique.has(key))unique.set(key,signal);
    if(unique.size===DASHBOARD_SIGNAL_LIMIT)break;
  }
  state.summary.recent_signals=[...unique.values()];
  showStrategySignal(item);
  renderRecentSignals(state.summary);
}
async function loadStrategyHealth(){return runRequestSingleFlight('strategyHealth',async()=>{
const out=document.getElementById('strategy-health-output');
if(!out)return;
const paths=['/strategies/health/monitor','/strategies/health','/strategies/health-monitor','/strategies/runtime'];
let lastErr='未知';
for(const p of paths){
try{
const d=await api(p);
if(d&&Object.prototype.hasOwnProperty.call(d,'running')&&Object.prototype.hasOwnProperty.call(d,'last_result')){
state.strategyHealth=d;
renderStrategyHealthAlerts(state.summary||{},d);
renderStrategyConsolePanel();
const lr=d.last_result||{};
out.textContent=`策略监控: ${d.running?'运行中':'已停止'}\n检查间隔: ${d.check_interval_seconds||'-'}s\n冷却时间: ${d.alert_cooldown_seconds||'-'}s\n最近检查: ${d.last_check_at||'-'}\n近期告警: ${d.last_alert_at||'-'}\n异常策略数: ${lr.stale_running_count??'-'}\n异常策略: ${(lr.stale_strategies||[]).join(', ')||'无'}\n最近错误: ${d.last_error||'无'}`;
}else{
out.textContent=JSON.stringify(d,null,2);
}
return;
}catch(e){
lastErr=e.message;
}
}
try{
const s=await loadStrategySummary();
if(!s)throw new Error(lastErr);
renderStrategyHealthAlerts(s,state.strategyHealth);
renderStrategyConsolePanel();
out.textContent=JSON.stringify({fallback:'summary',running_count:(s.running||[]).length,stale_running:s.stale_running||[],runtime:s.runtime||{},timestamp:s.timestamp||new Date().toISOString(),note:'健康监控接口不可用，已降级显示策略摘要'},null,2);
}catch{
out.textContent=`加载策略健康状态失败: ${lastErr}`;
}
});}
function bindStrategyOps(){
const enginePool=document.getElementById('strategy-engine-pool');
enginePool?.addEventListener('toggle',()=>{
  if(enginePool.open&&getActiveTabName()==='strategies'){
    scheduleMarks();
    if(Date.now()-(strategyBoard.poolAt||0)>10000)void loadStrategies();
    if(_monitorCurrentName)void refreshStrategyMonitor();
  }
});
const sAll=document.getElementById('btn-strategy-start-all'),pAll=document.getElementById('btn-strategy-stop-all'),chk=document.getElementById('btn-strategy-health-check'),out=document.getElementById('strategy-health-output');
const rr=document.getElementById('btn-registered-refresh'),rs=document.getElementById('btn-registered-stop-all'),rc=document.getElementById('btn-registered-clear-all');
const fSearch=document.getElementById('registered-strategy-search'),fCat=document.getElementById('registered-strategy-cat-filter'),fState=document.getElementById('registered-strategy-state-filter');
let filterTimer=null;
const queueFilterRender=()=>{if(filterTimer)clearTimeout(filterTimer);filterTimer=setTimeout(renderRegisteredStrategies,100);};
if(sAll)sAll.onclick=()=>runBusyButton(sAll,'启动中...',async()=>{
if(!confirm('确认启动全部已注册策略？'))return;
try{
const res=await api('/strategies/start-all',{method:'POST'});
const autoCount=(res?.auto_registered||[]).length||0;
notify(autoCount?`已启动全部策略（自动注册 ${autoCount} 个）`:'已启动全部策略');
await Promise.all([loadStrategies(),loadStrategySummary({force:true}),loadStrategyHealth()]);
}catch(e){notify(`启动全部失败: ${e.message}`,true);}
});
if(pAll)pAll.onclick=()=>runBusyButton(pAll,'停止中...',async()=>{if(!confirm('确认停止全部策略？'))return;try{await api('/strategies/stop-all',{method:'POST'});notify('已停止全部策略');await Promise.all([loadStrategies(),loadStrategySummary({force:true}),loadStrategyHealth()]);}catch(e){notify(`停止全部失败: ${e.message}`,true);}});
if(chk)chk.onclick=async()=>{try{const r=await api('/strategies/health/check',{method:'POST'});if(out)out.textContent=JSON.stringify(r,null,2);notify('策略健康检查完成');await Promise.all([loadStrategySummary({force:true}),loadStrategyHealth(),loadNotificationCenter()]);}catch(e){if(out)out.textContent=`健康检查失败: ${e.message}`;notify(`健康检查失败: ${e.message}`,true);}};
if(rr)rr.onclick=()=>Promise.all([loadStrategies(),loadStrategySummary({force:true})]).catch(()=>{});
if(rs)rs.onclick=()=>runBusyButton(rs,'停止中...',async()=>{if(!confirm('确认停止全部已注册策略？'))return;try{await api('/strategies/stop-all',{method:'POST'});notify('已停止全部策略');await Promise.all([loadStrategies(),loadStrategySummary({force:true}),loadStrategyHealth()]);}catch(e){notify(`停止全部失败: ${e.message}`,true);}});
if(rc)rc.onclick=clearAllRegisteredStrategies;
if(fSearch)fSearch.addEventListener('input',queueFilterRender);
if(fCat)fCat.addEventListener('change',queueFilterRender);
if(fState)fState.addEventListener('change',queueFilterRender);
}

async function openEditor(name){
const panel=document.getElementById('strategy-edit-panel');if(!panel)return;
try{
state.selectedStrategyName=String(name||'');
const encodedName=encodeURIComponent(state.selectedStrategyName);
const [info,schema,sizing]=await Promise.all([
  api(`/strategies/${encodedName}`),
  api(`/strategies/${encodedName}/params/schema`),
  api(`/strategies/${encodedName}/sizing-preview`,{timeoutMs:8000}).catch(()=>null),
]);
const runtime=info.runtime||{};
const ownership=normalizeStrategyOwnership(info);
const currentSymbols=Array.isArray(info.symbols)&&info.symbols.length?info.symbols:['BTC/USDT'];
const tfOpts=['1s','5s','10s','30s','1m','5m','15m','30m','1h','4h','1d'];
const tfHtml=tfOpts.map(tf=>`<option value="${tf}" ${String(info.timeframe||'')===tf?'selected':''}>${tf}</option>`).join('');
const fields=(schema.params||[]).map(p=>{
if(p.type==='boolean')return `<div class="form-group"><label>${p.name}</label><select data-k="${p.name}" data-t="boolean"><option value="true" ${p.default?'selected':''}>true</option><option value="false" ${!p.default?'selected':''}>false</option></select></div>`;
if(p.type==='json')return `<div class="form-group"><label>${p.name} (JSON)</label><textarea data-k="${p.name}" data-t="json">${JSON.stringify(p.default||{},null,2)}</textarea></div>`;
return `<div class="form-group"><label>${p.name}</label><input data-k="${p.name}" data-t="${p.type||'string'}" type="${p.type==='integer'||p.type==='number'?'number':'text'}" value="${p.default??''}" ${p.step?`step="${p.step}"`:''} ${p.min!==undefined?`min="${p.min}"`:''} ${p.max!==undefined?`max="${p.max}"`:''}></div>`;
}).join('');
const canApplyBestOpt=String(backtestUIState?.lastOptimize?.strategy||'')===String(info.strategy_type||'');
const sizingStatus=String(sizing?.status||'');
const sizingColor=sizingStatus==='ok'?'#3fb950':(sizingStatus==='blocked'?'#f85149':'#f0b429');
const sizingResult=sizingStatus==='ok'?'当前可正常下单':(sizingStatus==='blocked'?'当前会被最小下单门槛拦截':'当前预估数据不足，暂无法判断');
const sizingHtml=sizing?`<div class="form-group" style="margin-top:10px;"><label>下单预估</label><div class="list-item"><span>当前价格 / 账户权益</span><span>${MarketDisplay.priceMarkup(sizing.price)} / ${Number(sizing.account_equity||0).toFixed(2)} USDT</span></div><div class="list-item"><span>价格来源</span><span>${esc(String(sizing.price_source||'unavailable'))}</span></div><div class="list-item"><span>分配资金 / 单笔上限</span><span>${Number(sizing.allocation_cap||0).toFixed(2)} / ${Number(sizing.risk_single_cap||0).toFixed(2)} USDT</span></div><div class="list-item"><span>当前可用名义金额</span><span>${Number(sizing.available_notional||0).toFixed(2)} USDT</span></div><div class="list-item"><span>最小合法数量 / 名义金额</span><span>${fmtQtyPreview(sizing.min_legal_qty||0)} / ${Number(sizing.min_legal_notional||0).toFixed(2)} USDT</span></div><div class="list-item"><span>结果</span><span style="color:${sizingColor};">${sizingResult}</span></div><div class="list-item"><span>说明</span><span>${esc(sizing.note||'-')}</span></div></div>`:'';
panel.innerHTML=`<div class="form-group"><label>策略: ${info.name} (${info.strategy_type})</label><div class="list-item"><span>归属</span><span class="strategy-owner-inline"><span class="strategy-owner-badge ${ownership.tone}">${esc(ownership.label)}</span><span class="strategy-owner-note" title="${esc(ownership.detail)}">${esc(ownership.detail)}</span></span></div><div class="list-item"><span>状态</span><span>${mapState(info.state)}</span></div><div class="list-item"><span>周期</span><span>${esc(info.timeframe||'-')}</span></div><div class="list-item"><span>交易对</span><span>${esc(currentSymbols.join(', '))}</span></div><div class="list-item"><span>最近运行</span><span>${info.last_run_at?fmtDateTime(info.last_run_at):'-'}</span></div><div class="list-item"><span>运行时长限制</span><span>${runtime.runtime_limit_minutes?`${runtime.runtime_limit_minutes} 分钟`:'不限时'}${runtime.remaining_seconds!==undefined&&runtime.remaining_seconds!==null?` | 剩余 ${fmtDurationSec(runtime.remaining_seconds)}`:''}</span></div></div>${sizingHtml}<div class="inline-actions" style="margin-top:4px;"><button class="btn btn-primary btn-sm" id="edit-toggle">${info.state==='running'?'停止策略':'启动策略'}</button><button class="btn btn-primary btn-sm" id="edit-clone">复制新实例</button><button class="btn btn-danger btn-sm" id="edit-delete">删除实例</button><button class="btn btn-primary btn-sm" id="edit-cmp">刷新对比</button>${canApplyBestOpt?'<button class="btn btn-primary btn-sm" id="edit-apply-best-opt">应用最近优化最佳参数</button>':''}</div><div class="param-grid"><div class="form-group"><label>策略周期（timeframe）</label><select id="edit-timeframe">${tfHtml}</select></div><div class="form-group"><label>交易对（逗号分隔，可多币）</label><input id="edit-symbols" type="text" value="${esc(currentSymbols.join(', '))}" placeholder="例如 ETH/USDT 或 BTC/USDT,ETH/USDT"></div><div class="form-group"><label>策略运行时长（分钟，0=不限）</label><input id="edit-runtime-min" type="number" min="0" max="10080" step="1" value="${Number(runtime.runtime_limit_minutes||0)}"></div><div class="form-group"><label>资金占比 (0~1)</label><input id="edit-alloc" type="number" min="0" max="1" step="0.01" value="${Number(info.allocation||0).toFixed(2)}"></div></div><div class="param-grid">${fields||'<div class="list-item">该策略无可编辑参数</div>'}</div><div class="inline-actions" style="margin-top:10px;"><button class="btn btn-primary btn-sm" id="edit-save">保存参数</button><button class="btn btn-primary btn-sm" id="edit-save-as">另存为新实例（当前编辑值）</button></div><pre id="editor-compare-output" class="output-box">点击“刷新对比”查看实盘与回测差异</pre>`;
ensureStrategyEditorRuntimeExitFields(panel,info.params||{});
panel.classList.add('strategy-edit-active');
openStrategyMonitor(name).catch(() => {});
panel.dataset.strategyName=String(info.name||name||'');
panel.dataset.strategyType=String(info.strategy_type||'');
const collectEditorDraft=()=>{
  const params={};
  panel.querySelectorAll('[data-k]').forEach(i=>{
    const k=i.getAttribute('data-k'),t=i.getAttribute('data-t'),v=i.value;
    if(!k)return;
    if(t==='integer')params[k]=parseInt(v,10);
    else if(t==='number')params[k]=parseFloat(v);
    else if(t==='boolean')params[k]=v==='true';
    else if(t==='json')params[k]=v?JSON.parse(v):{};
    else params[k]=v;
  });
  const symbols=String(document.getElementById('edit-symbols')?.value||'')
    .split(',')
    .map(v=>String(v||'').trim().toUpperCase())
    .filter(Boolean);
  const runtimeMin=Math.max(0,parseInt(document.getElementById('edit-runtime-min')?.value||'0',10)||0);
  return{
    params,
    symbols:symbols.length?symbols:['BTC/USDT'],
    timeframe:String(document.getElementById('edit-timeframe')?.value||info.timeframe||'1h'),
    runtime_limit_minutes:runtimeMin,
    allocation:Math.max(0,Math.min(1,Number(document.getElementById('edit-alloc')?.value||info.allocation||0))),
  };
};
document.getElementById('edit-save').onclick=async()=>{
try{
const draft=collectEditorDraft();
await api(`/strategies/${encodedName}/config`,{method:'PUT',body:JSON.stringify({timeframe:draft.timeframe,symbols:draft.symbols,runtime_limit_minutes:draft.runtime_limit_minutes})});
await api(`/strategies/${encodedName}/params`,{method:'PUT',body:JSON.stringify({params:draft.params})});
await api(`/strategies/${encodedName}/allocation`,{method:'PUT',body:JSON.stringify({allocation:draft.allocation})});
notify(`策略 ${name} 参数已更新`);
await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);
await openEditor(name);
}catch(e){notify(`参数更新失败: ${e.message}`,true);}
};
const saveAsBtn=document.getElementById('edit-save-as');
if(saveAsBtn)saveAsBtn.onclick=async()=>{
  try{
    const draft=collectEditorDraft();
    const suffix=prompt('新实例后缀（可选）', '') ?? '';
    const newName=buildStrategyInstanceName(info.strategy_type,{prefix:'fork',suffix});
    const payload={
      name:newName,
      strategy_type:String(info.strategy_type||'').trim(),
      params:draft.params,
      symbols:draft.symbols,
      timeframe:draft.timeframe,
      exchange:String(info.exchange||'binance'),
      allocation:draft.allocation,
      runtime_limit_minutes:draft.runtime_limit_minutes||null,
    };
    await api('/strategies/register',{method:'POST',body:JSON.stringify(payload)});
    notify(`已另存为新实例：${newName}`);
    await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);
    activateTab('strategies');
    setTimeout(()=>openEditor(newName).catch(()=>{}),80);
  }catch(e){notify(`另存为新实例失败: ${e.message}`,true);}
};
document.getElementById('edit-cmp').onclick=()=>compareLive(name);
document.getElementById('edit-toggle').onclick=()=>toggleStrategy(name,info.state);
document.getElementById('edit-clone').onclick=()=>cloneStrategyInstance(name);
document.getElementById('edit-delete').onclick=()=>deleteStrategyInstance(name,true);
if(canApplyBestOpt && document.getElementById('edit-apply-best-opt')){
  document.getElementById('edit-apply-best-opt').onclick=async()=>{
    const prevSel=state.selectedStrategyName;
    state.selectedStrategyName=name;
    await applyBestOptimizeParamsToStrategyEditor();
    state.selectedStrategyName=prevSel||name;
  };
}
loadStrategies().catch(()=>{});
}catch(e){panel.classList.remove('strategy-edit-active');delete panel.dataset.strategyName;delete panel.dataset.strategyType;panel.innerHTML=`<div class="list-item">加载策略参数失败: ${e.message}</div>`;}
}
async function compareLive(name){try{const d=await api(`/strategies/${encodeURIComponent(String(name||''))}/live-vs-backtest`);(document.getElementById('editor-compare-output')||document.getElementById('backtest-extra-output')).textContent=JSON.stringify(d,null,2);notify(`策略 ${name} 实盘/回测对比已刷新`);}catch(e){notify(`策略对比失败: ${e.message}`,true);}}

const marketDataState={exchange:'',symbol:'',timeframe:'',limit:1200,bars:[],isLoading:false,isLoadingLeft:false,isLoadingRight:false,lastRange:null,realtimeTimer:null,chartBound:false,realtimeInFlight:false,lastRealtimePollAt:0,lastChartKey:'',loadSeq:0};
const autoDataOpsState={downloadAt:new Map(),repairAt:new Map(),lastHintAt:0};
const MARKET_MAX_BARS=14000;
const KLINE_UI_TZ_OFFSET_MS=8*60*60*1000;
function isManagedAlphaSource(exchange){return ['alpha','binance_alpha'].includes(String(exchange||'').trim().toLowerCase());}
function klinePad2(n){return String(Math.max(0,Number(n)||0)).padStart(2,'0');}
function klineUtcIso(ms){
const d=new Date(ms);
if(!Number.isFinite(d.getTime()))return'';
return d.toISOString().replace(/\.\d{3}Z$/,'Z');
}
function klineShanghaiAxisIso(ms){
const d=new Date(ms+KLINE_UI_TZ_OFFSET_MS);
if(!Number.isFinite(d.getTime()))return'';
return `${d.getUTCFullYear()}-${klinePad2(d.getUTCMonth()+1)}-${klinePad2(d.getUTCDate())}T${klinePad2(d.getUTCHours())}:${klinePad2(d.getUTCMinutes())}:${klinePad2(d.getUTCSeconds())}`;
}
function klineAxisIsoToUtcMs(value){
const raw=String(value??'').trim();
if(!raw)return NaN;
const text=raw.replace(' ','T');
if(/[zZ]|[+\-]\d{2}:?\d{2}$/.test(text)){
  const ms=Date.parse(text);
  return Number.isFinite(ms)?ms-KLINE_UI_TZ_OFFSET_MS:NaN;
}
const m=text.match(/^(\d{4})-(\d{2})-(\d{2})T(\d{2})(?::(\d{2}))?(?::(\d{2})(?:\.\d+)?)?$/);
if(!m)return NaN;
const ms=Date.UTC(Number(m[1]),Number(m[2])-1,Number(m[3]),Number(m[4]||0),Number(m[5]||0),Number(m[6]||0));
return Number.isFinite(ms)?ms-KLINE_UI_TZ_OFFSET_MS:NaN;
}
function klineToDate(value){
if(value instanceof Date)return Number.isFinite(value.getTime())?value:null;
if(typeof value==='number'){const d=new Date(value>1e12?value:value*1000);return Number.isFinite(d.getTime())?d:null;}
const raw=String(value??'').trim();
if(!raw)return null;
const text=raw.replace(' ','T');
const d=new Date(text);
return Number.isFinite(d.getTime())?d:null;
}
function klineToMs(value){const d=klineToDate(value);return d?d.getTime():NaN;}
function normalizeKlineBar(bar){
if(!bar||typeof bar!=='object')return null;
const ms=klineToMs(bar.timestamp);
if(!Number.isFinite(ms))return null;
return {...bar,timestamp:klineUtcIso(ms)};
}
function timeframeSeconds(tf){if(!tf||tf.length<2)return 60;const unit=tf.slice(-1),val=Math.max(1,parseInt(tf.slice(0,-1),10)||1);if(unit==='s')return val;if(unit==='m')return val*60;if(unit==='h')return val*3600;if(unit==='d')return val*86400;if(unit==='w')return val*86400*7;if(unit==='M')return val*86400*30;return 60;}
function isSubMinuteTf(tf){return Math.max(1,timeframeSeconds(tf))<60;}
function klineRealtimeIntervalMs(tf){const sec=Math.max(1,timeframeSeconds(tf));if(sec<=10)return 2000;if(sec<60)return 3000;if(sec<=300)return 4000;return 5000;}
function isDataTabActive(){return !!document.getElementById('data')?.classList.contains('active');}
function mergeBars(base,incoming){
const m=new Map();
(base||[]).forEach(b=>{const nb=normalizeKlineBar(b);const ms=klineToMs(nb?.timestamp);if(Number.isFinite(ms)&&nb)m.set(String(ms),nb);});
(incoming||[]).forEach(b=>{const nb=normalizeKlineBar(b);const ms=klineToMs(nb?.timestamp);if(Number.isFinite(ms)&&nb)m.set(String(ms),nb);});
return [...m.entries()].sort((a,b)=>Number(a[0])-Number(b[0])).map(([,row])=>row);
}
function cropBars(bars,limit=MARKET_MAX_BARS){if(!bars?.length)return[];if(bars.length<=limit)return bars;return bars.slice(bars.length-limit);}
function cooldownPass(map,key,cooldownMs){const now=Date.now(),last=Number(map.get(key)||0);if(now-last<cooldownMs)return false;map.set(key,now);return true;}
function recommendDownloadDays(tf){const t=String(tf||'1h');if(t==='1s')return 365;if(t==='5s'||t==='10s'||t==='30s')return 120;if(t==='1m')return 365;if(t==='5m'||t==='15m'||t==='30m')return 540;if(t==='1h'||t==='4h')return 900;if(t==='1d'||t==='1w'||t==='1M')return 1200;return 365;}
function hasLargeGap(bars,tf){
const sec=Math.max(1,timeframeSeconds(tf));
if(!bars||bars.length<3)return false;
for(let i=1;i<bars.length;i+=1){
const prev=klineToMs(bars[i-1]?.timestamp),cur=klineToMs(bars[i]?.timestamp);
if(!Number.isFinite(prev)||!Number.isFinite(cur))continue;
if(cur-prev>sec*1000*2.2)return true;
}
return false;
}
function inferBackfillRangeFromBars(bars,tf){
const arr=Array.isArray(bars)?bars:[];
if(!arr.length)return{};
let startMs=NaN,endMs=NaN;
if(marketDataState.lastRange?.start&&marketDataState.lastRange?.end){
  startMs=klineAxisIsoToUtcMs(marketDataState.lastRange.start);
  endMs=klineAxisIsoToUtcMs(marketDataState.lastRange.end);
}
if(!Number.isFinite(startMs)||!Number.isFinite(endMs)){
  startMs=klineToMs(arr[0]?.timestamp);
  endMs=klineToMs(arr[arr.length-1]?.timestamp);
}
if(!Number.isFinite(startMs)||!Number.isFinite(endMs)||endMs<=startMs)return{};
const padMs=Math.max(60_000, timeframeSeconds(tf)*1000*120);
return{
  startTime:new Date(Math.max(0,startMs-padMs)).toISOString(),
  endTime:new Date(endMs+padMs).toISOString(),
};
}
async function autoBackfillData({exchange,symbol,timeframe,reason='auto',startTime=null,endTime=null}){
if(isManagedAlphaSource(exchange))return false;
const tf=String(timeframe||'');
const isSubMinute=(tf.endsWith('s') && tf!=='1s');
const requestTf=isSubMinute?'1s':tf;
const key=`${exchange}|${symbol}|${requestTf}|${reason}`;
const isSecond=String(requestTf||'').endsWith('s');
if(!cooldownPass(autoDataOpsState.downloadAt,key,isSecond?6*60*1000:3*60*1000))return false;
try{
const parts=[
  `exchange=${encodeURIComponent(exchange)}`,
  `symbol=${encodeURIComponent(symbol)}`,
  `timeframe=${encodeURIComponent(requestTf)}`,
];
const rangeStart=startTime?String(startTime):'';
const rangeEnd=endTime?String(endTime):'';
if(rangeStart||rangeEnd){
  if(rangeStart)parts.push(`start_time=${encodeURIComponent(rangeStart)}`);
  if(rangeEnd)parts.push(`end_time=${encodeURIComponent(rangeEnd)}`);
}else{
  const days=recommendDownloadDays(requestTf);
  parts.push(`days=${days}`);
}
const r=await api(`/data/download?${parts.join('&')}`,{method:'POST',timeoutMs:isSecond?65000:30000});
if(!r?.async_task?.task_id){
  const repairKey=`${exchange}|${symbol}|${requestTf}|repair`;
  if(cooldownPass(autoDataOpsState.repairAt,repairKey,2*60*1000)){
    try{
      await api(`/data/integrity/repair?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(requestTf)}`,{method:'POST',timeoutMs:35000});
    }catch{}
  }
}
const now=Date.now();
if(now-autoDataOpsState.lastHintAt>4500){
  autoDataOpsState.lastHintAt=now;
  const tfHint=(requestTf!==tf)?`${requestTf}基础数据（用于${tf}）`:requestTf;
  notify(r?.async_task?.task_id?`后台补数任务已启动: ${r.async_task.task_id}`:`已自动补全 ${symbol} ${tfHint} 数据`);
}
return true;
}catch(e){console.error('autoBackfillData failed',e);return false;}}
async function fetchKlinesChunk({exchange,symbol,timeframe,limit,startTime,endTime,align='tail',timeoutMs}){let u=`/data/klines?exchange=${exchange}&symbol=${encodeURIComponent(symbol)}&timeframe=${timeframe}&limit=${limit}&align=${align}`;if(startTime)u+=`&start_time=${encodeURIComponent(startTime)}`;if(endTime)u+=`&end_time=${encodeURIComponent(endTime)}`;const r=await api(u,{timeoutMs:Math.max(3000,Number(timeoutMs||22000))});return r.data||[];}
function renderKlineChart(preserveRange=true){
updateDataBoardSummary();
const c=document.getElementById('candlestick-chart');
if(!c)return;
const bars=marketDataState.bars||[];
if(!bars.length){c.innerHTML='<p class="kline-chart-placeholder" style="color:var(--text-sub);text-align:center;padding:50px;">暂无数据，系统会自动后台补数后重试。</p>';return;}
if(typeof Plotly==='undefined'){c.innerHTML='<p class="kline-chart-placeholder" style="color:var(--text-sub);text-align:center;padding:50px;">图表库未加载，K线图暂不可用。</p>';return;}
const rows=bars.map(d=>({timestamp:klineToMs(d.timestamp),open:+d.open,high:+d.high,low:+d.low,close:+d.close,volume:+d.volume||0})).filter(d=>Number.isFinite(d.timestamp)&&Number.isFinite(d.open)&&Number.isFinite(d.high)&&Number.isFinite(d.low)&&Number.isFinite(d.close));
if(!rows.length){c.innerHTML='<p class="kline-chart-placeholder" style="color:var(--text-sub);text-align:center;padding:50px;">时间数据异常，无法渲染K线。</p>';return;}
const chartKey=`${marketDataState.exchange}|${marketDataState.symbol}|${marketDataState.timeframe}`;
const chartChanged=marketDataState.lastChartKey!==chartKey;
if(chartChanged){
try{Plotly.purge(c);}catch{}
marketDataState.chartBound=false;
marketDataState.lastRange=null;
marketDataState.lastChartKey=chartKey;
}
const x=rows.map(d=>klineShanghaiAxisIso(d.timestamp)),o=rows.map(d=>d.open),h=rows.map(d=>d.high),l=rows.map(d=>d.low),cl=rows.map(d=>d.close),v=rows.map(d=>d.volume),vc=rows.map(d=>d.close>=d.open?'#1f9d63':'#d9534f');
const minLow=Math.min(...l);
const maxHigh=Math.max(...h);
const priceSpan=Math.max(Math.abs(maxHigh-minLow), Math.abs(maxHigh||0)*0.002, Number.MIN_VALUE);
const pricePad=priceSpan*0.08;
const resetView=!preserveRange||chartChanged||!marketDataState.lastRange;
const layout={paper_bgcolor:'#111723',plot_bgcolor:'#111723',font:{color:'#d7dde8'},margin:{l:50,r:62,t:10,b:28},showlegend:false,dragmode:'pan',uirevision:chartKey,xaxis:plotlyTimeAxis({domain:[0,1],anchor:'y',rangeslider:{visible:false}}),yaxis:{...MarketDisplay.priceAxis(cl.at(-1)),domain:[.28,1],side:'right',showgrid:true,gridcolor:'#283242',automargin:true,autorange:resetView,range:resetView?[minLow-pricePad,maxHigh+pricePad]:undefined},xaxis2:plotlyTimeAxis({domain:[0,1],anchor:'y2',matches:'x'}),yaxis2:{domain:[0,.22],side:'right',showgrid:true,gridcolor:'#283242',automargin:true,autorange:true},hovermode:'x unified'};
if(!resetView&&marketDataState.lastRange?.start&&marketDataState.lastRange?.end){layout.xaxis.range=[marketDataState.lastRange.start,marketDataState.lastRange.end];}
Array.from(c.querySelectorAll(':scope > .kline-chart-placeholder')).forEach(el=>el.remove());
Plotly.react(c,[{type:'candlestick',x,open:o,high:h,low:l,close:cl,increasing:{line:{color:'#1f9d63'}},decreasing:{line:{color:'#d9534f'}},xaxis:'x',yaxis:'y'},{type:'bar',x,y:v,marker:{color:vc,opacity:.7},xaxis:'x2',yaxis:'y2'}],MarketDisplay.chartLayout(layout),{responsive:true,scrollZoom:true,displaylogo:false,modeBarButtonsToAdd:['drawline','drawopenpath','drawrect','eraseshape'],modeBarButtonsToRemove:['lasso2d','select2d']});
schedulePlotlyResize(document.getElementById('data')||document);
}
function resetKlineChartForSwitch(message='正在切换币种并加载新行情...'){
const c=document.getElementById('candlestick-chart');
marketDataState.bars=[];
marketDataState.chartBound=false;
marketDataState.lastRange=null;
if(!c)return;
try{if(typeof Plotly!=='undefined')Plotly.purge(c);}catch{}
c.innerHTML=`<p class="kline-chart-placeholder" style="color:var(--text-sub);text-align:center;padding:50px;">${esc(message)}</p>`;
}
async function loadMoreLeftByViewport(){
if(marketDataState.isLoadingLeft||marketDataState.isLoading)return;
const bars=marketDataState.bars||[];
if(!bars.length)return;
marketDataState.isLoadingLeft=true;
try{
const firstMs=klineToMs(bars[0]?.timestamp);
if(!Number.isFinite(firstMs)){marketDataState.isLoadingLeft=false;return;}
const endTime=new Date(firstMs-1000).toISOString();
const chunk=await fetchKlinesChunk({exchange:marketDataState.exchange,symbol:marketDataState.symbol,timeframe:marketDataState.timeframe,limit:marketDataState.limit,endTime,align:'tail',timeoutMs:30000});
if(chunk.length){marketDataState.bars=cropBars(mergeBars(chunk,marketDataState.bars));renderKlineChart(true);}else if(!isManagedAlphaSource(marketDataState.exchange)){
  const tfSec=timeframeSeconds(marketDataState.timeframe);
  const spanMs=Math.max(10*60*1000, Math.min(6*3600*1000, marketDataState.limit*tfSec*1000));
  await autoBackfillData({
    exchange:marketDataState.exchange,symbol:marketDataState.symbol,timeframe:marketDataState.timeframe,reason:'left-edge',
    startTime:new Date(Math.max(0,firstMs-spanMs)).toISOString(),
    endTime:new Date(firstMs+tfSec*1000).toISOString(),
  });
}
}catch(e){console.error(e);}
marketDataState.isLoadingLeft=false;
}
async function loadMoreRightByViewport(){
if(marketDataState.isLoadingRight||marketDataState.isLoading)return;
const bars=marketDataState.bars||[];
if(!bars.length)return;
marketDataState.isLoadingRight=true;
try{
const lastMs=klineToMs(bars[bars.length-1]?.timestamp);
if(!Number.isFinite(lastMs)){marketDataState.isLoadingRight=false;return;}
const startTime=new Date(lastMs+1000).toISOString();
const chunk=await fetchKlinesChunk({exchange:marketDataState.exchange,symbol:marketDataState.symbol,timeframe:marketDataState.timeframe,limit:marketDataState.limit,startTime,align:'head',timeoutMs:30000});
if(chunk.length){marketDataState.bars=cropBars(mergeBars(marketDataState.bars,chunk));renderKlineChart(true);}else if(!isManagedAlphaSource(marketDataState.exchange)){
  const tfSec=timeframeSeconds(marketDataState.timeframe);
  const spanMs=Math.max(10*60*1000, Math.min(4*3600*1000, marketDataState.limit*tfSec*1000));
  await autoBackfillData({
    exchange:marketDataState.exchange,symbol:marketDataState.symbol,timeframe:marketDataState.timeframe,reason:'right-edge',
    startTime:new Date(Math.max(0,lastMs-tfSec*1000)).toISOString(),
    endTime:new Date(Date.now()+spanMs).toISOString(),
  });
}
}catch(e){console.error(e);}
marketDataState.isLoadingRight=false;
}
function bindKlineChartEvents(){
const c=document.getElementById('candlestick-chart');
if(!c||marketDataState.chartBound)return;
marketDataState.chartBound=true;
c.on('plotly_relayout',evt=>{
const s=evt['xaxis.range[0]'],e=evt['xaxis.range[1]'];
if(!s||!e)return;
marketDataState.lastRange={start:s,end:e};
const bars=marketDataState.bars||[];
if(!bars.length)return;
const minMs=klineToMs(bars[0]?.timestamp);
const maxMs=klineToMs(bars[bars.length-1]?.timestamp);
const leftMs=klineAxisIsoToUtcMs(s);
const rightMs=klineAxisIsoToUtcMs(e);
if(!Number.isFinite(minMs)||!Number.isFinite(maxMs)||!Number.isFinite(leftMs)||!Number.isFinite(rightMs))return;
const span=Math.max(1000,rightMs-leftMs);
const edge=Math.max(15000,Math.floor(span*0.12));
if(leftMs-minMs<=edge)loadMoreLeftByViewport();
if(maxMs-rightMs<=edge)loadMoreRightByViewport();
});
}
async function drawK(data){
marketDataState.bars=cropBars(mergeBars([],data||[]));
marketDataState.lastRange=null; // Force autoscale on new data load
renderKlineChart(false);
bindKlineChartEvents();
}
async function refreshKlineRealtime(){
if(!isDataTabActive()||marketDataState.isLoading||marketDataState.realtimeInFlight)return;
if(!marketDataState.exchange||!marketDataState.symbol||!marketDataState.timeframe)return;
const refreshKey=`${marketDataState.exchange}|${marketDataState.symbol}|${marketDataState.timeframe}|${marketDataState.loadSeq}`;
const bars=marketDataState.bars||[];
if(!bars.length){try{await loadKlinesByForm();}catch{}return;}
marketDataState.realtimeInFlight=true;
try{
const tfSec=timeframeSeconds(marketDataState.timeframe);
const lastMs=klineToMs(bars[bars.length-1]?.timestamp);
if(!Number.isFinite(lastMs))return;
const startTime=new Date(lastMs-Math.max(1000,tfSec*3000)).toISOString();
const latest=await fetchKlinesChunk({exchange:marketDataState.exchange,symbol:marketDataState.symbol,timeframe:marketDataState.timeframe,limit:Math.min(600,marketDataState.limit),startTime,align:'head',timeoutMs:15000});
if(refreshKey!==`${marketDataState.exchange}|${marketDataState.symbol}|${marketDataState.timeframe}|${marketDataState.loadSeq}`)return;
marketDataState.lastRealtimePollAt=Date.now();
if(latest.length){marketDataState.bars=cropBars(mergeBars(marketDataState.bars,latest));renderKlineChart(true);}else if(!isManagedAlphaSource(marketDataState.exchange)&&hasLargeGap(marketDataState.bars,marketDataState.timeframe)){
  const range=inferBackfillRangeFromBars(marketDataState.bars, marketDataState.timeframe);
  await autoBackfillData({exchange:marketDataState.exchange,symbol:marketDataState.symbol,timeframe:marketDataState.timeframe,reason:'realtime-gap',...range});
}
}catch(e){console.error(e);}
finally{marketDataState.realtimeInFlight=false;}
}
function scheduleKlineRealtime(){
if(marketDataState.realtimeTimer)clearInterval(marketDataState.realtimeTimer);
marketDataState.realtimeTimer=setInterval(refreshKlineRealtime,klineRealtimeIntervalMs(marketDataState.timeframe||document.getElementById('data-timeframe')?.value||'1m'));
setTimeout(()=>{refreshKlineRealtime().catch(()=>{});},300);
}
async function loadKlinesByForm(){
const ex=document.getElementById('data-exchange').value,s=document.getElementById('data-symbol').value,tf=document.getElementById('data-timeframe').value,l=parseInt(document.getElementById('data-limit').value||'1200',10);
const managedSource=isManagedAlphaSource(ex);
const loadSeq=marketDataState.loadSeq+1;
marketDataState.loadSeq=loadSeq;
marketDataState.exchange=ex;
marketDataState.symbol=s;
marketDataState.timeframe=tf;
marketDataState.limit=Math.max(100,Math.min(5000,l));
marketDataState.isLoading=true;
marketDataState.lastRange=null;
resetKlineChartForSwitch(`正在加载 ${s} ${tf} 行情...`);
try{
let actualExchange=ex;
const isSubSecond=String(tf||'').endsWith('s');
let data=await fetchKlinesChunk({exchange:ex,symbol:s,timeframe:tf,limit:marketDataState.limit,align:'tail',timeoutMs:isSubSecond?35000:45000});
if(!data.length&&ex!=='binance'&&!managedSource){
const alt='binance';
const altData=await fetchKlinesChunk({exchange:alt,symbol:s,timeframe:tf,limit:marketDataState.limit,align:'tail',timeoutMs:isSubSecond?35000:45000});
if(altData.length){
data=altData;
actualExchange=alt;
const exSel=document.getElementById('data-exchange');
if(exSel)exSel.value=alt;
notify(`当前 ${ex} 数据不足，已自动切换到 ${alt}`);
}
}
if(!data.length){
if(managedSource){
  throw new Error(`${s} ${tf} 尚未进入 Alpha 采集库；请选择已采集周期或等待下一轮后台采集`);
}
await autoBackfillData({exchange:actualExchange,symbol:s,timeframe:tf,reason:'initial-load'});
await new Promise(r=>setTimeout(r,isSubSecond?1800:900));
data=await fetchKlinesChunk({exchange:actualExchange,symbol:s,timeframe:tf,limit:marketDataState.limit,align:'tail',timeoutMs:isSubSecond?40000:50000});
}
if(loadSeq!==marketDataState.loadSeq)return;
if(!data.length){throw new Error(`${s} ${tf} 暂无可用数据，已触发后台自动补数，请稍后再试`);}
marketDataState.exchange=actualExchange;
await drawK(data);
updateDataBoardSummary();
void loadDataHistoryCoverage({exchange:actualExchange,symbol:s,timeframe:tf,loadSeq});
if(loadSeq===marketDataState.loadSeq)scheduleKlineRealtime();
if(!managedSource&&hasLargeGap(marketDataState.bars,marketDataState.timeframe)){
  const range=inferBackfillRangeFromBars(marketDataState.bars, marketDataState.timeframe);
  await autoBackfillData({exchange:actualExchange,symbol:s,timeframe:tf,reason:'gap-check',...range});
}

}catch(err){
if(loadSeq===marketDataState.loadSeq){
  resetKlineChartForSwitch(`行情加载失败: ${err?.message||err}`);
}
throw err;
}finally{
if(loadSeq===marketDataState.loadSeq)marketDataState.isLoading=false;
}
}
function updateDataBoardSummary(){
  const bars=Array.isArray(marketDataState.bars)?marketDataState.bars:[];
  const symbol=marketDataState.symbol||document.getElementById('data-symbol')?.value||'--';
  const exchange=marketDataState.exchange||document.getElementById('data-exchange')?.value||'--';
  const tf=marketDataState.timeframe||document.getElementById('data-timeframe')?.value||'--';
  const put=(id,value)=>{const el=document.getElementById(id);if(el)el.textContent=String(value);};
  put('data-board-symbol',symbol); put('data-board-exchange',String(exchange).toUpperCase()); put('data-board-bars',bars.length?bars.length.toLocaleString('en-US'):'--'); put('data-board-timeframe',tf);
  if(bars.length){
    const first=bars[0].timestamp, last=bars[bars.length-1].timestamp;
    const firstMs=new Date(first).getTime(), lastMs=new Date(last).getTime();
    const spanDays=Number.isFinite(firstMs)&&Number.isFinite(lastMs)?Math.max(0,(lastMs-firstMs)/86400000):null;
    put('data-board-coverage',`${fmtDateTime(first)} → ${fmtDateTime(last)}`);
    put('data-board-coverage-note',`${bars.length.toLocaleString('zh-CN')} 根 K 线${spanDays!==null?` · 覆盖 ${spanDays>=2?spanDays.toFixed(1)+' 天':Math.round(spanDays*24)+' 小时'}`:''}`);
  } else { put('data-board-coverage','--'); put('data-board-coverage-note','等待行情'); }
  const status=document.getElementById('data-board-source-status');
  if(status){status.textContent=bars.length?'数据可用':'等待数据';status.classList.toggle('is-ready',!!bars.length);}
  document.querySelectorAll('[data-data-preset]').forEach(btn=>btn.setAttribute('aria-pressed',String(btn.dataset.dataPreset===`${symbol}|${tf}`)));
}
async function loadDataHistoryCoverage({exchange,symbol,timeframe,loadSeq}){
  const range=document.getElementById('data-board-history'),note=document.getElementById('data-board-history-note');
  if(!range||!note)return;
  range.textContent='查询中…';note.textContent='本地历史库，独立于图表加载条数';
  try{
    const data=await api(`/data/coverage?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}`,{timeoutMs:30000});
    if(loadSeq!==marketDataState.loadSeq)return;
    // Historical parquet indexes are UTC even when the API omits the offset.
    const utc=value=>/(?:Z|[+-]\d{2}:?\d{2})$/i.test(String(value))?value:`${value}Z`;
    range.textContent=data.has_data?`${fmtDateTime(utc(data.start))} → ${fmtDateTime(utc(data.end))}`:'暂无本地历史数据';
    note.textContent=data.has_data?`${Number(data.count).toLocaleString('zh-CN')} 根 · 跨 ${Number(data.days)} 天 · 期间可能有缺口`:'图表中的实时行情不等于已保存的历史数据';
  }catch(err){if(loadSeq!==marketDataState.loadSeq)return;range.textContent='查询失败';note.textContent='历史库范围暂不可用，图表行情仍可查看';}
}
async function loadDataSymbolOptions(exchange, selectIds=['data-symbol','download-symbol']){
try{
const ex=String(exchange||'binance').trim().toLowerCase()||'binance';
const resp=await api(`/data/symbols?exchange=${encodeURIComponent(ex)}`,{timeoutMs:15000});
const symbols=(Array.isArray(resp?.symbols)?resp.symbols:[]).filter(Boolean);
const symbolMeta=(resp?.symbol_meta&&typeof resp.symbol_meta==='object')?resp.symbol_meta:{};
if(selectIds.includes('data-symbol'))updateDataTimeframeOptions(resp?.timeframes||[],isManagedAlphaSource(ex));
if(!symbols.length){
  if(selectIds.includes('data-symbol'))await loadDataSourceStatus(ex).catch(()=>{});
  return;
}
selectIds.forEach(id=>{
const el=document.getElementById(id);
if(!el)return;
const current=String(el.value||'BTC/USDT');
el.innerHTML=symbols.map(sym=>{
  const meta=symbolMeta?.[sym]||{};
  const display=String(meta.display_symbol||'').trim();
  const name=String(meta.name||'').trim();
  const quote=String(meta.quote_asset||'').trim();
  const chain=String(meta.chain_name||'').trim();
  const stableId=String(sym||'').split('/')[0];
  const label=isManagedAlphaSource(ex)?[display||stableId,name,stableId,quote,chain].filter(Boolean).join(' · '):sym;
  const title=isManagedAlphaSource(ex)?`${stableId} · 实际市场 ${meta.official_symbol||'--'} · ${chain||'未知链'}`:'';
  return `<option value="${esc(sym)}" title="${esc(title)}"${sym===current?' selected':''}>${esc(label)}</option>`;
}).join('');
el.value=symbols.includes(current)?current:(symbols.includes('BTC/USDT')?'BTC/USDT':symbols[0]);
});
if(selectIds.includes('data-symbol'))await loadDataSourceStatus(ex).catch(()=>{});
}catch(e){console.warn('loadDataSymbolOptions failed',e?.message||e);}
}
function updateDataTimeframeOptions(timeframes,managed){
const select=document.getElementById('data-timeframe');
if(!select)return;
const supported=new Set((Array.isArray(timeframes)?timeframes:[]).map(value=>String(value||'').trim()).filter(Boolean));
Array.from(select.options||[]).forEach(option=>{
  option.disabled=Boolean(managed&&supported.size&&!supported.has(String(option.value||'')));
});
if(managed&&supported.size&&!supported.has(String(select.value||''))){
  const fallback=Array.from(select.options||[]).find(option=>supported.has(String(option.value||'')));
  if(fallback)select.value=fallback.value;
}
}
function updateDataSourceControls(status){
const managed=String(status?.source_type||'')==='managed_collector'||isManagedAlphaSource(status?.exchange);
const capabilities=status?.capabilities||{};
[
  ['btn-integrity-repair',managed&&!capabilities.repair,'Alpha 数据由采集器自动补齐'],
  ['btn-reconnect',managed&&!capabilities.exchange_reconnect,'Alpha 数据源不使用交易所连接器'],
  ['btn-cross-validate',managed,'Alpha 标识不能与普通交易所交易对直接交叉验证'],
].forEach(([id,disabled,title])=>{
  const button=document.getElementById(id);
  if(!button)return;
  button.disabled=Boolean(disabled);
  button.title=disabled?title:'';
});
}
function renderDataSourceStatus(status){
const el=document.getElementById('data-source-status');
if(!el)return;
const managed=String(status?.source_type||'')==='managed_collector'||isManagedAlphaSource(status?.exchange);
const state=String(status?.state||'unavailable').toLowerCase();
const stateLabel=status?.stale?'更新延迟':({ready:'正常',running:'采集中',degraded:'降级',failed:'失败',disabled:'已停用',unavailable:'不可用',not_started:'未启动'}[state]||state);
const coverage=Array.isArray(status?.timeframe_coverage)?status.timeframe_coverage:[];
const coverageText=coverage.map(row=>`${row.timeframe} ${Number(row.symbol_count||0)}币/${Number(row.rows||0).toLocaleString('zh-CN')}根`).join(' · ');
const primary=managed
  ?`Binance Alpha 后台采集`
  :`${String(status?.exchange||'').toUpperCase()} 本地数据`;
const detail=managed
  ?`${Number(status?.symbol_count||0)} 个标的 · ${Number(status?.kline_rows||0).toLocaleString('zh-CN')} 根K线 · 最近成功 ${status?.last_success_at?fmtDateTime(status.last_success_at):'--'}`
  :`${Number(status?.local_symbol_count||0)} 个本地币种 · 自动补齐缺失数据`;
el.innerHTML=`
  <div class="data-source-status-head"><span class="status-badge ${status?.stale?'warning':['failed','unavailable'].includes(state)?'negative':''}">${esc(stateLabel)}</span><span>${esc(primary)}</span></div>
  ${status?.message&&status.message!==detail?`<div class="data-source-status-detail">${esc(status.message)}</div>`:''}
  <div class="data-source-status-detail">${esc(detail)}${coverageText?`<br>${esc(coverageText)}`:''}</div>`;
updateDataSourceControls(status);
}
async function loadDataSourceStatus(exchange){
const ex=String(exchange||document.getElementById('data-exchange')?.value||'binance').trim().toLowerCase()||'binance';
const status=await api(`/data/source/status?exchange=${encodeURIComponent(ex)}`,{timeoutMs:15000});
if(String(document.getElementById('data-exchange')?.value||'').trim().toLowerCase()===ex){
  renderDataSourceStatus(status);
}
if(isManagedAlphaSource(ex))renderManagedDataSources([status]);
return status;
}
async function loadManagedDataSourceStatus(){
const status=await api('/data/source/status?exchange=binance_alpha',{timeoutMs:15000});
renderManagedDataSources([status]);
return status;
}
function getSelectValues(id){
const el=document.getElementById(id);
if(!el)return[];
if(el instanceof HTMLSelectElement && el.multiple){
return Array.from(el.selectedOptions||[]).map(opt=>String(opt.value||'').trim()).filter(Boolean);
}
const raw=String(el.value||'').trim();
return raw?[raw]:[];
}
function setSelectValues(id, values, fallback='BTC/USDT'){
const el=document.getElementById(id);
if(!el)return;
const wanted=(Array.isArray(values)?values:[values]).map(v=>String(v||'').trim()).filter(Boolean);
if(el instanceof HTMLSelectElement && el.multiple){
  const chosen=new Set((wanted.length?wanted:[fallback]).map(v=>String(v||'').trim()));
  Array.from(el.options||[]).forEach(opt=>{opt.selected=chosen.has(String(opt.value||'').trim());});
  if(!Array.from(el.selectedOptions||[]).length && el.options.length){
    el.options[0].selected=true;
  }
  return;
}
el.value=String((wanted[0]||fallback)||fallback);
}
async function loadResearchSymbolOptions(exchange,options={}){
const attempt=Math.max(0,Number(options?.attempt||0));
const quiet=options?.quiet===true;
const renderResearchSymbolSelects=symbols=>{
  const normalized=[];
  const seen=new Set();
  (Array.isArray(symbols)?symbols:[]).forEach(sym=>{
    const text=String(sym||'').trim();
    if(!text||seen.has(text))return;
    seen.add(text);
    normalized.push(text);
  });
  const finalSymbols=normalized.length?normalized:[...RESEARCH_DEFAULT_SYMBOLS];
  const primary=document.getElementById('research-symbol');
  if(primary){
    const current=String(primary.value||'BTC/USDT').trim()||'BTC/USDT';
    primary.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${sym===current?' selected':''}>${esc(sym)}</option>`).join('');
    primary.value=finalSymbols.includes(current)?current:(finalSymbols.includes('BTC/USDT')?'BTC/USDT':finalSymbols[0]);
  }
  const multi=document.getElementById('research-symbols');
  if(multi){
    const currentSet=new Set(getSelectValues('research-symbols'));
    const chosen=currentSet.size?currentSet:new Set(RESEARCH_DEFAULT_SYMBOLS.filter(sym=>finalSymbols.includes(sym)));
    multi.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${chosen.has(sym)?' selected':''}>${esc(sym)}</option>`).join('');
    if(!Array.from(multi.selectedOptions||[]).length && multi.options.length){
      const fallbackList=RESEARCH_DEFAULT_SYMBOLS.filter(sym=>finalSymbols.includes(sym)).slice(0,Math.min(30,multi.options.length));
      setSelectValues('research-symbols',fallbackList.length?fallbackList:[multi.options[0].value]);
    }
  }
};
renderResearchSymbolSelects(RESEARCH_DEFAULT_SYMBOLS);
renderResearchStatusCards();
try{
const ex=String(exchange||getResearchExchange()||'binance').trim().toLowerCase()||'binance';
const resp=await api(`/data/research/symbols?exchange=${encodeURIComponent(ex)}`,{timeoutMs:15000});
const symbols=(Array.isArray(resp?.symbols)?resp.symbols:[]).filter(Boolean);
if(symbols.length)renderResearchSymbolSelects(symbols);
if(loadResearchSymbolOptions.retryTimer){
  clearTimeout(loadResearchSymbolOptions.retryTimer);
  loadResearchSymbolOptions.retryTimer=null;
}
renderResearchStatusCards();
}catch(e){
const ex=String(exchange||getResearchExchange()||'binance').trim().toLowerCase()||'binance';
const message=String(e?.message||e);
const isTimeout=/接口超时|timeout/i.test(message);
if(isTimeout&&attempt<2){
  if(loadResearchSymbolOptions.retryTimer)clearTimeout(loadResearchSymbolOptions.retryTimer);
  loadResearchSymbolOptions.retryTimer=setTimeout(()=>{
    loadResearchSymbolOptions(ex,{attempt:attempt+1,quiet:true});
  },4000*(attempt+1));
}
renderResearchStatusCards();
if(isTimeout){
  if(!quiet)console.info('loadResearchSymbolOptions timeout; using defaults for now',message);
  return;
}
if(!quiet)console.warn('loadResearchSymbolOptions failed',message);
}
}
const DATA_DOWNLOAD_MAX_BATCH_SYMBOLS=100;
function mapDownloadTaskStatus(status){
const key=String(status||'').trim().toLowerCase();
return({pending:'排队中',running:'下载中',completed:'已完成',failed:'失败',cancelled:'已取消'}[key]||'处理中');
}
function formatDownloadProgressText(task){
const pct=Number(task?.progress_pct??task?.progress?.progress_pct);
return Number.isFinite(pct)&&pct>0?`${pct>=100?pct.toFixed(0):pct.toFixed(1)}%`:'--';
}
function formatDownloadTaskLine(task){
const symbol=String(task?.symbol||task?.task_id||'-').trim()||'-';
const statusText=mapDownloadTaskStatus(task?.status);
const pctText=formatDownloadProgressText(task);
const downloaded=Number(task?.downloaded_candles??task?.progress?.downloaded_candles??task?.result?.count??0);
const estimated=Number(task?.estimated_total_candles??task?.progress?.estimated_total_candles??0);
const total=Number(task?.total_candles??task?.progress?.total_candles??task?.result?.count??0);
const countText=estimated>0
  ?`${downloaded.toLocaleString('zh-CN')} / ${estimated.toLocaleString('zh-CN')}`
  :(Math.max(downloaded,total)).toLocaleString('zh-CN');
const cursor=task?.current_time?fmtDateTime(task.current_time):'--';
const retries=Math.max(Number(task?.retry_count||task?.progress?.retry_count||0),0);
const msg=String(task?.status_message||task?.progress?.message||'').trim();
const err=String(task?.error||task?.last_error||task?.progress?.last_error||'').trim();
const extras=[
  `进度 ${pctText}`,
  `K线 ${countText}`,
  cursor!=='--'?`游标 ${cursor}`:'',
  retries>0?`重试 ${retries}`:'',
  msg,
  err&&err!==msg?`错误 ${err}`:'',
].filter(Boolean);
return `${statusText} ${symbol}${extras.length?` | ${extras.join(' | ')}`:''}`;
}
function formatSingleDownloadTaskSummary(task,fallback={}){
const statusText=mapDownloadTaskStatus(task?.status);
const symbol=task?.symbol||fallback?.symbol||'-';
const timeframe=task?.timeframe||fallback?.timeframe||'-';
const count=Number(task?.result?.count??task?.total_candles??task?.downloaded_candles??0);
const start=task?.result?.start||task?.start_time||fallback?.start_time||'-';
const end=task?.result?.end||task?.end_time||fallback?.end_time||'现在';
const lines=[
  `历史下载任务`,
  `状态: ${statusText}`,
  `交易对: ${symbol}`,
  `周期: ${timeframe}`,
  `K线数量: ${count.toLocaleString('zh-CN')}`,
  `范围: ${start} -> ${end}`,
];
const detailLine=formatDownloadTaskLine(task);
if(detailLine)lines.push(detailLine);
return lines.join('\n');
}
async function pollDownloadTask(taskId,{timeoutMs=12*60*1000,intervalMs=2500,onUpdate=null}={}){
const start=Date.now();
let lastTask=null;
while(Date.now()-start<timeoutMs){
const task=await api(`/data/download/tasks/${encodeURIComponent(taskId)}`,{timeoutMs:15000});
lastTask=task||lastTask;
if(typeof onUpdate==='function')onUpdate(task||null);
if(task?.status==='completed')return task;
if(task?.status==='failed')throw new Error(task?.error||task?.last_error||task?.status_message||'后台下载失败');
await new Promise(r=>setTimeout(r,intervalMs));
}
const timeoutDetail=lastTask?`${lastTask?.symbol||taskId} ${mapDownloadTaskStatus(lastTask?.status)}${lastTask?.status_message?`：${lastTask.status_message}`:''}`:taskId;
const err=new Error(`后台下载仍在进行，前台等待已超时: ${timeoutDetail}`);
err.isDownloadPollTimeout=true;
err.partialTask=lastTask;
err.taskId=taskId;
throw err;
}
async function pollBatchDownloadTasks(taskIds,{timeoutMs=25*60*1000,intervalMs=3000,onUpdate=null}={}){
const ids=Array.from(new Set((Array.isArray(taskIds)?taskIds:[]).map(v=>String(v||'').trim()).filter(Boolean)));
if(!ids.length)return[];
const start=Date.now();
let lastTasks=[];
while(Date.now()-start<timeoutMs){
  const resp=await api(`/data/download/tasks?task_ids=${encodeURIComponent(ids.join(','))}`,{timeoutMs:15000});
  const tasks=Array.isArray(resp?.tasks)?resp.tasks:[];
  const taskMap=new Map(tasks.map(task=>[String(task?.task_id||'').trim(),task]));
  const matched=ids.map(id=>taskMap.get(id)).filter(Boolean);
  if(matched.length)lastTasks=matched;
  if(typeof onUpdate==='function')onUpdate(matched,resp||null);
  if(matched.length===ids.length&&matched.every(task=>['completed','failed'].includes(String(task?.status||'')))){
    return ids.map(id=>taskMap.get(id)).filter(Boolean);
  }
  await new Promise(r=>setTimeout(r,intervalMs));
}
const lastSummary=lastTasks.length?lastTasks.map(task=>`${task?.symbol||task?.task_id}:${mapDownloadTaskStatus(task?.status)}`).join(' / '):`${ids.length} 个任务`;
const err=new Error(`批量下载仍在后台进行，前台等待已超时: ${lastSummary}`);
err.isDownloadPollTimeout=true;
err.partialTasks=lastTasks;
err.taskIds=ids;
throw err;
}
function getDownloadOutputEl(){return document.getElementById('download-output');}
function getResearchRefreshStatusEl(){return document.getElementById('download-research-refresh-status');}
function formatResearchRefreshStatus(payload,{multiline=false}={}){
const task=payload?.task||{};
const summary=payload?.summary||{};
const state=String(task?.state_label||task?.state||'未注册').trim()||'未注册';
const lastRun=task?.last_run_time?fmtDateTime(task.last_run_time):'--';
const nextRun=task?.next_run_time?fmtDateTime(task.next_run_time):'--';
const summaryUpdated=summary?.updated_at?fmtDateTime(summary.updated_at):(summary?.timestamp?fmtDateTime(summary.timestamp):'--');
const summaryState=String(summary?.status||'').trim();
const timeframes=(Array.isArray(summary?.timeframes)?summary.timeframes:[]).filter(Boolean);
const secondsSymbols=(Array.isArray(summary?.seconds_symbols)?summary.seconds_symbols:[]).filter(Boolean);
const lines=[
  `研究币池增量追平: ${state}`,
  `最近执行: ${lastRun} / 下次执行: ${nextRun}`,
  `最近摘要: ${summaryUpdated} / rows ${Number(summary?.downloaded_rows_total||0).toLocaleString('zh-CN')} / failures ${Number(summary?.failures_count||0)}`
];
if(summaryState)lines.push(`摘要状态: ${summaryState}`);
if(timeframes.length||secondsSymbols.length){
  lines.push(`当前配置: ${timeframes.length?timeframes.join(' / '):'--'}${secondsSymbols.length?` / 空闲 1s ${secondsSymbols.join(', ')}`:''}`);
}
if(task?.error)lines.push(`任务错误: ${task.error}`);
if(summary?.error)lines.push(`摘要错误: ${summary.error}`);
return multiline?lines.join('\n'):lines.slice(0,4).join(' ｜ ');
}
async function loadResearchUniverseRefreshStatus({silent=false}={}){
const statusEl=getResearchRefreshStatusEl();
try{
  const payload=await api('/data/research/refresh/status',{timeoutMs:15000});
  if(statusEl)statusEl.textContent=`研究币池增量追平状态：${formatResearchRefreshStatus(payload)}`;
  return payload;
}catch(err){
  if(statusEl)statusEl.textContent=`研究币池增量追平状态读取失败: ${err.message}`;
  if(!silent)notify(`研究币池增量追平状态读取失败: ${err.message}`,true);
  throw err;
}
}
async function triggerResearchUniverseRefresh(btn){
const downloadOut=getDownloadOutputEl();
const statusEl=getResearchRefreshStatusEl();
const prevText=btn?btn.textContent:'';
try{
  if(btn){btn.disabled=true;btn.textContent='启动中...';}
  if(statusEl)statusEl.textContent='研究币池增量追平状态：正在启动...';
  const payload=await api('/data/research/refresh/start',{method:'POST',timeoutMs:90000});
  if(downloadOut)downloadOut.textContent=formatResearchRefreshStatus(payload,{multiline:true});
  if(statusEl)statusEl.textContent=`研究币池增量追平状态：${formatResearchRefreshStatus(payload)}`;
  notify(payload?.message||'研究币池增量追平已触发');
  setTimeout(()=>{loadResearchUniverseRefreshStatus({silent:true}).catch(()=>{});},3000);
  return payload;
}catch(err){
  if(downloadOut)downloadOut.textContent=`研究币池增量追平启动失败: ${err.message}`;
  if(statusEl)statusEl.textContent=`研究币池增量追平状态：启动失败 - ${err.message}`;
  notify(`研究币池增量追平启动失败: ${err.message}`,true);
  throw err;
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText;}
}
}
function parseDownloadBatchSymbols(raw,fallback=''){
const text=String(raw||'').trim();
const source=text||String(fallback||'').trim();
if(!source)return[];
return Array.from(new Set(source.split(/[\s,;，、]+/).map(item=>String(item||'').trim().toUpperCase()).filter(Boolean).map(item=>item.includes('/')?item:`${item}/USDT`)));
}
function normalizeDownloadSymbolList(symbols,limit=0){
const raw=Array.isArray(symbols)?symbols.join('\n'):String(symbols||'');
const normalized=parseDownloadBatchSymbols(raw,'');
const max=Number(limit||0);
return max>0?normalized.slice(0,max):normalized;
}
function setDownloadBatchSymbols(symbols,{label='批量币种',exchange='',source='',warning='',limit=0}={}){
const normalized=normalizeDownloadSymbolList(symbols,limit);
const textarea=document.getElementById('download-symbols-batch');
const downloadOut=getDownloadOutputEl();
if(textarea)textarea.value=normalized.join('\n');
const lines=[
  `已填入${label}`,
  `交易所: ${exchange||String(document.getElementById('download-exchange')?.value||'binance').trim()||'binance'}`,
  `币种数: ${normalized.length}`,
  `Symbols: ${normalized.join(', ')||'-'}`,
  '下一步: 选择周期和时间范围后点击「开始下载」，用于补齐本地K线数据源。'
];
if(source)lines.splice(3,0,`来源: ${source}`);
if(warning)lines.push(`提示: ${warning}`);
if(downloadOut)downloadOut.textContent=lines.join('\n');
return normalized;
}
async function fillDownloadBatchFromResearchSymbols({btn=null,label='研究币池',includeMajor=true,limit=30}={}){
const ex=String(document.getElementById('download-exchange')?.value||'binance').trim()||'binance';
const prevText=btn?btn.textContent:'';
try{
  if(btn){btn.disabled=true;btn.textContent='读取中...';}
  const endpoint=`/data/research/symbols?exchange=${encodeURIComponent(ex)}${includeMajor?'':'&include_major=false'}`;
  const resp=await api(endpoint,{timeoutMs:15000});
  const fallbackLimit=Number(resp?.default_count||limit||30);
  const symbols=(Array.isArray(resp?.symbols)?resp.symbols:[]);
  const filled=setDownloadBatchSymbols(symbols,{
    label,
    exchange:ex,
    source:resp?.source||resp?.fallback_source||'research_symbols',
    warning:resp?.warning||'',
    limit:limit>0?limit:fallbackLimit,
  });
  notify(`已填入${label}: ${filled.length} 个币种`);
  return filled;
}catch(err){
  const downloadOut=getDownloadOutputEl();
  if(downloadOut)downloadOut.textContent=`填入${label}失败: ${err.message}`;
  notify(`填入${label}失败: ${err.message}`,true);
  throw err;
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText;}
}
}
// Static fallback list — kept in sync with ALTCOIN_WATCHLIST in
// core/research/altcoin_radar_universe.py. Used when the API call fails so the
// user can still drive a download batch (10s timeouts have happened during
// server cold-start while the altcoin module's transitive imports load).
const ALTCOIN_WATCHLIST_FALLBACK=[
  'SOL/USDT','AVAX/USDT','NEAR/USDT','APT/USDT','SUI/USDT','INJ/USDT','SEI/USDT','TIA/USDT',
  'ORDI/USDT','SATS/USDT','RATS/USDT','STX/USDT',
  'PEPE/USDT','FLOKI/USDT','BONK/USDT','WIF/USDT','BOME/USDT','MEME/USDT','NEIRO/USDT','TURBO/USDT','POPCAT/USDT','MEW/USDT','PNUT/USDT','GOAT/USDT',
  'TAO/USDT','FET/USDT','AGIX/USDT','RENDER/USDT','AKT/USDT','OCEAN/USDT','WLD/USDT','AI16Z/USDT','VIRTUAL/USDT','ARKM/USDT',
  'ONDO/USDT','HNT/USDT','IOTX/USDT','GRT/USDT','POL/USDT',
  'GMX/USDT','GNS/USDT','JOE/USDT','AAVE/USDT','UNI/USDT','MKR/USDT','CRV/USDT','PENDLE/USDT','DYDX/USDT','ENA/USDT','ETHFI/USDT',
  'AXS/USDT','SAND/USDT','MANA/USDT','GALA/USDT','IMX/USDT','BEAM/USDT','PIXEL/USDT',
  'PYTH/USDT','JTO/USDT','JUP/USDT','W/USDT','KMNO/USDT','DRIFT/USDT',
  'BGB/USDT','GT/USDT','OKB/USDT','BNB/USDT',
  'ARB/USDT','OP/USDT','STRK/USDT','MANTA/USDT','ALT/USDT','ZETA/USDT','ZK/USDT','BLAST/USDT',
  'PYUSD/USDT','EIGEN/USDT','REZ/USDT','IO/USDT','ZRO/USDT','OMNI/USDT','USUAL/USDT','MOVE/USDT','ME/USDT','VANA/USDT',
];
async function fillDownloadBatchFromAltcoinWatchlist({btn=null}={}){
const ex=String(document.getElementById('download-exchange')?.value||'binance').trim()||'binance';
const prevText=btn?btn.textContent:'';
const label='雷达 Watchlist';
try{
  if(btn){btn.disabled=true;btn.textContent='读取中...';}
  // Bumped 10s→20s: the altcoin module pulls in ~7K-line web.api.data plus
  // CoinGlass/DB deps; first-request cold start was hitting the 10s wall.
  const resp=await api('/altcoin/radar/watchlist',{timeoutMs:20000});
  const symbols=Array.isArray(resp?.symbols)?resp.symbols:[];
  const filled=setDownloadBatchSymbols(symbols,{
    label,
    exchange:ex,
    source:'altcoin_radar_watchlist',
  });
  notify(`已填入${label}: ${filled.length} 个币种`);
  return filled;
}catch(err){
  // Fallback: even with a 20s timeout, transient outages shouldn't strand the
  // user. Use the bundled static list so a download batch can still be filed,
  // and surface the API error so they know to retry/refresh later.
  const fallbackSymbols=ALTCOIN_WATCHLIST_FALLBACK.slice();
  try{
    const filled=setDownloadBatchSymbols(fallbackSymbols,{
      label:`${label}（离线兜底）`,
      exchange:ex,
      source:'altcoin_radar_watchlist_static_fallback',
      warning:`实时接口失败 (${err.message})，已使用本地静态币池兜底。请稍后刷新页面再试以拿到最新管理结果。`,
    });
    notify(`接口失败，已用本地兜底列表填入 ${filled.length} 个币种`,true);
    return filled;
  }catch(fallbackErr){
    const downloadOut=getDownloadOutputEl();
    if(downloadOut)downloadOut.textContent=`填入${label}失败: ${err.message}`;
    notify(`填入${label}失败: ${err.message}`,true);
    throw err;
  }
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText;}
}
}
function getDownloadDateRange(){
const startRaw=String(document.getElementById('download-start-date')?.value||'').trim();
const endRaw=String(document.getElementById('download-end-date')?.value||'').trim();
if((startRaw&&!endRaw)||(!startRaw&&endRaw)){
  throw new Error('开始日期和结束日期需要同时填写；如果想按回溯天数下载，请清空两个日期。');
}
if(startRaw&&endRaw&&startRaw>endRaw){
  throw new Error('开始日期不能晚于结束日期。');
}
return{
  start_time:startRaw?`${startRaw}T00:00:00`:null,
  end_time:endRaw?`${endRaw}T23:59:59`:null,
};
}
function updateDownloadTimeMode(){
const startRaw=String(document.getElementById('download-start-date')?.value||'').trim();
const endRaw=String(document.getElementById('download-end-date')?.value||'').trim();
const daysEl=document.getElementById('download-days');
const helpEl=document.getElementById('download-days-help');
const hasBoth=Boolean(startRaw&&endRaw);
const hasPartial=Boolean((startRaw&&!endRaw)||(!startRaw&&endRaw));
if(daysEl){
  daysEl.disabled=hasBoth;
  daysEl.title=hasBoth?'已选择起止日期，回溯天数不参与本次下载。':'';
}
if(helpEl){
  helpEl.textContent=hasBoth
    ?'已选择起止日期，下载将按精确区间执行，回溯天数不参与本次下载。'
    :hasPartial
      ?'开始日期和结束日期需要同时填写；或清空两个日期后按回溯天数下载。'
      :'未填写开始/结束日期时，按回溯天数下载；填写起止日期后将按精确区间下载。';
}
}
function getDownloadRequestedDays(tf,range={}){
const inputEl=document.getElementById('download-days');
const rawValue=Number(inputEl?.value||0);
const fallback=guessDataDownloadDays(tf);
const manualDays=Number.isFinite(rawValue)&&rawValue>0?Math.round(rawValue):fallback;
if(range?.start_time&&range?.end_time)return guessDataDownloadDays(tf,range.start_time,range.end_time);
return Math.max(1,Math.min(1200,manualDays));
}
function formatDownloadBatchSummary(payload,tasks=[]){
const symbols=Array.isArray(payload?.symbols)?payload.symbols:[];
const taskIds=Array.isArray(payload?.task_ids)?payload.task_ids:[];
const taskRows=Array.isArray(tasks)?tasks:[];
const pending=taskRows.filter(task=>String(task?.status||'')==='pending');
const running=taskRows.filter(task=>String(task?.status||'')==='running');
const completed=taskRows.filter(task=>String(task?.status||'')==='completed');
const failed=taskRows.filter(task=>String(task?.status||'')==='failed');
const cancelled=taskRows.filter(task=>String(task?.status||'')==='cancelled');
const expectedCount=Math.max(symbols.length,taskIds.length,taskRows.length);
const missing=Math.max(0,expectedCount-taskRows.length);
const totalCount=completed.reduce((sum,task)=>sum+Number(task?.result?.count||0),0);
const detailLines=taskRows.length?taskRows.map(task=>formatDownloadTaskLine(task)).join('\n'):'任务明细: 暂无';
return [
  `批量下载: ${payload?.exchange||'-'} / ${payload?.timeframe||'-'}`,
  `时间范围: ${(payload?.start_time||'未指定')} -> ${(payload?.end_time||'现在')}`,
  `币种数量: ${symbols.length}`,
  `任务结果: 总计 ${expectedCount} / 排队 ${pending.length} / 下载中 ${running.length} / 完成 ${completed.length} / 失败 ${failed.length} / 取消 ${cancelled.length}${missing?` / 未返回 ${missing}`:''}`,
  `累计K线: ${Number(totalCount||0).toLocaleString('zh-CN')}`,
  `${symbols.length?`Symbols: ${symbols.join(', ')}`:'Symbols: -'}`,
  detailLines,
  `${pending.length||running.length||missing?`后台状态: 仍有 ${pending.length+running.length+missing} 个任务未完成，可稍后刷新任务状态。`:'后台状态: 全部任务已进入终态。'}`,
  `${failed.length?`失败详情: ${failed.map(task=>`${task.symbol||task.task_id}: ${task.error||'unknown error'}`).join(' | ')}`:'失败详情: 无'}`,
].join('\n');
}
function formatDownloadTaskListSummary(payload){
const tasks=Array.isArray(payload?.tasks)?payload.tasks:[];
const summary=payload?.summary||{};
const detailLines=tasks.length?tasks.map(task=>formatDownloadTaskLine(task)).join('\n'):'任务明细: 暂无';
return [
  `下载任务状态: ${Number(payload?.count||tasks.length||0).toLocaleString('zh-CN')} 个最近任务`,
  `任务结果: 排队 ${Number(summary.pending||0)} / 下载中 ${Number(summary.running||0)} / 完成 ${Number(summary.completed||0)} / 失败 ${Number(summary.failed||0)}`,
  detailLines,
].join('\n');
}
async function refreshDownloadTasks(btn=null){
const downloadOut=getDownloadOutputEl();
const prevText=btn?btn.textContent:'';
try{
  if(btn){btn.disabled=true;btn.textContent='刷新中...';}
  const payload=await api('/data/download/tasks?limit=50',{timeoutMs:15000});
  if(downloadOut)downloadOut.textContent=formatDownloadTaskListSummary(payload);
  notify('下载任务状态已刷新');
  return payload;
}catch(err){
  if(downloadOut)downloadOut.textContent=`下载任务状态刷新失败: ${err.message}`;
  notify(`下载任务状态刷新失败: ${err.message}`,true);
  throw err;
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText||'刷新下载任务';}
}
}
function scheduleDataChartReload(delay=180){
if(dataReloadTimer)clearTimeout(dataReloadTimer);
dataReloadTimer=setTimeout(()=>{
  loadKlinesByForm().catch(err=>console.warn('scheduleDataChartReload failed', err?.message||err));
}, Math.max(0, Number(delay||0)));
}
function guessDataDownloadDays(tf,start=null,end=null){
const t=String(tf||'1h').toLowerCase();
let fallback=365;
if(t.endsWith('s'))fallback=7;
else if(t==='1m')fallback=30;
else if(t==='5m')fallback=60;
else if(t==='15m')fallback=120;
else if(t==='1h')fallback=365;
const st=toDate(start),et=toDate(end);
if(st&&et&&et>st){
  const spanDays=Math.ceil((et.getTime()-st.getTime())/86400000)+2;
  return Math.max(1,Math.min(1200,spanDays));
}
return fallback;
}
function getDataHealthActionRows(action){
const rows=Array.isArray(dataHealthState.last?.datasets)?dataHealthState.last.datasets:[];
return rows.filter(row=>String(row?.recommended_action||'').trim()===String(action||'').trim());
}
async function executeDataHealthAction(target,{btn=null,refreshAfter=true}={}){
const action=String(target?.action||'').trim();
const exchange=String(target?.exchange||'').trim();
const symbol=String(target?.symbol||'').trim();
const timeframe=String(target?.timeframe||'').trim();
const start=String(target?.start||'').trim();
const end=String(target?.end||'').trim();
if(!action||!exchange||!symbol||!timeframe)throw new Error('缺少体检动作参数');
const notesEl=document.getElementById('data-storage-health-notes');
const prevText=btn?btn.textContent:'';
try{
  if(btn){btn.disabled=true;btn.textContent='处理中...';}
  if(action==='repair'){
    if(notesEl)notesEl.textContent=`正在补全 ${exchange} ${symbol} ${timeframe} ...`;
    try{
      await api(`/data/integrity/repair?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}`,{method:'POST',timeoutMs:120000});
    }catch(err){
      const msg=String(err?.message||'');
      if(msg.includes('无本地数据可修复')||msg.includes('404')){
        const days=guessDataDownloadDays(timeframe,start,end);
        const query=end&&start
          ?`exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}&start_time=${encodeURIComponent(start)}&end_time=${encodeURIComponent(end)}&background=true`
          :`exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}&days=${days}&background=true`;
        const dl=await api(`/data/download?${query}`,{method:'POST',timeoutMs:20000});
        if(dl?.task_id)await pollDownloadTask(dl.task_id,{timeoutMs:20*60*1000,intervalMs:3000});
        await api(`/data/integrity/repair?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}`,{method:'POST',timeoutMs:120000});
      }else{
        throw err;
      }
    }
    notify(`已补全 ${exchange} ${symbol} ${timeframe}`);
  }else if(action==='redownload'){
    if(notesEl)notesEl.textContent=`正在重拉 ${exchange} ${symbol} ${timeframe} ...`;
    const days=guessDataDownloadDays(timeframe,start,end);
    const query=end&&start
      ?`exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}&start_time=${encodeURIComponent(start)}&end_time=${encodeURIComponent(end)}&background=true`
      :`exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(timeframe)}&days=${days}&background=true`;
    const dl=await api(`/data/download?${query}`,{method:'POST',timeoutMs:20000});
    if(dl?.task_id)await pollDownloadTask(dl.task_id,{timeoutMs:20*60*1000,intervalMs:3000});
    notify(`已重拉 ${exchange} ${symbol} ${timeframe}`);
  }else{
    throw new Error(`未知动作: ${action}`);
  }
  if(document.getElementById('data-exchange')?.value===exchange&&document.getElementById('data-symbol')?.value===symbol&&document.getElementById('data-timeframe')?.value===timeframe){
    loadKlinesByForm().catch(()=>{});
  }
  if(refreshAfter)await loadDataStorageHealth(null,{skipStorage:false});
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText;}
}
}
async function runBatchDataHealthAction(action,btn){
const rows=getDataHealthActionRows(action);
if(!rows.length){notify(action==='redownload'?'当前没有需要重拉的损坏项':'当前没有需要补全的问题项',true);return;}
if(typeof confirm==='function'){
  const ok=confirm(`${action==='redownload'?'批量重拉':'批量补全'} ${rows.length} 个数据集，可能持续较久，是否继续？`);
  if(!ok)return;
}
const notesEl=document.getElementById('data-storage-health-notes');
const prevText=btn?btn.textContent:'';
let okCount=0,failCount=0;
const failures=[];
try{
  if(btn){btn.disabled=true;btn.textContent='批处理中...';}
  for(let i=0;i<rows.length;i++){
    const row=rows[i];
    if(notesEl)notesEl.textContent=`批处理进度 ${i+1}/${rows.length}: ${row.exchange} ${row.symbol} ${row.timeframe}`;
    try{
      await executeDataHealthAction({
        action,
        exchange:row.exchange,
        symbol:row.symbol,
        timeframe:row.timeframe,
        start:row.start,
        end:row.end,
      },{refreshAfter:false});
      okCount+=1;
    }catch(err){
      failCount+=1;
      failures.push(`${row.exchange} ${row.symbol} ${row.timeframe}: ${err.message}`);
    }
  }
  await loadDataStorageHealth(null,{skipStorage:false});
  if(notesEl&&failures.length){
    notesEl.textContent=`批处理完成：成功 ${okCount}，失败 ${failCount}\n${failures.slice(0,8).join('\n')}`;
  }
  notify(`${action==='redownload'?'批量重拉':'批量补全'}完成：成功 ${okCount}，失败 ${failCount}`,failCount>0);
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText;}
}
}
function bindDataStorageHealthActions(){
const tableEl=document.getElementById('data-storage-health-table');
if(!tableEl||tableEl._healthBound)return;
tableEl._healthBound=true;
tableEl.addEventListener('click',async e=>{
  const btn=e.target?.closest?.('button[data-health-action]');
  if(!btn)return;
  const action=String(btn.dataset.healthAction||'').trim();
  const exchange=String(btn.dataset.exchange||'').trim();
  const symbol=String(btn.dataset.symbol||'').trim();
  const timeframe=String(btn.dataset.timeframe||'').trim();
  const start=String(btn.dataset.start||'').trim();
  const end=String(btn.dataset.end||'').trim();
  if(!action||!exchange||!symbol||!timeframe)return;
  try{
    await executeDataHealthAction({action,exchange,symbol,timeframe,start,end},{btn});
  }catch(err){
    const notesEl=document.getElementById('data-storage-health-notes');
    if(notesEl)notesEl.textContent=`体检动作失败: ${err.message}`;
    notify(`体检动作失败: ${err.message}`,true);
  }
 });
}
function renderManagedDataSources(managedSources){
const managedEl=document.getElementById('data-managed-sources');
if(!managedEl)return;
const sources=Array.isArray(managedSources)?managedSources:[];
managedEl.innerHTML=!sources.length
  ?'<div class="list-item"><span>后台托管数据源</span><span>暂无数据</span></div>'
  :sources.map(source=>{
    const state=String(source?.state||'--');
    const statusText=source?.stale?'更新延迟':({ready:'正常',running:'采集中',degraded:'降级',failed:'失败',disabled:'已停用',not_started:'未启动'}[state]||state);
    const timeframes=(Array.isArray(source?.timeframes)?source.timeframes:[]).join(' / ')||'--';
    const retention=source?.retention||{};
    const retentionText=retention.kline_days?`保留 K线 ≥${Number(retention.kline_days)}天且≥${Number(retention.kline_min_bars||0)}根 / 成交 ${Number(retention.trade_hours||0)}小时 / 深度 ${Number(retention.orderbook_hours||0)}小时`:'';
    return `<div class="data-managed-source-row">
      <div><strong>Binance Alpha</strong><div class="mini">后台采集 -> 统一数据 API</div></div>
      <div>${esc(statusText)} · ${Number(source?.symbol_count||0)} 币 · ${Number(source?.kline_rows||0).toLocaleString('zh-CN')} 根<div class="mini">周期 ${esc(timeframes)}</div></div>
      <div>${esc(source?.message||'--')}<div class="mini">最近成功 ${source?.last_success_at?esc(fmtDateTime(source.last_success_at)):'--'} · ${Number(source?.database_size_mb||0).toFixed(2)} MB${retentionText?` · ${esc(retentionText)}`:''}</div></div>
    </div>`;
  }).join('');
}
function renderDataStorageHealth(data){
dataHealthState.last=data||null;
const summaryEl=document.getElementById('data-storage-health-summary');
const exchangesEl=document.getElementById('data-storage-health-exchanges');
const tableEl=document.getElementById('data-storage-health-table');
const notesEl=document.getElementById('data-storage-health-notes');
const summary=data?.summary||{};
const metrics=[
  ['数据集', Number(summary.dataset_count||0).toLocaleString('zh-CN')],
  ['币种数', Number(summary.symbol_count||0).toLocaleString('zh-CN')],
  ['活跃文件', Number(summary.active_files||0).toLocaleString('zh-CN')],
  ['分片文件', Number(summary.partition_files||0).toLocaleString('zh-CN')],
  ['损坏文件', Number(summary.corrupt_files||0).toLocaleString('zh-CN')],
  ['问题数据集', Number(summary.datasets_with_issues||0).toLocaleString('zh-CN')],
  ['重复目录桶', Number(summary.duplicate_symbol_buckets||0).toLocaleString('zh-CN')],
  ['备份批次', Number(summary.backup_batches||0).toLocaleString('zh-CN')],
  ['总大小', `${Number(summary.total_size_mb||0).toFixed(2)} MB`],
  ['精确扫描', Number(summary.exact_scan_count||0).toLocaleString('zh-CN')],
  ['快扫抑制', Number(summary.suppressed_gap_datasets||0).toLocaleString('zh-CN')],
];
if(summaryEl){
  summaryEl.innerHTML=metrics.map(([label,value])=>`<div class="stat-box"><div class="stat-label">${esc(label)}</div><div class="stat-value">${esc(value)}</div></div>`).join('');
}
const exchanges=Array.isArray(data?.exchanges)?data.exchanges:[];
if(exchangesEl){
  exchangesEl.innerHTML=exchanges.length?exchanges.map(row=>`<div class="list-item"><span>${esc(row.exchange)} ｜ 数据集 ${Number(row.dataset_count||0)} ｜ 币种 ${Number(row.symbol_count||0)} ｜ 问题 ${Number(row.issue_count||0)}</span><span>${esc(`${Number(row.size_mb||0).toFixed(2)} MB ｜ 最近 ${row.latest_modified_at?fmtDateTime(row.latest_modified_at):'--'}`)}</span></div>`).join(''):'<div class="list-item"><span>交易所</span><span>暂无数据</span></div>';
}
const managedSources=Array.isArray(data?.managed_sources)?data.managed_sources:[];
renderManagedDataSources(managedSources);
const rows=Array.isArray(data?.datasets)?data.datasets:[];
if(tableEl){
  tableEl.innerHTML=!rows.length?'<div class="list-item"><span>明细</span><span>暂无数据</span></div>':`
  <table>
    <thead>
      <tr>
        <th>交易所</th>
        <th>币种</th>
        <th>周期</th>
        <th>覆盖范围</th>
        <th>行数</th>
        <th>缺口</th>
        <th>文件</th>
        <th>来源</th>
        <th>问题</th>
        <th>最近更新</th>
        <th>操作</th>
      </tr>
    </thead>
    <tbody>
      ${rows.map(row=>{
        const issues=Array.isArray(row?.issues)?row.issues:[];
        const issueClass=Number(row?.corrupt_files||0)>0?'data-health-note-bad':(issues.length?'data-health-note-warn':'data-health-note-good');
        const gapPreview=Array.isArray(row?.gap_preview)&&row.gap_preview.length?`<div class="mini">${esc(row.gap_preview.slice(0,3).join(', '))}</div>`:'';
        const scanNote=String(row?.scan_note||'').trim();
        const action=String(row?.recommended_action||'').trim();
        const actionHtml=action
          ?`<div class="data-health-actions"><button type="button" class="btn btn-primary btn-sm" data-health-action="${esc(action)}" data-exchange="${esc(row.exchange||'')}" data-symbol="${esc(row.symbol||'')}" data-timeframe="${esc(row.timeframe||'')}" data-start="${esc(row.start||'')}" data-end="${esc(row.end||'')}">${action==='redownload'?'重拉':'补全'}</button></div>`
          :'<span class="mini">无需操作</span>';
        return `<tr>
          <td>${esc(row.exchange||'-')}</td>
          <td>${esc(row.symbol||'-')}</td>
          <td>${esc(row.timeframe||'-')}</td>
          <td>${esc(`${row.start||'--'} ~ ${row.end||'--'}`)}</td>
          <td>${esc(`${Number(row.rows||0).toLocaleString('zh-CN')} ${row.scan_mode==='fast'?'(快扫)':''}`)}${row.coverage_ratio!==null&&row.coverage_ratio!==undefined?`<div class="mini">覆盖率 ${(Number(row.coverage_ratio||0)*100).toFixed(1)}%</div>`:''}</td>
          <td class="${issueClass}">${esc(String(Number(row.gap_count||0)))}${gapPreview}${scanNote?`<div class="mini">${esc(scanNote)}</div>`:''}</td>
          <td>${esc(`${Number(row.active_files||0)} 文件 / ${Number(row.partition_files||0)} 分片 / ${Number(row.size_mb||0).toFixed(2)} MB`)}</td>
          <td>${esc(`${row.source_type||'-'}${Number(row.duplicate_dirs||0)>0?` / 重复目录 ${Number(row.duplicate_dirs||0)}`:''}`)}</td>
          <td class="${issueClass}">${esc(issues.length?issues.join('、'):'正常')}</td>
          <td>${esc(row.modified_at?fmtDateTime(row.modified_at):'--')}</td>
          <td>${actionHtml}</td>
        </tr>`;
      }).join('')}
    </tbody>
  </table>`;
}
if(notesEl){
  const duplicates=Array.isArray(data?.duplicates)?data.duplicates:[];
  const backups=Array.isArray(data?.backups?.recent)?data.backups.recent:[];
  const lines=[
    `生成时间: ${data?.generated_at?fmtDateTime(data.generated_at):'--'}`,
    `说明: 非秒级且数据量较小的数据集会做精确缺口扫描；其余使用快速估算。秒级快扫在覆盖率过低时会抑制缺口告警，避免误报。`,
    `按钮说明: 刷新体检=重扫并重新生成问题清单；批量补全问题项=对缺口或重复时间轴做本地修复；批量重拉损坏项=对损坏或明显异常的数据重新回源下载。`,
    `重复目录: ${duplicates.length?duplicates.map(item=>`${item.exchange} ${item.symbol} -> ${item.directories.join(', ')}`).join(' | '):'无'}`,
    `最近备份: ${backups.length?backups.map(item=>`${item.batch} (${Number(item.symbol_dirs||0)}个symbol目录)`).join(' | '):'无'}`,
  ];
  notesEl.textContent=lines.join('\n');
}
bindDataStorageHealthActions();
}
function getDataHealthSelection(){
const exchange=(document.getElementById('data-exchange')?.value||'binance').trim()||'binance';
const symbol=(document.getElementById('data-symbol')?.value||'BTC/USDT').trim()||'BTC/USDT';
return{exchange,symbol};
}
function analyticsStatusLabel(status){
const key=String(status||'idle').trim().toLowerCase();
return({ok:'正常',degraded:'降级',failed:'失败',running:'运行中',idle:'空闲'}[key]||status||'--');
}
function analyticsSourceLabel(sourceName){
const raw=String(sourceName||'').trim();
if(!raw)return'--';
return raw.split('+').map(part=>({
  exchange_public:'交易所公开源',
  coinglass:'CoinGlass',
  coinglass_cache:'CoinGlass缓存',
  coinglass_economic_data:'CoinGlass宏观',
  coinglass_central_bank:'CoinGlass央行',
  coinglass_unlock_list:'CoinGlass解锁',
  fred:'FRED',
  official_announcements:'官方公告源',
  proxy_layer:'代理源',
  internal_placeholder:'占位源',
  internal_estimate:'内部估算',
  fallback:'降级回退',
  public_chain_proxy:'公开链上代理',
  slowmist_hacked:'SlowMist Hacked',
  yfinance:'Yahoo Finance',
  yahoo_chart:'Yahoo Chart',
  'stats.gov.cn':'国家统计局',
  'pbc.gov.cn':'中国人民银行',
}[part]||part)).join(' + ');
}
function normalizeAnalyticsStatusMap(payload){
const statusPayload=payload?.status;
if(Array.isArray(statusPayload?.collectors)){
  return Object.fromEntries(statusPayload.collectors.map(item=>[String(item?.collector||''),item]).filter(([k])=>Boolean(k)));
}
if(statusPayload&&typeof statusPayload==='object'&&!Array.isArray(statusPayload))return statusPayload;
return{};
}
function formatAnalyticsRecentPoint(rowKey,item){
if(!item)return'';
if(rowKey==='derivatives'){
  const crowding=(item.crowding_score===null||item.crowding_score===undefined)?'--':Number(item.crowding_score||0).toFixed(2);
  const funding=(item.funding_rate===null||item.funding_rate===undefined)?'--':Number(item.funding_rate||0).toFixed(6);
  return `${fmtDateTime(item.timestamp)} 拥挤 ${crowding} | 资金 ${funding}`;
}
return `${fmtDateTime(item.timestamp)} ${Number(item.value||0).toFixed(rowKey==='whales'?0:4)}`;
}
function formatAnalyticsDatasetSummary(row){
if(!row)return'--';
const latest=row.latest_summary||{};
if(row.key==='microstructure'){
  const spread=Number(latest.spread_bps||0).toFixed(2);
  const large=Number(latest.large_order_count||0);
  const funding=(latest.funding_rate===null||latest.funding_rate===undefined)?'--':Number(latest.funding_rate||0).toFixed(6);
  return `点差 ${spread} bps | 大单 ${large} | 资金费率 ${funding}`;
}
if(row.key==='community'){
  return `买入占比 ${(Number(latest.buy_ratio||0)*100).toFixed(1)}% | 公告 ${Number(latest.announcement_count||0)} | 安全事件 ${Number(latest.security_alert_count||0)}`;
}
if(row.key==='whales'){
  return `巨鲸 ${Number(latest.whale_count||0)} 笔 | 合计 ${Number(latest.total_btc||0).toFixed(2)} BTC | 最大 ${Number(latest.max_btc||0).toFixed(2)} BTC`;
}
if(row.key==='derivatives'){
  const funding=(latest.funding_rate===null||latest.funding_rate===undefined)?'--':Number(latest.funding_rate||0).toFixed(6);
  const crowding=(latest.crowding_score===null||latest.crowding_score===undefined)?'--':Number(latest.crowding_score||0).toFixed(2);
  const squeeze=(latest.squeeze_score===null||latest.squeeze_score===undefined)?'--':Number(latest.squeeze_score||0).toFixed(2);
  return `资金费率 ${funding} | 拥挤 ${crowding} | 挤压 ${squeeze}`;
}
return'--';
}
function renderDataAnalyticsHealth(data){
dataAnalyticsHealthState.last=data||null;
const summaryEl=document.getElementById('data-analytics-health-summary');
const tableEl=document.getElementById('data-analytics-health-table');
const notesEl=document.getElementById('data-analytics-health-notes');
const summary=data?.summary||{};
const refreshed=data?.refreshed||null;
const statusMap=normalizeAnalyticsStatusMap(data);
const collectorList=Object.values(statusMap||{});
const latestRun=collectorList.map(item=>item?.finished_at||item?.updated_at||'').filter(Boolean).sort().slice(-1)[0]||'';
const metrics=[
  ['历史数据集',Number(summary.dataset_count||0).toLocaleString('zh-CN')],
  ['总快照数',Number(summary.total_rows||0).toLocaleString('zh-CN')],
  ['正常样本',Number(summary.ok_rows||0).toLocaleString('zh-CN')],
  ['降级样本',Number(summary.degraded_rows||0).toLocaleString('zh-CN')],
  ['失败样本',Number(summary.failed_rows||0).toLocaleString('zh-CN')],
  ['最近更新',summary.latest_at?fmtDateTime(summary.latest_at):'--'],
  ['最近采集',latestRun?fmtDateTime(latestRun):'--'],
];
if(summaryEl){
  summaryEl.innerHTML=metrics.map(([label,value])=>`<div class="stat-box"><div class="stat-label">${esc(label)}</div><div class="stat-value">${esc(value)}</div></div>`).join('');
}
const rows=Array.isArray(data?.datasets)?data.datasets:[];
if(tableEl){
  tableEl.innerHTML=!rows.length?'<div class="list-item"><span>分析历史</span><span>暂无数据</span></div>':`
  <table>
    <thead>
      <tr>
        <th>类型</th>
        <th>累计快照</th>
        <th>近${esc(String(Number(data?.hours||168)))}h</th>
        <th>正常/降级/失败</th>
        <th>覆盖跨度</th>
        <th>最近采样</th>
        <th>最近采集状态</th>
        <th>来源</th>
        <th>最新摘要</th>
        <th>最近序列</th>
      </tr>
    </thead>
    <tbody>
      ${rows.map(row=>{
        const series=Array.isArray(data?.recent?.[row.key])?data.recent[row.key]:[];
        const recentPreview=series.slice(-3).map(item=>formatAnalyticsRecentPoint(row.key,item)).filter(Boolean).join(' | ');
        const latest=row.latest_summary||{};
        const status=statusMap?.[row.key]||{};
        return `<tr>
          <td>${esc(row.title||row.key||'-')}</td>
          <td>${esc(Number(row.count||0).toLocaleString('zh-CN'))}</td>
          <td>${esc(Number(row.recent_count||0).toLocaleString('zh-CN'))}</td>
          <td>${esc(`${Number(row.ok_count||0)}/${Number(row.degraded_count||0)}/${Number(row.failed_count||0)}`)}</td>
          <td>${esc(`${Number(row.coverage_hours||0).toFixed(1)} h`)}<div class="mini">${esc(`${row.first_at?fmtDateTime(row.first_at):'--'} -> ${row.latest_at?fmtDateTime(row.latest_at):'--'}`)}</div></td>
          <td>${esc(row.latest_at?fmtDateTime(row.latest_at):'--')}</td>
          <td>${esc(analyticsStatusLabel(status.status||latest.capture_status))}<div class="mini">${esc(status.finished_at?fmtDateTime(status.finished_at):'--')}</div></td>
          <td>${esc(analyticsSourceLabel(latest.source_name||status?.details?.source_name))}<div class="mini">${esc(latest.source_error||status.error||'--')}</div></td>
          <td>${esc(formatAnalyticsDatasetSummary(row))}</td>
          <td>${esc(recentPreview||'暂无')}</td>
        </tr>`;
      }).join('')}
    </tbody>
  </table>`;
}
if(notesEl){
  const sourceLines=(Array.isArray(data?.sources)?data.sources:[]).map(item=>`${item.name}: ${item.acquisition} -> ${item.stored_as}${item?.quality_note?` (${item.quality_note})`:''}`);
  const collectorLines=collectorList.map(item=>`${analyticsStatusLabel(item?.status)} ${item?.collector||'-'}${item?.finished_at?` @ ${fmtDateTime(item.finished_at)}`:''}${item?.scope_warning?` | ${item.scope_warning}`:''}${item?.error?` | ${item.error}`:''}`);
  const lines=[
    `生成时间: ${data?.generated_at?fmtDateTime(data.generated_at):'--'}`,
    `当前标的: ${(data?.exchange||'binance')} ${data?.symbol||'BTC/USDT'}`,
    `数据库: ${data?.storage?.database||'--'}`,
    `表: ${Array.isArray(data?.storage?.tables)?data.storage.tables.join(', '):'--'}`,
    refreshed?.saved?.captured_at?`本次刷新已抓取并入库: ${fmtDateTime(refreshed.saved.captured_at)}`:'本次未执行前台抓取',
    `采集状态: ${collectorLines.length?collectorLines.join(' | '):'--'}`,
    '说明: 页面会先读取历史库，再后台补抓；单次补抓失败不会清空已有历史结果。',
    `数据来源: ${sourceLines.length?sourceLines.join(' | '):'--'}`,
  ];
  notesEl.textContent=lines.join('\n');
}
}
function withApiTiming(label,promise){
const started=performance.now();
return Promise.resolve(promise).then(value=>({ok:true,label,ms:Math.round(performance.now()-started),value})).catch(error=>({ok:false,label,ms:Math.round(performance.now()-started),error}));
}
function mergeAnalyticsStatusPayload(healthPayload,statusPayload){
const payload={...(healthPayload||{})};
if(statusPayload)payload.status=statusPayload;
return payload;
}
function appendDataHealthDiagnostics(el,diagnostics,extraLines=[]){
if(!el)return;
const parts=(Array.isArray(diagnostics)?diagnostics:[]).map(item=>`${item.ok?'OK':'ERR'} ${item.label} ${Number(item.ms||0)}ms${item.ok?'':` | ${item.error?.message||item.error}`}`);
const lines=[String(el.textContent||'').trim(),...extraLines.filter(Boolean),parts.length?`接口诊断: ${parts.join(' | ')}`:''].filter(Boolean);
el.textContent=lines.join('\n');
}
function analyticsHistoryNeedsRefresh(payload){
const latestAt=String(payload?.summary?.latest_at||'').trim();
if(!latestAt)return true;
const ts=Date.parse(latestAt);
if(!Number.isFinite(ts))return true;
return Date.now()-ts>3*60*60*1000;
}
function pickAnalyticsCollectorsForRefresh(payload,{manual=false}={}){
const rows=Array.isArray(payload?.datasets)?payload.datasets:[];
const priority=rows.filter(row=>Number(row?.count||0)<=0||Number(row?.failed_count||0)>0||Number(row?.degraded_count||0)>0).map(row=>String(row?.key||'').trim()).filter(key=>Boolean(key)&&key!=='derivatives');
if(manual){
  if(priority.length)return Array.from(new Set(priority));
  return['microstructure','community','whales'];
}
const passivePriority=Array.from(new Set(priority.filter(key=>key!=='microstructure')));
if(passivePriority.length)return passivePriority;
return['community','whales'];
}
function triggerAnalyticsHistoryRefresh({exchange,symbol,depthLimit=80,afterRefresh=true,collectors=[],timeoutMs=15000}={}){
  const analyticsNotesEl=document.getElementById('data-analytics-health-notes');
  const collectorList=Array.isArray(collectors)?collectors.filter(Boolean):[];
  const effectiveTimeoutMs=Math.max(4000,Number(timeoutMs||15000));
  const params=[
    `exchange=${encodeURIComponent(exchange||'binance')}`,
    `symbol=${encodeURIComponent(symbol||'BTC/USDT')}`,
    `depth_limit=${encodeURIComponent(String(depthLimit||80))}`,
  ];
  if(collectorList.length)params.push(`collectors=${encodeURIComponent(collectorList.join(','))}`);
  const query=params.join('&');
  const url=`/api/trading/analytics/history/collect?${query}`;
  const startedAt=Date.now();
  const controller=new AbortController();
  const timer=setTimeout(()=>controller.abort(),effectiveTimeoutMs);
  if(analyticsNotesEl){
    const current=String(analyticsNotesEl.textContent||'').trim();
    analyticsNotesEl.textContent=[current,`后台刷新已启动，正在采集 ${collectorList.length?collectorList.join(' / '):'社区 / 巨鲸 / 微观结构'} 快照...`].filter(Boolean).join('\n');
  }
  fetch(url,{
    method:'POST',
    cache:'no-store',
    keepalive:true,
    headers:{'Cache-Control':'no-cache',Pragma:'no-cache'},
    signal:controller.signal,
  }).then(async res=>{
    const payload=await res.json().catch(()=>({}));
    if(!res.ok)throw new Error(payload.detail||payload.error||`请求失败(${res.status})`);
    if(analyticsNotesEl){
      const spent=Math.max(0,Date.now()-startedAt);
      analyticsNotesEl.textContent=`后台刷新完成，最新入库时间: ${payload?.saved?.captured_at?fmtDateTime(payload.saved.captured_at):'--'} | 用时 ${(spent/1000).toFixed(1)}s`;
    }
    if(afterRefresh){
      setTimeout(()=>{loadDataStorageHealth().catch(err=>console.warn('loadDataStorageHealth failed',err?.message||err));},1200);
    }
  }).catch(err=>{
    console.warn('triggerAnalyticsHistoryRefresh failed',err?.message||err);
    if(analyticsNotesEl){
      const current=String(analyticsNotesEl.textContent||'').trim();
      const message=err?.name==='AbortError'?`后台刷新超时(${effectiveTimeoutMs}ms)`:(err.message||err);
      analyticsNotesEl.textContent=[current,`后台刷新失败: ${message}`].filter(Boolean).join('\n');
    }
  }).finally(()=>{
    clearTimeout(timer);
  });
}
async function loadDataStorageHealth(btn=null,options={}){
const prevText=btn?btn.textContent:'';
const notesEl=document.getElementById('data-storage-health-notes');
const analyticsNotesEl=document.getElementById('data-analytics-health-notes');
const skipStorage=btn?Boolean(options?.skipStorage):(options?.skipStorage!==false);
try{
  if(btn){btn.disabled=true;btn.textContent='刷新中...';}
  if(notesEl)notesEl.textContent=skipStorage?'数据仓体检较重，默认改为按需扫描。点击“刷新体检”可查看完整仓库状态。':'正在扫描数据仓，请稍候...';
  const cachedAnalytics=(dataAnalyticsHealthState.last&&typeof dataAnalyticsHealthState.last==='object')?dataAnalyticsHealthState.last:null;
  if(analyticsNotesEl)analyticsNotesEl.textContent=cachedAnalytics?'正在刷新历史体检（先显示上次快照）...':'正在读取历史体检结果...';
  const {exchange,symbol}=getDataHealthSelection();
  if(isManagedAlphaSource(exchange)){
    const sourceStatus=await loadDataSourceStatus(exchange);
    if(analyticsNotesEl)analyticsNotesEl.textContent='Binance Alpha 的 K线、成交与深度由专用后台采集器维护；普通交易所分析历史采集不适用于 Alpha 标识。';
    if(!skipStorage){
      const storageData=await api('/data/storage/health',{timeoutMs:45000});
      renderDataStorageHealth(storageData);
    }else if(notesEl){
      notesEl.textContent=`Alpha 托管数据源: ${sourceStatus?.message||'状态已更新'}\n点击“刷新体检”可查看它与普通 Parquet 数据仓的统一统计。`;
    }
    return;
  }
  const diagnostics=[];
  let analyticsHealthPayload=cachedAnalytics&&cachedAnalytics.exchange===exchange&&cachedAnalytics.symbol===symbol?cachedAnalytics:null;
  let analyticsStatusPayload=null;
  const renderAnalyticsSnapshot=(extraLines=[])=>{
    if(!analyticsHealthPayload)return;
    renderDataAnalyticsHealth(mergeAnalyticsStatusPayload(analyticsHealthPayload,analyticsStatusPayload));
    appendDataHealthDiagnostics(analyticsNotesEl,diagnostics,extraLines);
  };
  if(analyticsHealthPayload)renderAnalyticsSnapshot(['已显示上次历史快照，正在后台刷新接口状态...']);
  const analyticsHealthTask=withApiTiming('trading/analytics/history/health',api(`/trading/analytics/history/health?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&hours=168&refresh=false&depth_limit=80`,{timeoutMs:30000}));
  const analyticsStatusTask=withApiTiming('trading/analytics/history/status',api(`/trading/analytics/history/status?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}`,{timeoutMs:20000}));

  analyticsHealthTask.then(result=>{
    diagnostics.push(result);
    if(result.ok){
      analyticsHealthPayload=result.value||{};
      renderAnalyticsSnapshot(['页面已显示历史快照。']);
    }else if(analyticsHealthPayload){
      renderAnalyticsSnapshot([`分析历史读取失败，已保留上次快照: ${result.error?.message||result.error}`]);
    }else if(analyticsNotesEl){
      analyticsNotesEl.textContent=`分析历史读取失败: ${result.error?.message||result.error}`;
      appendDataHealthDiagnostics(analyticsNotesEl,diagnostics);
    }
  });
  analyticsStatusTask.then(result=>{
    diagnostics.push(result);
    if(result.ok){
      analyticsStatusPayload=result.value||{};
      if(analyticsHealthPayload)renderAnalyticsSnapshot();
      else appendDataHealthDiagnostics(analyticsNotesEl,diagnostics,['采集状态已更新，正在等待历史快照...']);
    }else if(analyticsHealthPayload){
      renderAnalyticsSnapshot([`采集状态读取失败: ${result.error?.message||result.error}`]);
    }else if(analyticsNotesEl){
      analyticsNotesEl.textContent=`采集状态读取失败: ${result.error?.message||result.error}`;
      appendDataHealthDiagnostics(analyticsNotesEl,diagnostics);
    }
  });

  const [analyticsHealthResult,analyticsStatusResult]=await Promise.all([analyticsHealthTask,analyticsStatusTask]);
  if(!skipStorage){
    const storageTask=withApiTiming('data/storage/health',api('/data/storage/health',{timeoutMs:45000}));
    const storageResult=await storageTask;
    diagnostics.push(storageResult);
    if(storageResult.ok){
      renderDataStorageHealth(storageResult.value);
      appendDataHealthDiagnostics(notesEl,diagnostics);
    }else if(notesEl){
      notesEl.textContent=`数据仓体检失败: ${storageResult.error?.message||storageResult.error}`;
      appendDataHealthDiagnostics(notesEl,diagnostics);
    }
  }else if(notesEl){
    appendDataHealthDiagnostics(notesEl,diagnostics,['自动加载已跳过数据仓深度扫描。']);
  }
  const failedParts=[analyticsHealthResult,analyticsStatusResult].filter(item=>!item.ok).map(item=>`${item.label}: ${item.error?.message||item.error}`);
  if(failedParts.length)notify(failedParts.join(' | '),true);
  const shouldRefresh=!!btn||(analyticsHealthResult.ok&&analyticsHistoryNeedsRefresh(analyticsHealthResult.value));
  if(shouldRefresh){
    const collectors=pickAnalyticsCollectorsForRefresh(analyticsHealthResult.ok?analyticsHealthResult.value:null,{manual:!!btn});
    triggerAnalyticsHistoryRefresh({exchange,symbol,depthLimit:80,collectors,afterRefresh:!!btn,timeoutMs:30000});
  }else if(analyticsNotesEl){
    appendDataHealthDiagnostics(analyticsNotesEl,diagnostics,['历史快照仍较新，本次未触发后台补抓。']);
  }
}catch(err){
  if(notesEl)notesEl.textContent=`数据仓体检失败: ${err.message}`;
  if(analyticsNotesEl)analyticsNotesEl.textContent=`分析历史体检失败: ${err.message}`;
  notify(`数据体检失败: ${err.message}`,true);
}finally{
  if(btn){btn.disabled=false;btn.textContent=prevText||'刷新体检';}
}
}
function bindData(){
const f=document.getElementById('data-form');
if(f)f.onsubmit=async e=>{e.preventDefault();try{await loadKlinesByForm();notify('行情加载完成（可拖动自动加载历史）');}catch(err){marketDataState.isLoading=false;notify(`行情加载失败: ${err.message}`,true);}};
document.getElementById('btn-data-board-refresh')?.addEventListener('click',()=>{
  loadBacktestComputeRuntime().catch(()=>{});
  loadDataSourceStatus(document.getElementById('data-exchange')?.value||'binance').catch(()=>{});
  loadKlinesByForm().catch(()=>{});
});
document.querySelectorAll('[data-data-preset]').forEach(btn=>btn.addEventListener('click',()=>{
  const [symbol,timeframe]=String(btn.dataset.dataPreset||'').split('|');
  const symbolEl=document.getElementById('data-symbol'), tfEl=document.getElementById('data-timeframe');
  if(symbolEl&&symbol)symbolEl.value=symbol;
  if(tfEl&&timeframe)tfEl.value=timeframe;
  loadKlinesByForm().then(()=>notify(`${symbol} · ${timeframe} 行情已更新`)).catch(err=>notify(`行情加载失败: ${err.message}`,true));
}));
const d=document.getElementById('download-form');
if(d)d.onsubmit=async e=>{
  e.preventDefault();
  const downloadOut=getDownloadOutputEl();
  let activeDownloadMode='';
  let activeDownloadPayload=null;
  let activeDownloadFallback={};
  try{
    const ex=String(document.getElementById('download-exchange')?.value||'binance').trim()||'binance';
    const s=String(document.getElementById('download-symbol')?.value||'BTC/USDT').trim()||'BTC/USDT';
    const tf=String(document.getElementById('download-timeframe')?.value||'1h').trim()||'1h';
    const range=getDownloadDateRange();
    const days=getDownloadRequestedDays(tf,range);
    const batchSymbols=parseDownloadBatchSymbols(document.getElementById('download-symbols-batch')?.value||'',s);
    if(batchSymbols.length>DATA_DOWNLOAD_MAX_BATCH_SYMBOLS){
      throw new Error(`单次最多下载 ${DATA_DOWNLOAD_MAX_BATCH_SYMBOLS} 个币种，请分批提交。`);
    }
    if(downloadOut)downloadOut.textContent=`正在创建历史下载任务...\n交易所: ${ex}\n周期: ${tf}\n币种数: ${batchSymbols.length}\n时间范围: ${range.start_time||'未指定'} -> ${range.end_time||'现在'}`;
    notify(batchSymbols.length>1?'正在创建批量历史下载任务...':'正在创建历史下载任务...');
    if(batchSymbols.length<=1){
      activeDownloadMode='single';
      activeDownloadFallback={
        symbol:batchSymbols[0]||s,
        timeframe:tf,
        start_time:range.start_time||'未指定',
        end_time:range.end_time||'现在',
      };
      const parts=[
        `exchange=${encodeURIComponent(ex)}`,
        `symbol=${encodeURIComponent(batchSymbols[0]||s)}`,
        `timeframe=${encodeURIComponent(tf)}`,
        `days=${encodeURIComponent(days)}`,
        'background=true',
      ];
      if(range.start_time)parts.push(`start_time=${encodeURIComponent(range.start_time)}`);
      if(range.end_time)parts.push(`end_time=${encodeURIComponent(range.end_time)}`);
      const r=await api(`/data/download?${parts.join('&')}`,{method:'POST',timeoutMs:20000});
      if(r?.task_id){
        activeDownloadPayload=r;
        if(downloadOut)downloadOut.textContent=`后台下载已启动\nTask: ${r.task_id}\n交易对: ${batchSymbols[0]||s}\n时间范围: ${range.start_time||'未指定'} -> ${range.end_time||'现在'}`;
        notify(`后台下载已启动: ${r.task_id}`);
        const task=await pollDownloadTask(r.task_id,{
          onUpdate:(liveTask)=>{
            if(!downloadOut||!liveTask)return;
            downloadOut.textContent=formatSingleDownloadTaskSummary(liveTask,{
              symbol:batchSymbols[0]||s,
              timeframe:tf,
              start_time:range.start_time||'未指定',
              end_time:range.end_time||'现在',
            });
          },
        });
        const count=Number(task?.result?.count||0);
        if(downloadOut)downloadOut.textContent=formatSingleDownloadTaskSummary(task,{
          symbol:batchSymbols[0]||s,
          timeframe:tf,
          start_time:range.start_time||'未指定',
          end_time:range.end_time||'现在',
        });
        notify(`下载完成: ${count} 根K线`);
        if(document.getElementById('data-exchange')?.value===ex&&document.getElementById('data-symbol')?.value===(batchSymbols[0]||s)&&document.getElementById('data-timeframe')?.value===tf){loadKlinesByForm().catch(()=>{});}
        return;
      }
      if(downloadOut)downloadOut.textContent=`下载完成\n交易对: ${batchSymbols[0]||s}\nK线数量: ${Number(r?.count||0).toLocaleString('zh-CN')}`;
      notify(`下载完成: ${r.count||0} 根K线`);
      return;
    }
    const payload={
      exchange:ex,
      symbols:batchSymbols,
      timeframe:tf,
      days,
      start_time:range.start_time,
      end_time:range.end_time,
      background:true,
    };
    const r=await api('/data/download/batch',{method:'POST',body:JSON.stringify(payload),timeoutMs:30000});
    activeDownloadMode='batch';
    activeDownloadPayload=r;
    if(downloadOut)downloadOut.textContent=[
      `批量下载任务已创建`,
      `Batch: ${r?.batch_id||'-'}`,
      `交易所: ${ex}`,
      `周期: ${tf}`,
      `币种数: ${batchSymbols.length}`,
      `时间范围: ${range.start_time||'未指定'} -> ${range.end_time||'现在'}`,
      `Task IDs: ${(Array.isArray(r?.task_ids)?r.task_ids:[]).join(', ')}`
    ].join('\n');
    notify(`批量下载已排队: ${Number(r?.task_count||0)} 个任务`);
    const tasks=await pollBatchDownloadTasks(Array.isArray(r?.task_ids)?r.task_ids:[],{
      onUpdate:(liveTasks)=>{
        if(downloadOut)downloadOut.textContent=formatDownloadBatchSummary(r,liveTasks);
      },
    });
    if(downloadOut)downloadOut.textContent=formatDownloadBatchSummary(r,tasks);
    const completed=tasks.filter(task=>String(task?.status||'')==='completed').length;
    const failed=tasks.filter(task=>String(task?.status||'')==='failed').length;
    notify(`批量下载完成: ${completed} 成功 / ${failed} 失败${failed?`，详见下载输出`:''}`,failed>0);
  }catch(err){
    if(err?.isDownloadPollTimeout){
      if(downloadOut){
        if(activeDownloadMode==='batch'&&activeDownloadPayload){
          const partialTasks=Array.isArray(err.partialTasks)?err.partialTasks:[];
          downloadOut.textContent=[
            formatDownloadBatchSummary(activeDownloadPayload,partialTasks),
            `前台等待已结束: ${err.message}`,
            '后台任务没有被取消，可稍后在下载任务状态里继续查看。'
          ].join('\n');
        }else if(err.partialTask){
          downloadOut.textContent=[
            formatSingleDownloadTaskSummary(err.partialTask,activeDownloadFallback),
            `前台等待已结束: ${err.message}`,
            '后台任务没有被取消，可稍后刷新任务状态。'
          ].join('\n');
        }else{
          downloadOut.textContent=`前台等待已结束: ${err.message}`;
        }
      }
      notify(err.message,true);
      return;
    }
    if(downloadOut)downloadOut.textContent=`下载失败: ${err.message}`;
    notify(`下载失败: ${err.message}`,true);
  }
};
const fillResearchBtn=document.getElementById('btn-download-fill-research');
if(fillResearchBtn)fillResearchBtn.onclick=async()=>{
  await fillDownloadBatchFromResearchSymbols({btn:fillResearchBtn,label:'研究币池',includeMajor:true,limit:30}).catch(()=>{});
};
const fillAltcoinResearchBtn=document.getElementById('btn-download-fill-altcoin-research');
if(fillAltcoinResearchBtn)fillAltcoinResearchBtn.onclick=async()=>{
  await fillDownloadBatchFromResearchSymbols({btn:fillAltcoinResearchBtn,label:'雷达研究清单',includeMajor:false,limit:30}).catch(()=>{});
};
const fillAltcoinWatchlistBtn=document.getElementById('btn-download-fill-altcoin-watchlist');
if(fillAltcoinWatchlistBtn)fillAltcoinWatchlistBtn.onclick=async()=>{
  await fillDownloadBatchFromAltcoinWatchlist({btn:fillAltcoinWatchlistBtn}).catch(()=>{});
};
const refreshResearchBtn=document.getElementById('btn-download-refresh-research');
if(refreshResearchBtn)refreshResearchBtn.onclick=()=>triggerResearchUniverseRefresh(refreshResearchBtn);
const refreshDownloadTasksBtn=document.getElementById('btn-download-refresh-tasks');
if(refreshDownloadTasksBtn)refreshDownloadTasksBtn.onclick=()=>refreshDownloadTasks(refreshDownloadTasksBtn).catch(()=>{});
  const clearBatchBtn=document.getElementById('btn-download-clear-batch');
if(clearBatchBtn)clearBatchBtn.onclick=()=>{
  const textarea=document.getElementById('download-symbols-batch');
  if(textarea)textarea.value='';
  const downloadOut=getDownloadOutputEl();
  if(downloadOut)downloadOut.textContent='批量币种已清空。留空时将只下载上面的单个交易对。';
};
const out=document.getElementById('data-integrity-output');
const formatIntegrityOutput=(action,payload)=>{
  if(!payload)return'无结果';
  if(action==='check'){
    return [
      `完整性检查: ${payload.exchange} ${payload.symbol} ${payload.timeframe}`,
      `状态: ${payload.ok?'正常':'存在问题'}`,
      `数据行数: ${Number(payload.rows||0).toLocaleString('zh-CN')}`,
      `时间范围: ${payload.start||'-'} -> ${payload.end||'-'}`,
      `重复行: ${Number(payload?.quality?.duplicate_rows||0)}`,
      `异常行: ${Number(payload?.quality?.invalid_rows||0)}`,
      `缺失K线: ${Number(payload?.missing?.missing_count||0)}`,
      `${(payload?.missing?.missing_preview||[]).length?`缺失示例: ${(payload.missing.missing_preview||[]).slice(0,8).join(', ')}`:'缺失示例: 无'}`
    ].join('\n');
  }
  if(action==='repair'){
    return [
      `自动补全完成: ${payload.exchange} ${payload.symbol} ${payload.timeframe}`,
      `补全前行数: ${Number(payload?.before?.rows||0).toLocaleString('zh-CN')}`,
      `补全后行数: ${Number(payload?.after?.rows||0).toLocaleString('zh-CN')}`,
      `补全前缺失: ${Number(payload?.before?.missing?.missing_count||0)}`,
      `补全后缺失: ${Number(payload?.after?.missing?.missing_count||0)}`,
      `补全前异常行: ${Number(payload?.before?.quality?.invalid_rows||0)}`,
      `补全后异常行: ${Number(payload?.after?.quality?.invalid_rows||0)}`
    ].join('\n');
  }
  if(action==='cross'){
    return [
      `交叉验证: ${payload.primary_exchange} vs ${payload.secondary_exchange}`,
      `标的/周期: ${payload.symbol} ${payload.timeframe}`,
      `重叠K线: ${Number(payload.overlap_bars||0).toLocaleString('zh-CN')}`,
      `收盘价均值偏差: ${Number(payload?.close_diff?.mean_pct||0).toFixed(4)}%`,
      `收盘价95分位偏差: ${Number(payload?.close_diff?.p95_pct||0).toFixed(4)}%`,
      `成交量均值偏差: ${Number(payload?.volume_diff?.mean_pct||0).toFixed(4)}%`,
      `一致性结论: ${payload.is_consistent?'价格基本一致':'价格差异偏大，建议检查源数据'}`
    ].join('\n');
  }
  if(action==='reconnect'){
    return [
      `行情重连: ${payload.exchange}`,
      `连接状态: ${payload.connected?'已连接':'未连接'}`,
      `说明: ${payload.message||'-'}`
    ].join('\n');
  }
  return JSON.stringify(payload,null,2);
};
const run=async(a,btn)=>{
  const ex=document.getElementById('data-exchange').value,s=document.getElementById('data-symbol').value,tf=document.getElementById('data-timeframe').value,p=document.getElementById('integrity-primary').value,sec=document.getElementById('integrity-secondary').value;
  const prevText=btn?btn.textContent:'';
  try{
    if(btn){btn.disabled=true;btn.textContent='执行中...';}
    let r=null;
    if(a==='check')r=await api(`/data/integrity/check?exchange=${ex}&symbol=${encodeURIComponent(s)}&timeframe=${tf}`,{timeoutMs:25000});
    if(a==='repair'){
      try{
        r=await api(`/data/integrity/repair?exchange=${ex}&symbol=${encodeURIComponent(s)}&timeframe=${tf}`,{method:'POST',timeoutMs:90000});
      }catch(err){
        const msg=String(err?.message||'');
        if(msg.includes('无本地数据可修复')||msg.includes('404')){
          if(out)out.textContent=`本地暂无 ${s} ${tf} 数据，正在自动下载最近 ${guessDataDownloadDays(tf)} 天后再补全...`;
          const dl=await api(`/data/download?exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(s)}&timeframe=${encodeURIComponent(tf)}&days=${guessDataDownloadDays(tf)}&background=true`,{method:'POST',timeoutMs:20000});
          if(dl?.task_id)await pollDownloadTask(dl.task_id,{timeoutMs:15*60*1000,intervalMs:3000});
          r=await api(`/data/integrity/repair?exchange=${ex}&symbol=${encodeURIComponent(s)}&timeframe=${tf}`,{method:'POST',timeoutMs:90000});
        }else{
          throw err;
        }
      }
    }
    if(a==='cross')r=await api(`/data/cross-validate?symbol=${encodeURIComponent(s)}&timeframe=${tf}&primary_exchange=${p}&secondary_exchange=${sec}&limit=800`,{timeoutMs:45000});
    if(a==='reconnect')r=await api(`/data/reconnect?exchange=${ex}`,{method:'POST',timeoutMs:30000});
    if(out)out.textContent=formatIntegrityOutput(a,r);
    notify('操作完成');
  }catch(err){
    if(out)out.textContent=`${a==='cross'?'交叉验证':a==='repair'?'自动补全':a==='reconnect'?'行情重连':'完整性检查'}失败: ${err.message}`;
    notify(`操作失败: ${err.message}`,true);
  }finally{
    if(btn){btn.disabled=false;btn.textContent=prevText;}
  }
};
[['btn-integrity-check','check'],['btn-integrity-repair','repair'],['btn-cross-validate','cross'],['btn-reconnect','reconnect']].forEach(([id,a])=>{const b=document.getElementById(id);if(b)b.onclick=()=>run(a,b);});
const healthBtn=document.getElementById('btn-refresh-storage-health');
if(healthBtn)healthBtn.onclick=()=>loadDataStorageHealth(healthBtn);
const batchRepairBtn=document.getElementById('btn-batch-health-repair');
if(batchRepairBtn)batchRepairBtn.onclick=()=>runBatchDataHealthAction('repair',batchRepairBtn);
const batchRedownloadBtn=document.getElementById('btn-batch-health-redownload');
if(batchRedownloadBtn)batchRedownloadBtn.onclick=()=>runBatchDataHealthAction('redownload',batchRedownloadBtn);
const dataExchange=document.getElementById('data-exchange');
const downloadExchange=document.getElementById('download-exchange');
if(dataExchange)dataExchange.onchange=async()=>{resetKlineChartForSwitch('正在切换数据源并加载新行情...');await loadDataSymbolOptions(dataExchange.value,['data-symbol']);scheduleDataChartReload(220);};
if(downloadExchange)downloadExchange.onchange=()=>loadDataSymbolOptions(downloadExchange.value,['download-symbol']);
const dataSymbol=document.getElementById('data-symbol');
if(dataSymbol)dataSymbol.onchange=()=>{resetKlineChartForSwitch('正在切换币种并加载新行情...');scheduleDataChartReload(120);};
const dataTimeframe=document.getElementById('data-timeframe');
if(dataTimeframe)dataTimeframe.onchange=()=>{resetKlineChartForSwitch('正在切换周期并加载新行情...');scheduleDataChartReload(120);};
['download-start-date','download-end-date'].forEach(id=>{
  const el=document.getElementById(id);
  if(el)el.addEventListener('change',updateDownloadTimeMode);
});
updateDownloadTimeMode();
loadResearchUniverseRefreshStatus({silent:true}).catch(()=>{});
setInterval(()=>{if(isDataTabActive()&&!marketDataState.isLoading&&!(marketDataState.bars||[]).length){loadKlinesByForm().catch(()=>{});}},7000);
}

function renderBacktest(r){
const box=document.getElementById('backtest-results');
if(!box)return;
ensureBacktestExitTemplateSelect(r?.available_exit_templates,r?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE);
backtestUIState.lastRenderedBacktest={
  strategy:String(r?.strategy||'').trim(),
  symbol:String(r?.symbol||'').trim(),
  pairSymbol:String(r?.pair_symbol||'').trim(),
  timeframe:String(r?.timeframe||'').trim(),
  fromComparePreview:!!r?._from_compare_preview,
  compareRank:Number.isFinite(Number(r?._compare_rank))?Number(r._compare_rank):null,
  updatedAt:Date.now(),
};
const c=Number(r.total_return||0)>=0?'#3fb950':'#f85149';
const isPairsMode=String(r?.portfolio_mode||'').trim()==='pairs_spread_dual_leg';
const exitTemplateName=String(r?.exit_template||r?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE).trim()||DEFAULT_BACKTEST_EXIT_TEMPLATE;
const fixedProtectionText=r.use_stop_take?'已启用':'未启用';
const fixedProtectionRatio=`${Number.isFinite(Number(r.stop_loss_pct))?(Number(r.stop_loss_pct)*100).toFixed(1)+'%':'--'} / ${Number.isFinite(Number(r.take_profit_pct))?(Number(r.take_profit_pct)*100).toFixed(1)+'%':'--'}`;
const exitBreakdownText=formatBacktestExitReasonBreakdown(r?.exit_reason_breakdown);
box.innerHTML=`
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:18px;">
<div class="stat-box"><div class="stat-label">策略</div><div class="stat-value">${r.strategy}</div></div>
<div class="stat-box"><div class="stat-label">交易对</div><div class="stat-value">${r.symbol}</div></div>
<div class="stat-box"><div class="stat-label">周期</div><div class="stat-value">${r.timeframe}</div></div>
<div class="stat-box"><div class="stat-label">样本数</div><div class="stat-value">${r.data_points||0}</div></div>
</div>
${r?.model_id?`<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:18px;">
<div class="stat-box"><div class="stat-label">模型ID</div><div class="stat-value" style="font-size:13px;">${esc(String(r.model_id||'-'))}</div></div>
<div class="stat-box"><div class="stat-label">模型阈值</div><div class="stat-value">${Number.isFinite(Number(r.threshold))?Number(r.threshold).toFixed(2):'--'}</div></div>
<div class="stat-box"><div class="stat-label">模型特征数</div><div class="stat-value">${Array.isArray(r?.feature_columns)?r.feature_columns.length:'--'}</div></div>
<div class="stat-box"><div class="stat-label">模型标签</div><div class="stat-value" style="font-size:13px;">${esc(String(r.display_name||r.model_label||'-'))}</div></div>
</div>`:''}
${isPairsMode?`<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:18px;">
<div class="stat-box"><div class="stat-label">回测模式</div><div class="stat-value">双腿Spread</div></div>
<div class="stat-box"><div class="stat-label">副腿</div><div class="stat-value">${esc(r.pair_symbol||'--')}</div></div>
<div class="stat-box"><div class="stat-label">最新对冲比</div><div class="stat-value">${Number.isFinite(Number(r.hedge_ratio_last))?Number(r.hedge_ratio_last).toFixed(4):'--'}</div></div>
<div class="stat-box"><div class="stat-label">最新Z / 价差</div><div class="stat-value">${Number.isFinite(Number(r.z_score_last))?Number(r.z_score_last).toFixed(2):'--'} / ${Number.isFinite(Number(r.spread_last))?Number(r.spread_last).toFixed(4):'--'}</div></div>
</div>`:''}
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-bottom:18px;">
<div class="stat-box"><div class="stat-label">初始资金</div><div class="stat-value">$${Number(r.initial_capital||0).toLocaleString()}</div></div>
<div class="stat-box"><div class="stat-label">净收益率</div><div class="stat-value" style="color:${c}">${Number(r.total_return||0).toFixed(2)}%</div></div>
<div class="stat-box"><div class="stat-label">毛收益率</div><div class="stat-value">${Number(r.gross_total_return||0).toFixed(2)}%</div></div>
<div class="stat-box"><div class="stat-label">成本拖累</div><div class="stat-value" style="color:var(--warning)">${Number(r.cost_drag_return_pct||0).toFixed(2)}%</div></div>
</div>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;">
<div class="stat-box"><div class="stat-label">估算成本</div><div class="stat-value">$${Number(r.estimated_trade_cost_usd||0).toFixed(2)}</div></div>
<div class="stat-box"><div class="stat-label">胜率 / 交易数</div><div class="stat-value">${Number(r.win_rate||0).toFixed(2)}% / ${r.total_trades||0}</div></div>
<div class="stat-box"><div class="stat-label">最大回撤 / 夏普</div><div class="stat-value">${Number(r.max_drawdown||0).toFixed(2)}% / ${Number(r.sharpe_ratio||0).toFixed(2)}</div></div>
<div class="stat-box"><div class="stat-label">手续费/滑点</div><div class="stat-value">${(Number(r.commission_rate||0)*100).toFixed(4)}% / ${Number(r.slippage_bps||0).toFixed(2)}bps</div></div>
</div>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-top:12px;">
<div class="stat-box"><div class="stat-label">退出模板</div><div class="stat-value">${esc(backtestExitTemplateLabel(exitTemplateName))}</div></div>
<div class="stat-box"><div class="stat-label">模板退出分布</div><div class="stat-value">${esc(exitBreakdownText)}</div></div>
<div class="stat-box"><div class="stat-label">固定百分比叠加</div><div class="stat-value">${fixedProtectionText}</div></div>
<div class="stat-box"><div class="stat-label">固定止损/止盈</div><div class="stat-value">${fixedProtectionRatio}</div></div>
</div>
<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;margin-top:12px;">
<div class="stat-box"><div class="stat-label">固定叠加平仓次数</div><div class="stat-value">${Number(r.forced_protective_exits||0)} 次</div></div>
<div class="stat-box"><div class="stat-label">固定止损/止盈触发</div><div class="stat-value">${Number(r.forced_stop_exits||0)} / ${Number(r.forced_take_exits||0)}</div></div>
<div class="stat-box"><div class="stat-label">默认模板</div><div class="stat-value">${esc(backtestExitTemplateLabel(r?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE))}</div></div>
<div class="stat-box"><div class="stat-label">模板切换</div><div class="stat-value">${Array.isArray(r?.available_exit_templates)?r.available_exit_templates.length:BACKTEST_EXIT_TEMPLATE_OPTIONS.length} 个可选</div></div>
</div>
${(()=>{const slPct=Number(r.stop_loss_pct),tpPct=Number(r.take_profit_pct),exits=Number(r.forced_protective_exits||0),trades=Number(r.total_trades||0);if(r.use_stop_take&&exits===0&&trades>0){return`<div class="list-item" style="margin-top:8px;padding:8px 12px;background:rgba(255,177,95,.1);border:1px solid rgba(255,177,95,.3);border-radius:8px;color:var(--warning-soft);font-size:12px;">提示：固定止盈止损叠加已启用，但本次回测中未触发任何固定百分比强制平仓（止损${Number.isFinite(slPct)?(slPct*100).toFixed(1):'--'}% / 止盈${Number.isFinite(tpPct)?(tpPct*100).toFixed(1):'--'}%）。统一退出模板仍在独立生效；若你想验证固定比例叠加效果，可继续调整这两个阈值。</div>`;}return'';})()}
${isPairsMode&&r.entry_signals===0?'<div class="list-item">回测已完成。所选区间没有触发配对入场信号，交易数为 0。</div>':''}
${renderRangeLockIndicatorHtml(r,true)}`;
const ec=document.getElementById('backtest-equity-chart');
if(ec&&r.series?.length){
if(typeof Plotly==='undefined'){ec.innerHTML='<div class="list-item">图表库未加载，回测曲线暂不可用。</div>';return;}
const rows=(r.series||[]).map(i=>{const timestampMs=toMs(i.timestamp);return{timestampMs,timestamp:klineShanghaiAxisIso(timestampMs),equity:+i.equity,gross_equity:+i.gross_equity,drawdown:+i.drawdown,close:+i.close,pair_close:Number(i?.pair_close),spread:Number(i?.spread),z_score:Number(i?.z_score)};}).filter(i=>Number.isFinite(i.timestampMs)&&i.timestamp&&Number.isFinite(i.equity)&&Number.isFinite(i.gross_equity)&&Number.isFinite(i.drawdown)&&Number.isFinite(i.close));
if(!rows.length){ec.innerHTML='<div class="list-item">回测时间序列为空或时间格式异常。</div>';return;}
const normalizeTradeDirection=value=>{const raw=String(value||'').trim().toLowerCase();if(raw.startsWith('long'))return'long';if(raw.startsWith('short'))return'short';return'';};
const tradeDirectionText=direction=>direction==='long'?'Long':direction==='short'?'Short':'--';
const tradeDirectionColor=direction=>direction==='long'?'#3fb950':direction==='short'?'#f85149':'#9fb1c9';
const x=rows.map(i=>i.timestamp),e=rows.map(i=>i.equity),ge=rows.map(i=>i.gross_equity),dd=rows.map(i=>i.drawdown),cl=rows.map(i=>i.close);
const priceByTimestamp=new Map(rows.map(i=>[i.timestamp,i.close]));
const toTradeRows=list=>(list||[]).map(p=>{const timestampMs=toMs(p?.timestamp);const timestamp=klineShanghaiAxisIso(timestampMs);const linePrice=Number(priceByTimestamp.get(timestamp));const executionPrice=Number(p?.price);const direction=normalizeTradeDirection(p?.direction);const reason=String(p?.reason||'').trim();const label=[tradeDirectionText(direction),reason].filter(Boolean).join(' · ')||String(p?.direction||p?.reason||'').trim();return{timestampMs,timestamp,price:Number.isFinite(linePrice)?linePrice:executionPrice,executionPrice,direction,label};}).filter(p=>Number.isFinite(p.timestampMs)&&p.timestamp&&Number.isFinite(p.price));
const tp=r.trade_points||{},buyRows=toTradeRows(tp.buy_points),sellRows=toTradeRows(tp.sell_points),openRows=toTradeRows(tp.open_points),closeRows=toTradeRows(tp.close_points);
const traces=[
  {type:'scatter',mode:'lines',x,y:e,name:'净值曲线',line:{color:MarketDisplay.color('chart-aqua'),width:2.5},yaxis:'y'},
  {type:'scatter',mode:'lines',x,y:ge,name:'毛净值曲线',line:{color:MarketDisplay.color('accent'),width:1.4,dash:'dot'},yaxis:'y'},
  {type:'scatter',mode:'lines',x,y:dd,name:'回撤(%)',line:{color:MarketDisplay.color('negative'),width:1.3},yaxis:'y2',fill:'tozeroy',fillgradient:MarketDisplay.curveFill(MarketDisplay.color('negative'))},
  {type:'scatter',mode:'lines',x,y:cl,name:isPairsMode?'主腿价格':'价格',line:{color:MarketDisplay.color('text-sub'),width:1,dash:'dot'},text:cl.map(MarketDisplay.price),yaxis:'y3',hovertemplate:`%{x|%Y-%m-%d %H:%M:%S}<br>${isPairsMode?'主腿':'价格'}: %{text}<extra></extra>`},
];
const tradePriceLabels=i=>[MarketDisplay.price(i.price),MarketDisplay.price(i.executionPrice)];
const tradeHoverTemplate=(label)=>`%{x|%Y-%m-%d %H:%M:%S}<br>${label}: %{customdata[0]}<br>执行价: %{customdata[1]}<br>%{text}<extra></extra>`;
const pushDirectionalTradeTrace=(items,phase)=>{const isOpen=phase==='open';const phaseLabel=isOpen?'开仓':'平仓';const symbol=isOpen?'circle':'x';let rendered=0;['long','short'].forEach(direction=>{const matches=items.filter(i=>i.direction===direction);if(!matches.length)return;rendered+=matches.length;const directionLabel=tradeDirectionText(direction);traces.push({type:'scatter',mode:'markers',x:matches.map(i=>i.timestamp),y:matches.map(i=>i.price),name:`${directionLabel} ${phaseLabel}`,marker:{symbol,size:9,color:tradeDirectionColor(direction),line:{color:'#0e1b2a',width:1}},text:matches.map(i=>i.label||directionLabel),customdata:matches.map(tradePriceLabels),yaxis:'y3',hovertemplate:tradeHoverTemplate(`${phaseLabel}(${directionLabel})`)});});if(rendered===0&&items.length)traces.push({type:'scatter',mode:'markers',x:items.map(i=>i.timestamp),y:items.map(i=>i.price),name:`${phaseLabel}点`,marker:{symbol,size:9,color:isOpen?'#3fb950':'#f85149',line:{color:'#0e1b2a',width:1}},text:items.map(i=>i.label||phase),customdata:items.map(tradePriceLabels),yaxis:'y3',hovertemplate:tradeHoverTemplate(phaseLabel)});};
if(isPairsMode&&rows.some(i=>Number.isFinite(i.pair_close)))traces.push({type:'scatter',mode:'lines',x,y:rows.map(i=>i.pair_close),name:'副腿价格',text:rows.map(i=>MarketDisplay.price(i.pair_close)),line:{color:'#ffb15f',width:1,dash:'dash'},yaxis:'y3',hovertemplate:'%{x|%Y-%m-%d %H:%M:%S}<br>副腿: %{text}<extra></extra>'});
if(openRows.length||closeRows.length){
pushDirectionalTradeTrace(openRows,'open');
pushDirectionalTradeTrace(closeRows,'close');
}else{
if(buyRows.length)traces.push({type:'scatter',mode:'markers',x:buyRows.map(i=>i.timestamp),y:buyRows.map(i=>i.price),name:'买点',marker:{symbol:'triangle-up',size:9,color:'#3fb950',line:{color:'#0e1b2a',width:1}},customdata:buyRows.map(tradePriceLabels),yaxis:'y3',hovertemplate:'%{x|%Y-%m-%d %H:%M:%S}<br>买入: %{customdata[0]}<br>执行价: %{customdata[1]}<extra></extra>'});
if(sellRows.length)traces.push({type:'scatter',mode:'markers',x:sellRows.map(i=>i.timestamp),y:sellRows.map(i=>i.price),name:'卖点',marker:{symbol:'triangle-down',size:9,color:'#f85149',line:{color:'#0e1b2a',width:1}},customdata:sellRows.map(tradePriceLabels),yaxis:'y3',hovertemplate:'%{x|%Y-%m-%d %H:%M:%S}<br>卖出: %{customdata[0]}<br>执行价: %{customdata[1]}<extra></extra>'});
}
Plotly.newPlot(ec,traces,MarketDisplay.curveLayout({
  margin:{l:56,r:58,t:42,b:36},xaxis:plotlyTimeAxis({anchor:'y2'}),
  yaxis:{title:'权益',domain:[.3,1],side:'left'},
  yaxis2:{domain:[0,.21],anchor:'x',ticksuffix:'%',nticks:3,automargin:true},
  yaxis3:{...MarketDisplay.priceAxis(cl.at(-1)),title:isPairsMode?'主/副腿价格':'价格',overlaying:'y',side:'right',showgrid:false,automargin:true},
  legend:{orientation:'h',y:1.04,yanchor:'bottom'},
},ec),{responsive:true,displaylogo:false});
}
}
function getBacktestStrategyCatalogFromSelect(){
const sel=document.getElementById('backtest-strategy');
if(!sel)return{items:[],groups:[],byValue:{},orderIndex:{}};
const groups=[],items=[],byValue={},orderIndex={};
let idx=0;
const pushItem=(groupLabel,opt)=>{
  const value=String(opt?.value||'').trim();
  const label=String(opt?.textContent||'').trim();
  if(!value)return;
  const item={value,label,groupLabel:groupLabel||'其他'};
  items.push(item);
  byValue[value]=item;
  orderIndex[value]=idx++;
};
[...sel.children].forEach(node=>{
  if(!node||!node.tagName)return;
  const tag=String(node.tagName).toLowerCase();
  if(tag==='optgroup'){
    const groupLabel=String(node.label||'其他').trim()||'其他';
    const gItems=[...node.querySelectorAll('option')].map(opt=>{
      const value=String(opt.value||'').trim();
      const label=String(opt.textContent||'').trim();
      return value?{value,label,groupLabel}:null;
    }).filter(Boolean);
    if(gItems.length){
      groups.push({label:groupLabel,items:gItems});
      gItems.forEach(it=>{items.push(it);byValue[it.value]=it;orderIndex[it.value]=idx++;});
    }
    return;
  }
  if(tag==='option')pushItem('其他',node);
});
return{items,groups,byValue,orderIndex};
}
function backtestCompareCatalog(){if(!backtestUIState.compareCatalog)backtestUIState.compareCatalog=getBacktestStrategyCatalogFromSelect();return backtestUIState.compareCatalog||{items:[],groups:[],byValue:{},orderIndex:{}};}
function backtestCompareCurrentSource(){return String(document.getElementById('backtest-compare-source')?.value||'library').trim()||'library';}
function mapStrategyCatToBacktestGroup(cat){
const c=normalizeStrategyCategoryText(cat);
if(['趋势'].includes(c))return'趋势类';
if(['震荡'].includes(c))return'震荡类';
if(['动量'].includes(c))return'动量类';
if(['均值回归'].includes(c))return'均值回归类';
if(['突破'].includes(c))return'突破类';
if(['成交量'].includes(c))return'成交量类';
if(['波动率'].includes(c))return'波动率类';
if(['风险'].includes(c))return'风险类';
if(['统计套利'].includes(c))return'统计套利类';
if(['Fama因子'].includes(c))return'Fama因子类';
if(['微观结构'].includes(c))return'微观结构类';
if(['套利'].includes(c))return'套利类';
if(['量化'].includes(c))return'量化类';
if(['ML'].includes(c))return'ML类';
if(['宏观'].includes(c))return'宏观类';
return'其他';
}
async function getRegisteredStrategyTypesForCompare(){
if(!Array.isArray(state.strategies)||!state.strategies.length){
  try{
const d=await api('/strategies/list',{timeoutMs:STRATEGY_LIST_TIMEOUT_MS});
    state.strategies=Array.isArray(d?.registered)?d.registered:[];
  }catch(e){
    console.error(e);
  }
}
const counts={};
for(const s of (state.strategies||[])){
  const t=String(s?.strategy_type||'').trim();
  if(!t)continue;
  counts[t]=(counts[t]||0)+1;
}
return counts;
}
function renderBacktestComparePickerList(items, opts={}){
const box=document.getElementById('backtest-compare-strategy-list');
if(!box)return;
const catalog=backtestCompareCatalog();
const preserveSelection=opts.preserveSelection!==false;
const selectAll=!!opts.selectAll;
const fallbackToDefault=!!opts.useDefault;
const prevSelected=new Set(preserveSelection?getSelectedBacktestCompareStrategies():[]);
const hardDefaultSet=new Set(backtestUIState.defaultCompareStrategies||[]);
const groupsMap={};
for(const it of (items||[])){
  const g=String(it.groupLabel||'其他');
  (groupsMap[g]||(groupsMap[g]=[])).push(it);
}
const groupOrder=[...(catalog.groups||[]).map(g=>g.label),'量化类','其他'].filter((v,i,a)=>a.indexOf(v)===i);
const html=groupOrder.filter(g=>Array.isArray(groupsMap[g])&&groupsMap[g].length).map(g=>{
  const rows=(groupsMap[g]||[]).sort((a,b)=>{
    const ai=Number(catalog.orderIndex?.[a.value]??9999),bi=Number(catalog.orderIndex?.[b.value]??9999);
    return ai-bi || String(a.value).localeCompare(String(b.value),'zh-CN');
  }).map(it=>{
    let checked=false;
    if(selectAll) checked=true;
    else if(prevSelected.has(it.value)) checked=true;
    else if(fallbackToDefault && hardDefaultSet.has(it.value)) checked=true;
    const miniParts=[it.label];
    if(Number(it.registeredCount||0)>0)miniParts.push(`已注册${Number(it.registeredCount)}个实例`);
    return `<label class="backtest-compare-item"><input type="checkbox" data-bt-compare-strategy value="${esc(it.value)}" ${checked?'checked':''}><span>${esc(it.value)}</span><span class="mini">${esc(miniParts.join(' ｜ '))}</span></label>`;
  }).join('');
  return `<details class="backtest-compare-group" open><summary><span>${esc(g)}</span><span class="count">${(groupsMap[g]||[]).length} 个</span></summary><div class="backtest-compare-group-grid">${rows}</div></details>`;
}).join('') || '<div class="list-item">暂无可用回测策略</div>';
box.innerHTML=html;
const updateCount=()=>{const c=document.getElementById('backtest-compare-picked-count');if(c)c.textContent=`已选 ${getSelectedBacktestCompareStrategies().length}`;};
box.querySelectorAll('input[data-bt-compare-strategy]').forEach(cb=>cb.addEventListener('change',updateCount));
updateCount();
}
async function loadBacktestComparePickerSource(source='library', opts={}){
const src=String(source||'library').trim();
await ensureBacktestStrategySelect();
const catalog=backtestCompareCatalog();
let items=[];
if(src==='registered'){
  const counts=await getRegisteredStrategyTypesForCompare();
  const skipped=[];
  items=Object.keys(counts).map(type=>{
    const base=catalog.byValue?.[type];
    if(!base){skipped.push(type);return null;}
    const groupLabel=base.groupLabel || mapStrategyCatToBacktestGroup(getStrategyMeta(type).cat);
    const label=(base?.label)||type;
    return {value:type,label,groupLabel,registeredCount:counts[type]};
  }).filter(it=>it&&Boolean(it.value));
  backtestUIState.compareRegisteredSkipped=skipped;
  items.sort((a,b)=>{
    const ai=Number(catalog.orderIndex?.[a.value]??9999),bi=Number(catalog.orderIndex?.[b.value]??9999);
    return ai-bi || String(a.value).localeCompare(String(b.value),'zh-CN');
  });
}else{
  let available=(Array.isArray(state.strategyCatalogRows)&&state.strategyCatalogRows.length)
    ?state.strategyCatalogRows.filter(row=>row?.backtest_supported).map(row=>String(row?.name||'').trim()).filter(Boolean)
    :(Array.isArray(state.availableStrategyTypes)?state.availableStrategyTypes:[]);
  let libraryRows=Array.isArray(state.strategyLibraryRows)?state.strategyLibraryRows:[];
  if(!libraryRows.length){
    try{
      const lib=await api('/strategies/library',{timeoutMs:18000});
      state.strategyLibraryRows=Array.isArray(lib?.library)?lib.library:[];
      libraryRows=state.strategyLibraryRows;
    }catch(e){
      console.error(e);
    }
  }
  if(!available.length){
    try{
const d=await api('/strategies/list',{timeoutMs:STRATEGY_LIST_TIMEOUT_MS});
      state.availableStrategyTypes=Array.isArray(d?.strategies)?d.strategies:[];
      if(Array.isArray(d?.registered))state.strategies=d.registered;
      available=state.availableStrategyTypes;
    }catch(e){
      console.error(e);
    }
  }
  const sourceList=(Array.isArray(state.strategyCatalogRows)&&state.strategyCatalogRows.length)
    ?state.strategyCatalogRows.filter(row=>row?.backtest_supported).map(row=>String(row?.name||'').trim()).filter(Boolean)
    :((libraryRows&&libraryRows.length)?libraryRows.map(r=>String(r?.name||'').trim()).filter(Boolean):((available&&available.length)?available:(catalog.items||[]).map(it=>it.value)));
  items=sourceList.map(type=>{
    const base=catalog.byValue?.[type];
    const libMeta=(state.strategyCatalogRows||[]).find(r=>String(r?.name||'')===type)||(libraryRows||[]).find(r=>String(r?.name||'')===type)||{};
    const meta=getStrategyMeta(type);
    return {
      value:type,
      label:(base?.label)||`${type}${libMeta?.usage?` - ${String(libMeta.usage).slice(0,24)}`:''}`,
      groupLabel:(base?.groupLabel)||mapStrategyCatToBacktestGroup(libMeta?.category||meta.cat||'其他'),
      registeredCount:0
    };
  });
}
backtestUIState.compareSource=src;
renderBacktestComparePickerList(items,{
  preserveSelection: opts.preserveSelection!==false,
  selectAll: !!opts.selectAll,
  useDefault: src==='library' && opts.useDefault!==false
});
}
function initBacktestComparePicker(preload=false){
const box=document.getElementById('backtest-compare-strategy-list');
if(!box)return;
if(!backtestUIState._comparePickerBound){
  backtestUIState._comparePickerBound=true;
  const selAll=document.getElementById('btn-backtest-compare-select-all');
  const selNone=document.getElementById('btn-backtest-compare-select-none');
  const selDefault=document.getElementById('btn-backtest-compare-select-default');
  const sourceEl=document.getElementById('backtest-compare-source');
  const loadBtn=document.getElementById('btn-backtest-compare-load-source');
  const updateCount=()=>{const c=document.getElementById('backtest-compare-picked-count');if(c)c.textContent=`已选 ${getSelectedBacktestCompareStrategies().length}`;};
  if(selAll)selAll.onclick=()=>{box.querySelectorAll('input[data-bt-compare-strategy]').forEach(cb=>cb.checked=true);updateCount();};
  if(selNone)selNone.onclick=()=>{box.querySelectorAll('input[data-bt-compare-strategy]').forEach(cb=>cb.checked=false);updateCount();};
  if(selDefault)selDefault.onclick=async()=>{await loadBacktestComparePickerSource(backtestCompareCurrentSource(),{preserveSelection:false,selectAll:false,useDefault:true});};
  if(sourceEl)sourceEl.onchange=()=>{loadBacktestComparePickerSource(backtestCompareCurrentSource(),{preserveSelection:true,selectAll:true,useDefault:false}).catch(e=>notify(`加载策略集合失败: ${e.message}`,true));};
  if(loadBtn)loadBtn.onclick=()=>{loadBacktestComparePickerSource(backtestCompareCurrentSource(),{preserveSelection:true,selectAll:true,useDefault:false}).then(()=>{
    const skipped=Array.isArray(backtestUIState.compareRegisteredSkipped)?backtestUIState.compareRegisteredSkipped.length:0;
    if(backtestCompareCurrentSource()==='registered'&&skipped>0) notify(`已加载已注册策略类型（剔除不可回测 ${skipped} 个）`);
    else notify('策略集合已按来源加载');
  }).catch(e=>notify(`加载策略集合失败: ${e.message}`,true));};
  bindBacktestComparePresetControls();
}
renderBacktestComparePresetOptions();
if(preload||getActiveTabName()==='backtest'){
  loadBacktestComparePickerSource(backtestCompareCurrentSource(),{preserveSelection:true,selectAll:false,useDefault:true}).catch(e=>console.error(e));
}
}
function getSelectedBacktestCompareStrategies(){
const arr=[...document.querySelectorAll('input[data-bt-compare-strategy]:checked')].map(i=>String(i.value||'').trim()).filter(Boolean);
return arr;
}
function getBacktestComparePresets(){const raw=getLocalJson(BACKTEST_COMPARE_PRESET_KEY,{});return(raw&&typeof raw==='object'&&!Array.isArray(raw))?raw:{};}
function saveBacktestComparePresets(presets){setLocalJson(BACKTEST_COMPARE_PRESET_KEY,presets||{});}
function renderBacktestComparePresetOptions(){
const sel=document.getElementById('backtest-compare-preset-select');if(!sel)return;
const presets=getBacktestComparePresets();
const names=Object.keys(presets).sort((a,b)=>a.localeCompare(b,'zh-CN'));
sel.innerHTML=`<option value="">选择预设...</option>${names.map(n=>`<option value="${esc(n)}">${esc(n)} (${Array.isArray(presets[n])?presets[n].length:0})</option>`).join('')}`;
}
function applyBacktestCompareStrategySelection(list){
const set=new Set((Array.isArray(list)?list:[]).map(x=>String(x||'').trim()).filter(Boolean));
document.querySelectorAll('input[data-bt-compare-strategy]').forEach(cb=>{cb.checked=set.has(String(cb.value||''));});
const c=document.getElementById('backtest-compare-picked-count');if(c)c.textContent=`已选 ${getSelectedBacktestCompareStrategies().length}`;
}
function bindBacktestComparePresetControls(){
if(backtestUIState._presetBound)return;
backtestUIState._presetBound=true;
const btnSave=document.getElementById('btn-backtest-compare-preset-save');
const btnLoad=document.getElementById('btn-backtest-compare-preset-load');
const btnDelete=document.getElementById('btn-backtest-compare-preset-delete');
const nameEl=document.getElementById('backtest-compare-preset-name');
const selEl=document.getElementById('backtest-compare-preset-select');
if(btnSave)btnSave.onclick=()=>{
  const name=String(nameEl?.value||'').trim();
  if(!name){notify('请输入预设名称',true);return;}
  const picked=getSelectedBacktestCompareStrategies();
  if(!picked.length){notify('请至少勾选一个策略',true);return;}
  const presets=getBacktestComparePresets();
  presets[name]=picked;
  saveBacktestComparePresets(presets);
  renderBacktestComparePresetOptions();
  if(selEl)selEl.value=name;
  notify(`已保存预设：${name}（${picked.length}个策略）`);
};
if(btnLoad)btnLoad.onclick=()=>{
  const name=String(selEl?.value||'').trim();
  if(!name){notify('请先选择预设',true);return;}
  const presets=getBacktestComparePresets();
  const list=presets[name];
  if(!Array.isArray(list)||!list.length){notify('预设为空或不存在',true);return;}
  applyBacktestCompareStrategySelection(list);
  if(nameEl&&!nameEl.value.trim())nameEl.value=name;
  notify(`已加载预设：${name}`);
};
if(btnDelete)btnDelete.onclick=()=>{
  const name=String(selEl?.value||nameEl?.value||'').trim();
  if(!name){notify('请选择要删除的预设',true);return;}
  const presets=getBacktestComparePresets();
  if(!Object.prototype.hasOwnProperty.call(presets,name)){notify('预设不存在',true);return;}
  delete presets[name];
  saveBacktestComparePresets(presets);
  renderBacktestComparePresetOptions();
  if(nameEl&&nameEl.value.trim()===name)nameEl.value='';
  notify(`已删除预设：${name}`);
};
}
function btNum(v,d=2){const n=Number(v);return Number.isFinite(n)?n.toFixed(d):'--';}
function btPct(v,d=2){return `${btNum(v,d)}%`;}
function btMetricCell(v,type='num'){if(v===null||v===undefined||!Number.isFinite(Number(v)))return '--';if(type==='pct')return btPct(v,2);if(type==='usd')return `$${btNum(v,2)}`;if(type==='int')return `${Math.round(Number(v))}`;return btNum(v,2);}
function getBacktestRangeLockState(data, fallbackFromForm=true){
const formStart=backtestFormBound('backtest-start-date');
const formEnd=backtestFormBound('backtest-end-date');
const reqStart=String(data?.requested_start_date||'').trim() || (fallbackFromForm?formStart:'');
const reqEnd=String(data?.requested_end_date||'').trim() || (fallbackFromForm?formEnd:'');
// The API's timezone-naive candle boundaries are UTC. Display them alongside the requested offset.
const actualBound=value=>{
  const text=String(value||'').trim();
  if(!text)return '';
  return TS_TZ_SUFFIX_RE.test(text)?text:`${text}Z`;
};
const actualStart=actualBound(data?.start_date);
const actualEnd=actualBound(data?.end_date);
const hasReq=!!(reqStart||reqEnd);
const autoExpanded=Boolean(data?.auto_expanded_range);
if(!hasReq){
  return {locked:false,status:'未锁定',text:'未锁定（使用当前可用历史范围）',className:''};
}
if(autoExpanded){
  return {locked:false,status:'已解锁',text:`已解锁（区间样本不足，扩展到 ${actualStart||'-'} ~ ${actualEnd||'-'}）`,className:'warn'};
}
return {locked:true,status:'已锁定',text:`已锁定（请求 ${reqStart||'-'} ~ ${reqEnd||'-'}${actualStart&&actualEnd?`；实际 ${actualStart} ~ ${actualEnd}`:''}）`,className:'ok'};
}
function renderRangeLockIndicatorHtml(data, fallbackFromForm=true){
const s=getBacktestRangeLockState(data,fallbackFromForm);
return `<div class="list-item range-lock-row"><span>区间锁定</span><span class="status-badge ${s.className==='ok'?'connected':''}" ${s.className==='warn'?'style="background:rgba(255,177,95,.14);color:var(--warning-soft);border-color:rgba(255,177,95,.35);"':''}>${esc(s.status)}</span><span class="range-lock-text">${esc(s.text)}</span></div>`;
}
function getBacktestProtectionConfig(){
const enabled=!!document.getElementById('backtest-use-stop-take')?.checked;
const slRaw=Number(document.getElementById('backtest-stop-loss-pct')?.value||0);
const tpRaw=Number(document.getElementById('backtest-take-profit-pct')?.value||0);
const stopLossPct=(Number.isFinite(slRaw)&&slRaw>0&&slRaw<1)?slRaw:null;
const takeProfitPct=(Number.isFinite(tpRaw)&&tpRaw>0&&tpRaw<1)?tpRaw:null;
return{enabled,stopLossPct,takeProfitPct};
}
function validateBacktestProtectionConfig(){
const cfg=getBacktestProtectionConfig();
if(!cfg.enabled)return cfg;
const slEl=document.getElementById('backtest-stop-loss-pct');
const tpEl=document.getElementById('backtest-take-profit-pct');
const slRaw=Number(slEl?.value||0);
const tpRaw=Number(tpEl?.value||0);
if(!Number.isFinite(slRaw)||slRaw<=0||slRaw>=1){
  throw new Error('固定止损比例必须大于 0 且小于 1');
}
if(!Number.isFinite(tpRaw)||tpRaw<=0||tpRaw>=1){
  throw new Error('固定止盈比例必须大于 0 且小于 1');
}
return cfg;
}
function resolveBacktestRuntimeProtection(source=null){
const payload=(source&&typeof source==='object'&&!Array.isArray(source))?source:null;
const params=(payload?.params&&typeof payload.params==='object'&&!Array.isArray(payload.params))?payload.params:{};
const ui=payload?null:getBacktestProtectionConfig();
const rawExitTemplate=payload?.exit_template ?? payload?.default_exit_template ?? params?.exit_template ?? getBacktestExitTemplate();
const exitTemplate=BACKTEST_EXIT_TEMPLATE_OPTIONS.includes(String(rawExitTemplate||'').trim())?String(rawExitTemplate).trim():DEFAULT_BACKTEST_EXIT_TEMPLATE;
const stopLossRaw=Number(payload?.stop_loss_pct ?? params?.stop_loss_pct ?? (ui?.stopLossPct ?? NaN));
const takeProfitRaw=Number(payload?.take_profit_pct ?? params?.take_profit_pct ?? (ui?.takeProfitPct ?? NaN));
const stopLossPct=(Number.isFinite(stopLossRaw)&&stopLossRaw>0&&stopLossRaw<1)?stopLossRaw:null;
const takeProfitPct=(Number.isFinite(takeProfitRaw)&&takeProfitRaw>0&&takeProfitRaw<1)?takeProfitRaw:null;
const enabled=payload?.use_stop_take!==undefined
  ? !!payload.use_stop_take
  : (ui ? !!ui.enabled : (stopLossPct!==null || takeProfitPct!==null));
return{exitTemplate,enabled,stopLossPct,takeProfitPct};
}
function buildBacktestRuntimeStrategyParams(baseParams={},source=null){
const params=(baseParams&&typeof baseParams==='object'&&!Array.isArray(baseParams))?{...baseParams}:{};
const protection=resolveBacktestRuntimeProtection(source);
params.exit_template=protection.exitTemplate;
if(protection.enabled){
  if(Number.isFinite(protection.stopLossPct))params.stop_loss_pct=protection.stopLossPct;
  else delete params.stop_loss_pct;
  if(Number.isFinite(protection.takeProfitPct))params.take_profit_pct=protection.takeProfitPct;
  else delete params.take_profit_pct;
}else{
  delete params.stop_loss_pct;
  delete params.take_profit_pct;
}
return params;
}
function appendBacktestProtectionParams(url,cfg=null){
const conf=cfg||validateBacktestProtectionConfig();
let out=String(url||'');
const rawExitTemplate=String(conf?.exitTemplate||conf?.exit_template||getBacktestExitTemplate()).trim();
const exitTemplate=BACKTEST_EXIT_TEMPLATE_OPTIONS.includes(rawExitTemplate)?rawExitTemplate:DEFAULT_BACKTEST_EXIT_TEMPLATE;
out+=`&exit_template=${encodeURIComponent(exitTemplate)}`;
out+=`&use_stop_take=${conf.enabled?'true':'false'}`;
if(conf.enabled){
  if(Number.isFinite(conf.stopLossPct))out+=`&stop_loss_pct=${encodeURIComponent(conf.stopLossPct)}`;
  if(Number.isFinite(conf.takeProfitPct))out+=`&take_profit_pct=${encodeURIComponent(conf.takeProfitPct)}`;
}
return out;
}
function bindBacktestProtectionControls(){
const toggle=document.getElementById('backtest-use-stop-take');
const sl=document.getElementById('backtest-stop-loss-pct');
const tp=document.getElementById('backtest-take-profit-pct');
const apply=()=>{
  const on=!!toggle?.checked;
  if(sl)sl.disabled=!on;
  if(tp)tp.disabled=!on;
};
if(toggle)toggle.addEventListener('change',apply);
apply();
}
function getBacktestExtraPanel(){return document.getElementById('backtest-extra-output');}
function renderBacktestExtraLoading(title='处理中',detail=''){const out=getBacktestExtraPanel();if(!out)return;out.innerHTML=`<div class="list-item"><span>${esc(title)}</span><span>请稍候...</span></div>${detail?`<div class="list-item"><span>执行提示</span><span style="color:var(--text-sub);white-space:normal;word-break:break-word;text-align:right;">${esc(detail)}</span></div>`:''}`;}
function renderBacktestExtraStatus(title='已完成',detail='',statusText='完成'){const out=getBacktestExtraPanel();if(!out)return;out.innerHTML=`<div class="list-item"><span>${esc(title)}</span><span>${esc(statusText)}</span></div>${detail?`<div class="list-item"><span>执行提示</span><span style="color:var(--text-sub);white-space:normal;word-break:break-word;text-align:right;">${esc(detail)}</span></div>`:''}`;}
function renderBacktestExtraError(err){const out=getBacktestExtraPanel();if(!out)return;out.innerHTML=`<div class="list-item"><span>操作失败</span><span style="color:var(--negative-soft)">${esc(err?.message||String(err||'未知错误'))}</span></div>`;}
function renderBacktestRawBlock(data,label='原始JSON'){
return `<details><summary>${esc(label)}</summary><pre>${esc(JSON.stringify(data,null,2))}</pre></details>`;
}
function backtestCompareEntryTitle(row){
return String(row?.display_name||row?.model_label||row?.strategy||'-').trim()||'-';
}
async function runMlModelBacktestCompare(){
const selectedModels=getSelectedBacktestMlCompareModels();
if(!selectedModels.length)throw new Error('请至少勾选一个训练模型');
const capital=Number(document.getElementById('backtest-capital')?.value||10000);
const sd=backtestFormBound('backtest-start-date');
const ed=backtestFormBound('backtest-end-date');
const compareTimeoutMs=Math.max(90000, Math.min(10*60*1000, selectedModels.length*90000));
renderBacktestExtraLoading('ML 模型对比运行中',`将按模型原生币种 / 周期逐个回测，共 ${selectedModels.length} 个模型，预计超时保护 ${Math.round(compareTimeoutMs/1000)} 秒。`);
const exitTemplateName=getBacktestExitTemplate();
const protection=getBacktestProtectionConfig();
const tasks=selectedModels.map(async model=>{
  const params=buildMlBacktestParamsFromModel(model,buildBacktestRuntimeStrategyParams({},null));
  let u=`/backtest/run_custom?strategy=${encodeURIComponent('MLXGBoostStrategy')}&symbol=${encodeURIComponent(String(model?.symbol||'BTC/USDT'))}&timeframe=${encodeURIComponent(String(model?.timeframe||'1h'))}&initial_capital=${encodeURIComponent(capital)}&commission_rate=${encodeURIComponent(0.0004)}&slippage_bps=${encodeURIComponent(2)}&include_series=false&params_json=${encodeURIComponent(JSON.stringify(params))}`;
  if(sd)u+=`&start_date=${encodeURIComponent(sd)}`;
  if(ed)u+=`&end_date=${encodeURIComponent(ed)}`;
  u=appendBacktestProtectionParams(u,protection);
  try{
    const resp=await api(u,{method:'POST',timeoutMs:compareTimeoutMs});
    return{
      ...resp,
      strategy:'MLXGBoostStrategy',
      display_name:`${String(model?.symbol||'BTC/USDT')} / ${String(model?.timeframe||'1h')} / ${String(model?.model_id||'')}`,
      model_id:String(model?.model_id||'').trim(),
      model_label:mlModelLabel(model),
      register_spec:{
        strategy_type:'MLXGBoostStrategy',
        symbol:String(model?.symbol||'BTC/USDT'),
        timeframe:String(model?.timeframe||'1h'),
        params,
        exchange:String(model?.exchange||'binance').trim().toLowerCase()||'binance',
      },
    };
  }catch(err){
    return{
      strategy:'MLXGBoostStrategy',
      display_name:`${String(model?.symbol||'BTC/USDT')} / ${String(model?.timeframe||'1h')} / ${String(model?.model_id||'')}`,
      model_id:String(model?.model_id||'').trim(),
      model_label:mlModelLabel(model),
      symbol:String(model?.symbol||'BTC/USDT'),
      timeframe:String(model?.timeframe||'1h'),
      error:err?.message||String(err||'未知错误'),
      register_spec:{
        strategy_type:'MLXGBoostStrategy',
        symbol:String(model?.symbol||'BTC/USDT'),
        timeframe:String(model?.timeframe||'1h'),
        params,
        exchange:String(model?.exchange||'binance').trim().toLowerCase()||'binance',
      },
    };
  }
});
const results=await Promise.all(tasks);
return{
  compare_mode:'ml_models',
  strategy:'MLXGBoostStrategy',
  symbol:'按模型原生币种',
  timeframe:'按模型原生周期',
  initial_capital:capital,
  requested_start_date:sd||'',
  requested_end_date:ed||'',
  start_date:sd||'',
  end_date:ed||'',
  commission_rate:0.0004,
  slippage_bps:2,
  exit_template:exitTemplateName,
  default_exit_template:DEFAULT_BACKTEST_EXIT_TEMPLATE,
  use_stop_take:!!protection.enabled,
  stop_loss_pct:protection.stopLossPct,
  take_profit_pct:protection.takeProfitPct,
  results,
  data_points:results.reduce((sum,row)=>sum+Number(row?.data_points||0),0),
  _compare_request_meta:{
    mode:'ml_models',
    note:'已按训练模型的原生配置执行回测对比',
  },
};
}
function renderBacktestCompareOutput(data){
const out=getBacktestExtraPanel();if(!out)return;
const regCfg=getBacktestRegisterOptions();
const rows=Array.isArray(data?.results)?data.results:[];
const okRows=rows.filter(r=>r&&typeof r==='object'&&!r.error);
const errRows=rows.filter(r=>r&&r.error);
const isMlCompare=String(data?.compare_mode||'').trim()==='ml_models';
if(!rows.length){out.innerHTML='<div class="list-item"><span>多策略对比</span><span>无结果</span></div>';return;}
const ranked=[...okRows].sort((a,b)=>Number(b?.total_return||-1e9)-Number(a?.total_return||-1e9)||Number(b?.sharpe_ratio||-1e9)-Number(a?.sharpe_ratio||-1e9));
const best=ranked[0]||null;
const stable=[...okRows].sort((a,b)=>((Number(b.total_return||0)-Number(b.max_drawdown||0))- (Number(a.total_return||0)-Number(a.max_drawdown||0))));
const bestBalanced=stable[0]||null;
const avgRet=okRows.length?okRows.reduce((s,x)=>s+Number(x.total_return||0),0)/okRows.length:0;
const avgSharpe=okRows.length?okRows.reduce((s,x)=>s+Number(x.sharpe_ratio||0),0)/okRows.length:0;
const optimizedCount=okRows.filter(r=>r.optimization_applied).length;
const compareOpt=(data&&typeof data.compare_optimization==='object'&&data.compare_optimization)?data.compare_optimization:{};
const compareRequestMeta=(data&&typeof data._compare_request_meta==='object'&&data._compare_request_meta)?data._compare_request_meta:{};
const exitTemplateName=String(data?.exit_template||data?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE).trim()||DEFAULT_BACKTEST_EXIT_TEMPLATE;
const selectedCount=Math.max(0,Number(compareOpt?.selected_count||optimizedCount||0));
const skippedBudgetCount=Math.max(0,Number(compareOpt?.skipped_count||okRows.filter(r=>r?.optimization_skipped_for_budget).length||0));
const compareRangeText=`${esc(String(data?.requested_start_date||data?.start_date||'-'))} ~ ${esc(String(data?.requested_end_date||data?.end_date||'-'))}`;
const compareDataSummary=`${Number(data?.data_points||0)} 根K线 / 成功 ${okRows.length} / 总计 ${rows.length}`;
const compareExecutionSummary=isMlCompare
  ? `已执行 ${okRows.length} 个模型资产回测${errRows.length?`，失败 ${errRows.length} 个`:''}`
  : data?.pre_optimize
  ? `已优化 ${optimizedCount} 个，预算内候选 ${selectedCount} 个${skippedBudgetCount>0?`，跳过 ${skippedBudgetCount} 个`:''}${errRows.length?`，失败 ${errRows.length} 个`:''}`
  : `未启用预优化${errRows.length?`，失败 ${errRows.length} 个`:''}`;
const compareBudgetNote=!isMlCompare&&compareOpt?.adaptive_capped
  ? String(compareOpt?.summary||'已启用快速预优化，以控制大规模多策略对比耗时。')
  : '';
const compareOptSummary=isMlCompare
  ? (bestBalanced?`建议下一步用 ${backtestCompareEntryTitle(bestBalanced)} 做滚动验证 / 阈值微调`:'暂无可推荐模型')
  : data?.pre_optimize
  ? String(compareOpt?.summary||`已预优化 ${optimizedCount}/${okRows.length} 个策略（目标: ${esc(data?.optimize_objective||'total_return')}, trials=${Number(data?.optimize_max_trials||0)})`)
  : (bestBalanced?`建议下一步用 ${backtestCompareEntryTitle(bestBalanced)} ${isMlCompare?'做滚动验证 / 阈值微调':'做参数优化'}`: '暂无可推荐策略');
backtestUIState.lastCompare={...(data||{}), ranked:[...ranked]};
out.innerHTML=`
<div class="list-item"><span>${isMlCompare?'ML 模型对比':'多策略对比'}（${esc(data.symbol||'-')} / ${esc(data.timeframe||'-')}）</span><span>成功 ${okRows.length} / 总计 ${rows.length}</span></div>
${compareRequestMeta.autoWindowApplied?`<div class="list-item"><span>自动区间</span><span style="color:var(--text-sub);white-space:normal;word-break:break-word;text-align:right;">${esc(compareRequestMeta.note||'已自动锁定近期区间')}</span></div>`:''}
${renderRangeLockIndicatorHtml(data,false)}
<div class="list-item"><span>实际回测区间 / 样本</span><span>${compareRangeText} | ${compareDataSummary}</span></div>
<div class="list-item"><span>退出模板 / 预优化</span><span>${esc(backtestExitTemplateLabel(exitTemplateName))} | ${esc(compareExecutionSummary)}</span></div>
${compareBudgetNote?`<div class="list-item"><span>预算提示</span><span style="color:var(--text-sub);white-space:normal;word-break:break-word;text-align:right;">${esc(compareBudgetNote)}</span></div>`:''}
<div class="backtest-subgrid">
  <div class="stat-box"><div class="stat-label">${isMlCompare?'最佳收益模型':'最佳收益策略'}</div><div class="stat-value">${esc(backtestCompareEntryTitle(best))}</div><div class="stat-label">${best?`${btPct(best.total_return)} / 夏普 ${btNum(best.sharpe_ratio)}`:'--'}</div></div>
  <div class="stat-box"><div class="stat-label">均衡推荐（收益-回撤）</div><div class="stat-value">${esc(backtestCompareEntryTitle(bestBalanced))}</div><div class="stat-label">${bestBalanced?`${btPct(bestBalanced.total_return)} / 回撤 ${btPct(bestBalanced.max_drawdown)}`:'--'}</div></div>
  <div class="stat-box"><div class="stat-label">平均收益 / 平均夏普</div><div class="stat-value">${btPct(avgRet)} / ${btNum(avgSharpe)}</div><div class="stat-label">成本: 手续费 ${(Number(data?.commission_rate||0)*100).toFixed(4)}% + 滑点 ${btNum(data?.slippage_bps||0)}bps</div></div>
  <div class="stat-box"><div class="stat-label">结论建议</div><div class="stat-value">${best&&best.total_return>0?(isMlCompare?'优先保留前3个模型做滚动验证':'优先回测前3名细化参数'):'先降低周期/成本或换策略组'}</div><div class="stat-label">${esc(compareOptSummary)}</div></div>
  <div class="stat-box"><div class="stat-label">统一退出模板</div><div class="stat-value">${esc(backtestExitTemplateLabel(exitTemplateName))}</div><div class="stat-label">当前对比结果均基于同一离场模板</div></div>
  <div class="stat-box"><div class="stat-label">预优化覆盖</div><div class="stat-value">${optimizedCount} / ${selectedCount||okRows.length}</div><div class="stat-label">${skippedBudgetCount>0?`预算跳过 ${skippedBudgetCount} 个候选`:'本次未触发预算跳过'}</div></div>
</div>
<div class="inline-actions" style="margin-top:10px;">
  <button type="button" class="btn btn-primary btn-sm" id="btn-backtest-register-best">${isMlCompare?'注册收益第一模型（新实例）':'注册收益第一策略（新实例）'}</button>
  <button type="button" class="btn btn-primary btn-sm" id="btn-backtest-register-top3">${isMlCompare?'注册前3模型（新实例）':'注册前3策略（新实例）'}</button>
  <span style="font-size:12px;color:var(--text-sub);">新实例选项：资金占比 ${regCfg.allocation.toFixed(2)}${regCfg.autoStart?' | 自动启动':''}${regCfg.suffix?` | 后缀 ${regCfg.suffix}`:''}</span>
</div>
<div class="section-title">${isMlCompare?'模型排行榜（按收益率排序，点击行可在上方预览该模型区间回测）':'策略排行榜（按收益率排序，点击行可在上方预览该策略区间回测）'}</div>
<div class="backtest-table-wrap">
<table class="data-table">
<thead><tr><th>排名</th><th>${isMlCompare?'模型':'策略'}</th><th>标的 / 周期</th><th>参数来源</th><th>收益率</th><th>夏普</th><th>回撤</th><th>胜率</th><th>交易数</th><th>建议样本</th><th>零交易诊断</th><th>成本拖累</th><th>质量</th><th>操作</th></tr></thead>
<tbody>
${ranked.map((r,i)=>`<tr class="bt-compare-row ${Number(backtestUIState?.lastComparePreviewRank??-1)===i?'active-preview':''}" data-rank-index="${i}" onclick="previewCompareStrategyByRank(${i})" style="cursor:pointer;">
<td>${i+1}</td>
<td>${esc(backtestCompareEntryTitle(r))}</td>
<td>${esc(String(r?.symbol||'-'))} / ${esc(String(r?.timeframe||'-'))}</td>
<td>${isMlCompare?'模型参数':(r.optimization_applied?`已优化 (${esc(r.optimization_objective||'')})`:(r.optimization_skipped_for_budget?'预算跳过':'默认参数'))}</td>
<td class="${Number(r.total_return||0)>=0?'positive':'negative'}">${btPct(r.total_return)}</td>
<td>${btNum(r.sharpe_ratio)}</td>
<td>${btPct(r.max_drawdown)}</td>
<td>${btPct(r.win_rate)}</td>
<td>${btMetricCell(r.total_trades,'int')}</td>
<td>${btMetricCell(r.recommended_min_bars,'int')}</td>
<td style="max-width:260px;white-space:normal;word-break:break-word;color:${Number(r.total_trades||0)===0?'#f2c96d':'#9fb1c9'};">${esc(r.zero_trade_reason||'--')}</td>
<td>${btPct(r.cost_drag_return_pct)}</td>
<td>${esc(r.quality_flag||'-')}</td>
<td>
  <div class="inline-actions" style="gap:6px;">
    <button type="button" class="btn btn-primary btn-sm" onclick="event.stopPropagation();previewCompareStrategyByRank(${i})">预览</button>
    <button type="button" class="btn btn-primary btn-sm" onclick="event.stopPropagation();registerCompareStrategyByRank(${i})">注册</button>
  </div>
</td>
</tr>`).join('') || '<tr><td colspan="14">无成功结果</td></tr>'}
</tbody></table></div>
<div id="backtest-extra-chart" class="backtest-chart"></div>
${errRows.length?`<div class="section-title">失败策略</div><div class="backtest-table-wrap"><table class="data-table"><thead><tr><th>策略</th><th>错误</th></tr></thead><tbody>${errRows.map(r=>`<tr><td>${esc(r.strategy||'-')}</td><td>${esc(r.error||'')}</td></tr>`).join('')}</tbody></table></div>`:''}
${renderBacktestRawBlock(data,'查看原始对比结果(JSON)')}
`;
const regBest=document.getElementById('btn-backtest-register-best');
if(regBest)regBest.onclick=()=>registerCompareStrategyByRank(0);
const regTop3=document.getElementById('btn-backtest-register-top3');
if(regTop3)regTop3.onclick=()=>registerTopCompareStrategies(3);
renderBacktestCompareChart(ranked.slice(0,12));
}
function renderBacktestCompareChart(rows){
const el=document.getElementById('backtest-extra-chart');
if(!el)return;
if(typeof Plotly==='undefined'){el.innerHTML='<div class="list-item">图表库未加载，无法显示对比图。</div>';return;}
preparePlotlyHost(el);
if(!rows.length){el.innerHTML='<div class="list-item">暂无可视化数据</div>';return;}
const names=rows.map(r=>backtestCompareEntryTitle(r));
const ret=rows.map(r=>Number(r.total_return||0));
const dd=rows.map(r=>-Math.abs(Number(r.max_drawdown||0)));
const sharpe=rows.map(r=>Number(r.sharpe_ratio||0));
Plotly.react(el,[
{type:'bar',x:names,y:ret,name:'收益率%',marker:{color:ret.map(v=>v>=0?'#1f9d63':'#c94b58')}},
{type:'scatter',mode:'lines+markers',x:names,y:sharpe,name:'夏普',yaxis:'y2',line:{color:'#4da3ff',width:2}},
{type:'bar',x:names,y:dd,name:'-回撤%',marker:{color:'#8b5cf6',opacity:0.35}},
],MarketDisplay.chartLayout({
paper_bgcolor:'#111723',plot_bgcolor:'#111723',font:{color:'#d7dde8'},
margin:{l:50,r:46,t:18,b:90},
xaxis:{tickangle:-30,automargin:true},
yaxis:{title:'收益/回撤(%)',showgrid:true,gridcolor:'#283242'},
yaxis2:{title:'夏普',overlaying:'y',side:'right',showgrid:false},
barmode:'group',
legend:{orientation:'h',y:1.12}
}),{responsive:true,displaylogo:false});
schedulePlotlyResize(el.parentElement||document);
}
function renderBacktestOptimizeOutput(data){
const out=getBacktestExtraPanel();if(!out)return;
const regCfg=getBacktestRegisterOptions();
backtestUIState.lastOptimize=data||null;
const best=data?.best||null;
const top=Array.isArray(data?.top)?data.top:[];
const allTrials=Array.isArray(data?.all_trials)?data.all_trials:[];
const objective=String(data?.objective||'total_return');
const objectiveMap={total_return:'收益率',sharpe_ratio:'夏普',win_rate:'胜率'};
const objectiveLabel=objectiveMap[objective]||objective;
const strategyName=String(data?.strategy_type||data?.strategy||'').trim();
const strategyMeta=getStrategyMeta(strategyName);
const newsCount=Math.max(0,Number(data?.news_events_count||0));
const fundingAvailable=!!data?.funding_available;
const optimizeViewMeta=((meta)=>{
  const family=String(meta?.family||'traditional');
  const decision=String(meta?.decisionEngine||'rule');
  const resolvedDataMode=String(data?.data_mode||'').trim();
  if(family==='ml'){
    return {
      familyLabel:'ML驱动',
      familyColor:'#ff6b35',
      familyBg:'rgba(255,107,53,.14)',
      decisionLabel:'ML / 模型决策',
      dataMode:resolvedDataMode||'OHLCV only',
      dataHint:newsCount>0||fundingAvailable?'当前模型回测已带增强上下文':'当前模型回测以 OHLCV 为主',
    };
  }
  if(family==='ai_glm'||family==='ai_openai'||decision==='glm'||decision==='openai'){
    return {
      familyLabel:'OpenAI/AI驱动',
      familyColor:'#38bdf8',
      familyBg:'rgba(56,189,248,.14)',
      decisionLabel:'OpenAI / AI事件决策',
      dataMode:resolvedDataMode||'OHLCV only',
      dataHint:newsCount>0||fundingAvailable?'本次优化已接入历史新闻/宏观增强':'当前区间未命中可用新闻/宏观增强',
    };
  }
  return {
    familyLabel:'传统规则',
    familyColor:'#94a3b8',
    familyBg:'rgba(148,163,184,.14)',
    decisionLabel:'规则 / 指标决策',
    dataMode:resolvedDataMode||'OHLCV',
    dataHint:'价格与成交量主线回测',
  };
})(strategyMeta);
const familyBadge=`<span style="display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;background:${optimizeViewMeta.familyBg};border:1px solid ${optimizeViewMeta.familyColor}44;color:${optimizeViewMeta.familyColor};font-size:12px;font-weight:700;">${esc(optimizeViewMeta.familyLabel)}</span>`;
const dataBadge=`<span style="display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;background:var(--border-subtle);border:1px solid var(--border-strong);color:var(--text-sub);font-size:12px;font-weight:700;">${esc(optimizeViewMeta.dataMode)}</span>`;
const newsBadge=`<span style="display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;background:var(--card-bg);border:1px solid var(--neutral);color:var(--accent-soft);font-size:12px;font-weight:700;">News ${newsCount}</span>`;
out.innerHTML=`
<div class="list-item"><span>参数优化（${esc(data?.strategy||'-')} / ${esc(data?.symbol||'-')} / ${esc(data?.timeframe||'-')}） ${familyBadge} ${dataBadge} ${newsBadge}</span><span>试验 ${Number(data?.trials||top.length||0)} 次</span></div>
${renderRangeLockIndicatorHtml(data,false)}
<div class="list-item"><span>回测区间 / 样本数</span><span>${esc(String(data?.requested_start_date||data?.start_date||'-'))} ~ ${esc(String(data?.requested_end_date||data?.end_date||'-'))} | ${Number(data?.data_points||0)} 根</span></div>
<div class="backtest-subgrid">
  <div class="stat-box"><div class="stat-label">优化目标</div><div class="stat-value">${esc(objectiveLabel)}</div><div class="stat-label">手续费 ${(Number(data?.commission_rate||0)*100).toFixed(4)}% | 滑点 ${btNum(data?.slippage_bps||0)}bps</div></div>
  <div class="stat-box"><div class="stat-label">最佳得分</div><div class="stat-value">${btNum(best?.score||0)}</div><div class="stat-label">${best?`收益 ${btPct(best.metrics?.total_return)} / 回撤 ${btPct(best.metrics?.max_drawdown)} / 夏普 ${btNum(best.metrics?.sharpe_ratio)}`:'--'}</div></div>
  <div class="stat-box"><div class="stat-label">推荐参数</div><div class="stat-value">${best&&best.params?Object.keys(best.params).length:0} 项</div><div class="stat-label">${best&&best.params?esc(Object.entries(best.params).map(([k,v])=>`${k}=${v}`).join(', ')):'--'}</div></div>
  <div class="stat-box"><div class="stat-label">决策引擎</div><div class="stat-value">${esc(optimizeViewMeta.familyLabel)}</div><div class="stat-label">${esc(optimizeViewMeta.decisionLabel)} | ${esc(optimizeViewMeta.dataMode)}</div></div>
  <div class="stat-box"><div class="stat-label">增强数据</div><div class="stat-value">News ${newsCount}</div><div class="stat-label">${fundingAvailable?'Funding/Macro 已启用':'Funding/Macro 未命中'}</div></div>
  <div class="stat-box"><div class="stat-label">建议</div><div class="stat-value">${best&&Number(best.metrics?.max_drawdown||0)<20?'可做滚动验证':'先降低风险参数/换周期'}</div><div class="stat-label">${esc(optimizeViewMeta.dataHint)}</div></div>
</div>
<div class="inline-actions" style="margin-top:10px;">
  <button type="button" class="btn btn-primary btn-sm" id="btn-apply-opt-best">一键回填最佳参数到策略参数编辑</button>
  <button type="button" class="btn btn-primary btn-sm" id="btn-register-opt-best" onclick="registerOptimizeBestAsNewStrategyInstance()">按最佳参数注册新实例</button>
  <span style="font-size:12px;color:var(--text-sub);">回填仅填前端编辑面板；注册选项：${regCfg.allocation.toFixed(2)}${regCfg.autoStart?' / 自动启动':''}${regCfg.suffix?` / ${regCfg.suffix}`:''}</span>
</div>
<div class="section-title">Top 参数组合</div>
<div class="backtest-table-wrap">
<table class="data-table">
<thead><tr><th>排名</th><th>引擎</th><th>数据层</th><th>得分(${esc(objectiveLabel)})</th><th>收益率</th><th>夏普</th><th>回撤</th><th>胜率</th><th>交易数</th><th>交易点</th><th>零交易原因</th><th>参数</th><th>操作</th></tr></thead>
<tbody>
${top.map((t,i)=>{
const entrySignals=Number(t?.metrics?.entry_signals||0);
const exitSignals=Number(t?.metrics?.exit_signals||0);
const tradePoints=entrySignals+exitSignals;
const zeroTradeReason=String(t?.metrics?.zero_trade_reason||'').trim();
const tradePointText=tradePoints>0?`${tradePoints} (${entrySignals}/${exitSignals})`:'0';
const zeroTradeHtml=zeroTradeReason
  ? `<span title="${esc(zeroTradeReason)}" style="color:var(--warning);">${esc(zeroTradeReason.length>20?`${zeroTradeReason.slice(0,20)}...`:zeroTradeReason)}</span>`
  : '<span style="color:var(--text-faint);">--</span>';
return `<tr class="bt-optimize-row ${Number(backtestUIState?.lastOptimizePreviewRank??-1)===i?'active-preview':''}" data-rank-index="${i}" onclick="previewOptimizeTrialByRank(${i})" style="cursor:pointer;">
<td>${i+1}</td>
<td><span style="display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;background:${optimizeViewMeta.familyBg};border:1px solid ${optimizeViewMeta.familyColor}44;color:${optimizeViewMeta.familyColor};font-size:11px;font-weight:700;">${esc(optimizeViewMeta.familyLabel)}</span></td>
<td><span style="display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;background:var(--border-subtle);border:1px solid var(--border-strong);color:var(--text-sub);font-size:11px;font-weight:700;">${esc(optimizeViewMeta.dataMode)}</span></td>
<td>${btNum(t.score)}</td>
<td class="${Number(t?.metrics?.total_return||0)>=0?'positive':'negative'}">${btPct(t?.metrics?.total_return)}</td>
<td>${btNum(t?.metrics?.sharpe_ratio)}</td>
<td>${btPct(t?.metrics?.max_drawdown)}</td>
<td>${btPct(t?.metrics?.win_rate)}</td>
<td>${btMetricCell(t?.metrics?.total_trades,'int')}</td>
<td title="入场/出场 = ${entrySignals}/${exitSignals}">${esc(tradePointText)}</td>
<td>${zeroTradeHtml}</td>
<td>${esc(Object.entries(t.params||{}).map(([k,v])=>`${k}=${v}`).join(', '))}</td>
<td><div class="inline-actions" style="justify-content:flex-end;gap:6px;flex-wrap:wrap;"><button type="button" class="btn btn-primary btn-sm" onclick="event.stopPropagation();previewOptimizeTrialByRank(${i})">预览</button><button type="button" class="btn btn-primary btn-sm" onclick="event.stopPropagation();registerOptimizeTrialByRank(${i}, this)">注册</button></div></td>
</tr>`;}).join('') || '<tr><td colspan="13">无优化结果</td></tr>'}
</tbody></table></div>
<div id="backtest-extra-chart" class="backtest-chart"></div>
<div id="backtest-extra-heatmap" class="backtest-heatmap"></div>
${renderBacktestRawBlock(data,'查看原始优化结果(JSON)')}
`;
const applyBtn=document.getElementById('btn-apply-opt-best');
if(applyBtn)applyBtn.onclick=applyBestOptimizeParamsToStrategyEditor;
const regBtn=document.getElementById('btn-register-opt-best');
if(regBtn)regBtn.onclick=registerOptimizeBestAsNewStrategyInstance;
renderBacktestOptimizeChart(top,objectiveLabel);
renderBacktestOptimizeHeatmap(data,objectiveLabel,allTrials);
}
function renderBacktestOptimizeChart(top,objectiveLabel){
const el=document.getElementById('backtest-extra-chart');
if(!el)return;
if(typeof Plotly==='undefined'){el.innerHTML='<div class="list-item">图表库未加载，无法显示优化图。</div>';return;}
preparePlotlyHost(el);
const rows=(Array.isArray(top)?top:[]).slice(0,10);
if(!rows.length){el.innerHTML='<div class="list-item">暂无可视化优化结果</div>';return;}
const x=rows.map((_,i)=>`#${i+1}`);
const score=rows.map(r=>Number(r.score||0));
const ret=rows.map(r=>Number(r?.metrics?.total_return||0));
const dd=rows.map(r=>Number(r?.metrics?.max_drawdown||0));
const wr=rows.map(r=>Number(r?.metrics?.win_rate||0));
Plotly.react(el,[
{type:'bar',x,y:score,name:`得分(${objectiveLabel})`,marker:{color:'#1f9d63'}},
{type:'scatter',mode:'lines+markers',x,y:ret,name:'收益率%',yaxis:'y2',line:{color:'#4da3ff'}},
{type:'scatter',mode:'lines+markers',x,y:wr,name:'胜率%',yaxis:'y2',line:{color:'#ffd166'}},
{type:'scatter',mode:'lines+markers',x,y:dd,name:'最大回撤%',yaxis:'y2',line:{color:'#f85149',dash:'dot'}},
],MarketDisplay.chartLayout({
paper_bgcolor:'#111723',plot_bgcolor:'#111723',font:{color:'#d7dde8'},
margin:{l:50,r:52,t:18,b:42},
xaxis:{title:'Top 组合排名'},
yaxis:{title:'优化得分',showgrid:true,gridcolor:'#283242'},
yaxis2:{title:'收益/胜率/回撤(%)',overlaying:'y',side:'right',showgrid:false},
legend:{orientation:'h',y:1.12}
}),{responsive:true,displaylogo:false});
schedulePlotlyResize(el.parentElement||document);
}
function renderBacktestOptimizeHeatmap(data,objectiveLabel,allTrials){
const el=document.getElementById('backtest-extra-heatmap');
if(!el)return;
if(typeof Plotly==='undefined'){el.innerHTML='<div class="list-item">图表库未加载，无法显示参数敏感性热力图。</div>';return;}
preparePlotlyHost(el);
const rows=(Array.isArray(allTrials)&&allTrials.length?allTrials:(data?.top||[]).map(t=>({params:t.params||{},score:t.score,total_return:t?.metrics?.total_return,max_drawdown:t?.metrics?.max_drawdown,win_rate:t?.metrics?.win_rate})));
if(!rows.length){el.innerHTML='<div class="list-item">暂无热力图数据</div>';return;}
const paramKeys=[...new Set(rows.flatMap(r=>Object.keys(r?.params||{})))];
if(paramKeys.length!==2){el.innerHTML=`<div class="list-item">参数敏感性热力图仅在“2参数策略”时显示（当前 ${paramKeys.length} 个参数）</div>`;return;}
const [k1,k2]=paramKeys;
const xVals=[...new Set(rows.map(r=>r?.params?.[k1]).filter(v=>v!==undefined))];
const yVals=[...new Set(rows.map(r=>r?.params?.[k2]).filter(v=>v!==undefined))];
const sortMaybe=(arr)=>arr.sort((a,b)=>(Number.isFinite(Number(a))&&Number.isFinite(Number(b)))?(Number(a)-Number(b)):String(a).localeCompare(String(b)));
sortMaybe(xVals);sortMaybe(yVals);
if(xVals.length<2||yVals.length<2){el.innerHTML='<div class="list-item">热力图需要两个参数都至少有2个取值</div>';return;}
const metricKey=String(data?.objective||'total_return')==='sharpe_ratio'?'score':'score';
const z=yVals.map(y=>xVals.map(x=>{
const cell=rows.filter(r=>String(r?.params?.[k1])===String(x)&&String(r?.params?.[k2])===String(y));
if(!cell.length)return null;
return Math.max(...cell.map(r=>Number(r?.[metricKey]??r?.score??0)).filter(v=>Number.isFinite(v)));
}));
const text=yVals.map(y=>xVals.map(x=>{
const cell=rows.find(r=>String(r?.params?.[k1])===String(x)&&String(r?.params?.[k2])===String(y));
if(!cell)return '';
return `收益 ${btPct(cell.total_return)}<br>胜率 ${btPct(cell.win_rate)}<br>回撤 ${btPct(cell.max_drawdown)}`;
}));
Plotly.react(el,[{
type:'heatmap',
x:xVals.map(v=>String(v)),
y:yVals.map(v=>String(v)),
z,
colorscale:'Viridis',
hovertemplate:`${esc(k1)}=%{x}<br>${esc(k2)}=%{y}<br>得分=${objectiveLabel==='胜率'?'%{z:.2f}%':'%{z:.4f}'}<br>%{text}<extra></extra>`,
text,
colorbar:{title:`得分(${objectiveLabel})`,thickness:14}
}],MarketDisplay.chartLayout({
paper_bgcolor:'#111723',plot_bgcolor:'#111723',font:{color:'#d7dde8'},
margin:{l:70,r:34,t:26,b:60},
title:{text:`参数敏感性热力图：${k1} × ${k2}`,font:{size:13,color:'#d7e6fb'}},
xaxis:{title:k1,automargin:true},
yaxis:{title:k2,automargin:true}
}),{responsive:true,displaylogo:false});
schedulePlotlyResize(el.parentElement||document);
}
function ensureStrategyEditorRuntimeExitFields(panel,params={}){
const host=panel&&typeof panel.querySelectorAll==='function'?panel:document.getElementById('strategy-edit-panel');
if(!host)return;
const grids=host.querySelectorAll('.param-grid');
const paramsGrid=grids[grids.length-1];
if(!paramsGrid)return;
const payload=(params&&typeof params==='object'&&!Array.isArray(params))?params:{};
const exitTemplate=String(payload?.exit_template||'').trim();
const stopLossPct=Number(payload?.stop_loss_pct);
const takeProfitPct=Number(payload?.take_profit_pct);

const ensureExitTemplateField=(value='')=>{
  let el=paramsGrid.querySelector('[data-k="exit_template"]');
  if(!(el instanceof HTMLSelectElement)){
    paramsGrid.insertAdjacentHTML('beforeend', `<div class="form-group"><label>退出模板（exit_template）</label><select data-k="exit_template" data-t="string">${BACKTEST_EXIT_TEMPLATE_OPTIONS.map(name=>`<option value="${esc(name)}">${esc(BACKTEST_EXIT_TEMPLATE_LABELS[name]||name)}</option>`).join('')}</select></div>`);
    el=paramsGrid.querySelector('[data-k="exit_template"]');
  }
  if(el instanceof HTMLSelectElement){
    const resolved=BACKTEST_EXIT_TEMPLATE_OPTIONS.includes(String(value||'').trim())?String(value).trim():DEFAULT_BACKTEST_EXIT_TEMPLATE;
    el.value=resolved;
  }
};
  const ensurePctField=(key,label,value)=>{
    let el=paramsGrid.querySelector(`[data-k="${key}"]`);
    if(!(el instanceof HTMLInputElement)){
      paramsGrid.insertAdjacentHTML('beforeend', `<div class="form-group"><label>${esc(label)}</label><input data-k="${esc(key)}" data-t="number" type="number" min="0" max="1" step="0.001" value=""></div>`);
      el=paramsGrid.querySelector(`[data-k="${key}"]`);
    }
    if(el instanceof HTMLInputElement && Number.isFinite(value) && value>0 && value<1){
      el.value=String(value);
    }
  };

if(exitTemplate)ensureExitTemplateField(exitTemplate);
if(Number.isFinite(stopLossPct)&&stopLossPct>0&&stopLossPct<1)ensurePctField('stop_loss_pct','止损比例（stop_loss_pct）',stopLossPct);
if(Number.isFinite(takeProfitPct)&&takeProfitPct>0&&takeProfitPct<1)ensurePctField('take_profit_pct','止盈比例（take_profit_pct）',takeProfitPct);
}
async function applyBestOptimizeParamsToStrategyEditor(){
const opt=backtestUIState.lastOptimize;
const best=opt?.best;
const bestParams=buildBacktestRuntimeStrategyParams(best?.params||{},{
  ...(opt||{}),
  ...(best||{}),
  params:best?.params||{},
});
if(!opt||!bestParams){notify('暂无可回填的优化结果',true);return;}
const targetType=String(opt.strategy_type||opt.strategy||'').trim();
const panel=document.getElementById('strategy-edit-panel');
if(!panel){notify('未找到策略参数编辑面板',true);return;}
let activeType=String(panel.dataset?.strategyType||'').trim();
let activeName=String(panel.dataset?.strategyName||'').trim();
if(!activeType || activeType!==targetType){
  const running=(state.summary?.running||[]);
  const matched=running.find(x=>String(x?.strategy_type||'').trim()===targetType);
  if(matched?.name){
    activateTab('strategies');
    await openEditor(matched.name);
    await new Promise(r=>setTimeout(r,80));
    activeType=String(panel.dataset?.strategyType||'').trim();
    activeName=String(panel.dataset?.strategyName||'').trim();
  }
}
if(!activeType || activeType!==targetType){
  let regs=Array.isArray(state.strategies)?state.strategies:[];
  if(!regs.length){
    try{await loadStrategies(); regs=Array.isArray(state.strategies)?state.strategies:[];}catch{}
  }
  const matchedReg=regs.find(x=>String(x?.strategy_type||'').trim()===targetType) || regs.find(x=>String(x?.name||'').includes(targetType));
  if(matchedReg?.name){
    activateTab('strategies');
    await openEditor(matchedReg.name);
    await new Promise(r=>setTimeout(r,80));
    activeType=String(panel.dataset?.strategyType||'').trim();
    activeName=String(panel.dataset?.strategyName||'').trim();
  }
}
if(!activeType || activeType!==targetType){
  activateTab('strategies');
  notify(`未找到可编辑的 ${targetType} 实例。请先注册该策略后再回填`,true);
  return;
}
ensureStrategyEditorRuntimeExitFields(panel,bestParams);
let applied=0,skipped=0;
Object.entries(bestParams).forEach(([k,v])=>{
  const el=panel.querySelector(`[data-k="${CSS.escape(k)}"]`);
  if(!el){skipped++;return;}
  const t=String(el.getAttribute('data-t')||'');
  if(t==='boolean')el.value=String(Boolean(v));
  else if(t==='json')el.value=JSON.stringify(v??{},null,2);
  else el.value=(v??'');
  applied++;
  el.style.outline='1px solid rgba(32,191,120,.65)';
  setTimeout(()=>{el.style.outline='';},1200);
});
const tfEl=panel.querySelector('#edit-timeframe');
if(tfEl&&opt?.timeframe)tfEl.value=String(opt.timeframe);
notify(`已回填最佳参数到 ${activeName||targetType} 编辑面板：${applied} 项${skipped?`（跳过 ${skipped} 项）`:''}`);
activateTab('strategies');
}
function buildBacktestRegisteredName(strategyType, symbol, timeframe, suffix=''){
const base=strategyTypeShortName(strategyType).replace(/\s+/g,'').toLowerCase()||String(strategyType||'strategy').toLowerCase();
const sym=String(symbol||'BTC/USDT').split('/')[0].toLowerCase();
const tf=String(timeframe||'1h').toLowerCase();
const stamp=new Date().toISOString().replace(/[-:TZ.]/g,'').slice(8,14);
const extra=normalizeInstanceSuffixText(suffix);
return `bt_${base}_${sym}_${tf}_${stamp}_${Math.floor(Math.random()*1000).toString().padStart(3,'0')}${extra?`_${extra}`:''}`;
}
async function registerStrategyInstanceFromBacktestSpec(spec){
const strategyType=String(spec?.strategy_type||spec?.strategy||'').trim();
if(!strategyType){notify('缺少策略类型，无法注册',true);return null;}
const symbolsRaw=Array.isArray(spec?.symbols)?spec.symbols.map(v=>String(v||'').trim()).filter(Boolean):[];
const symbol=String(spec?.symbol||symbolsRaw[0]||document.getElementById('backtest-symbol')?.value||'BTC/USDT').trim()||'BTC/USDT';
const symbols=symbolsRaw.length?symbolsRaw:[symbol];
const timeframe=String(spec?.timeframe||document.getElementById('backtest-timeframe')?.value||'1h').trim()||'1h';
const params=buildBacktestRuntimeStrategyParams((spec?.params&&typeof spec.params==='object')?spec.params:{},spec);
const defaults=getBacktestRegisterOptions();
const allocation=Math.max(0,Math.min(1,Number(spec?.allocation ?? defaults.allocation)));
const autoStart=(spec?.auto_start!==undefined)?!!spec.auto_start:!!defaults.autoStart;
const nameSuffix=String(spec?.name_suffix ?? defaults.suffix ?? '');
const exchange=String(spec?.exchange||'binance').toLowerCase();
const name=String(spec?.name||'').trim()||buildBacktestRegisteredName(strategyType,symbol,timeframe,nameSuffix);
const payload={name,strategy_type:strategyType,params,symbols,timeframe,exchange,allocation};
const r=await api('/strategies/register',{method:'POST',body:JSON.stringify(payload)});
const actualName=String(r?.name||name);
const out=getBacktestExtraPanel();
if(out){
  out.insertAdjacentHTML('afterbegin', `<div class="list-item"><span>已注册新实例</span><span>${esc(actualName)}</span></div>`);
}
if(autoStart){
  try{await api(`/strategies/${encodeURIComponent(actualName)}/start`,{method:'POST'});}catch(e){notify(`实例已注册但自动启动失败: ${e.message}`,true);}
}
notify(`已注册新实例：${actualName}${autoStart?'（已启动）':''}`);
await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);
activateTab('strategies');
setTimeout(async()=>{
  try{
    await loadStrategies();
    await openEditor(actualName);
  }catch(e){
    console.warn('openEditor after register failed', e?.message||e);
  }
},180);
return actualName;
}
async function registerOptimizeBestAsNewStrategyInstance(){
try{
const opt=backtestUIState.lastOptimize;
const best=opt?.best;
if(!opt||!best){notify('暂无可注册的优化结果',true);return;}
const btn=document.getElementById('btn-register-opt-best');
const prevText=btn?btn.textContent:'';
if(btn){btn.disabled=true;btn.textContent='注册中...';}
await registerStrategyInstanceFromBacktestSpec({
  strategy_type: String(opt.strategy_type||opt.strategy||'').trim(),
  symbol: opt.symbol,
  timeframe: opt.timeframe,
  params: best.params||{},
  exit_template: best?.exit_template||opt?.exit_template||opt?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE,
  stop_loss_pct: best?.stop_loss_pct ?? opt?.stop_loss_pct ?? null,
  take_profit_pct: best?.take_profit_pct ?? opt?.take_profit_pct ?? null,
  exchange: 'binance',
});
}catch(e){
  notify(`注册优化最佳实例失败: ${e.message}`,true);
}finally{
  const btn=document.getElementById('btn-register-opt-best');
  if(btn){btn.disabled=false;btn.textContent='按最佳参数注册新实例';}
}
}
async function registerOptimizeTrialByRank(rankIndex,btn=null){
const opt=backtestUIState?.lastOptimize||{};
const top=Array.isArray(opt?.top)?opt.top:[];
const row=top[Number(rankIndex)||0];
if(!row){notify('未找到该参数组合',true);return null;}
const prevText=btn?String(btn.textContent||'注册'):'';
if(btn){btn.disabled=true;btn.textContent='注册中...';}
try{
return await registerStrategyInstanceFromBacktestSpec({
  strategy_type: String(opt.strategy_type||opt.strategy||'').trim(),
  symbol: opt.symbol||document.getElementById('backtest-symbol')?.value||'BTC/USDT',
  timeframe: opt.timeframe||document.getElementById('backtest-timeframe')?.value||'1h',
  params: (row.params&&typeof row.params==='object')?row.params:{},
  exit_template: row?.exit_template||opt?.exit_template||opt?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE,
  stop_loss_pct: row?.stop_loss_pct ?? opt?.stop_loss_pct ?? null,
  take_profit_pct: row?.take_profit_pct ?? opt?.take_profit_pct ?? null,
  exchange: String(opt.exchange||'binance').toLowerCase(),
});
}catch(e){notify(`注册参数组合失败: ${e.message}`,true);}
finally{
  if(btn){btn.disabled=false;btn.textContent=prevText||'注册';}
}
return null;
}
async function registerCompareStrategyByRank(rankIndex){
const ranked=Array.isArray(backtestUIState?.lastCompare?.ranked)?backtestUIState.lastCompare.ranked:[];
const row=ranked[Number(rankIndex)||0];
if(!row){notify('未找到该排名策略结果',true);return null;}
if(row?.register_spec&&typeof row.register_spec==='object'){
  try{
    return await registerStrategyInstanceFromBacktestSpec({
      ...row.register_spec,
      exit_template: row?.exit_template||backtestUIState?.lastCompare?.exit_template||backtestUIState?.lastCompare?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE,
      stop_loss_pct: row?.stop_loss_pct ?? backtestUIState?.lastCompare?.stop_loss_pct ?? null,
      take_profit_pct: row?.take_profit_pct ?? backtestUIState?.lastCompare?.take_profit_pct ?? null,
    });
  }catch(e){notify(`注册模型策略失败: ${e.message}`,true);}
  return null;
}
const params=(row.optimization_applied&&row.optimized_params)?row.optimized_params:{};
try{
return await registerStrategyInstanceFromBacktestSpec({
  strategy_type: row.strategy,
  symbol: backtestUIState?.lastCompare?.symbol||document.getElementById('backtest-symbol')?.value||'BTC/USDT',
  timeframe: backtestUIState?.lastCompare?.timeframe||document.getElementById('backtest-timeframe')?.value||'1h',
  params,
  exit_template: row?.exit_template||backtestUIState?.lastCompare?.exit_template||backtestUIState?.lastCompare?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE,
  stop_loss_pct: row?.stop_loss_pct ?? backtestUIState?.lastCompare?.stop_loss_pct ?? null,
  take_profit_pct: row?.take_profit_pct ?? backtestUIState?.lastCompare?.take_profit_pct ?? null,
  exchange: 'binance',
});
}catch(e){notify(`注册对比策略失败: ${e.message}`,true);}
return null;
}
async function registerTopCompareStrategies(n=3){
const ranked=Array.isArray(backtestUIState?.lastCompare?.ranked)?backtestUIState.lastCompare.ranked:[];
if(!ranked.length){notify('暂无对比结果',true);return;}
const count=Math.max(1,Math.min(Number(n)||3, ranked.length));
let ok=0,fail=0;
for(let i=0;i<count;i++){
  const name=await registerCompareStrategyByRank(i);
  if(name)ok++; else fail++;
}
notify(`前${count}个对比结果注册完成：成功 ${ok}，失败 ${fail}`,fail>0);
}
async function previewOptimizeTrialByRank(rankIndex){
try{
  backtestUIState.lastOptimizePreviewRank=Number(rankIndex)||0;
  document.querySelectorAll('.bt-optimize-row').forEach(row=>{
    row.classList.toggle('active-preview', Number(row.getAttribute('data-rank-index')||-1)===backtestUIState.lastOptimizePreviewRank);
    if(Number(row.getAttribute('data-rank-index')||-1)===backtestUIState.lastOptimizePreviewRank){
      row.style.background='rgba(77,163,255,.10)';
      row.style.outline='1px solid rgba(77,163,255,.25)';
    }else{
      row.style.background='';
      row.style.outline='';
    }
  });
  const opt=backtestUIState?.lastOptimize||{};
  const top=Array.isArray(opt.top)?opt.top:[];
  const row=top[Number(rankIndex)||0];
  if(!row){notify('未找到该参数组合',true);return;}
  const st=String(opt.strategy_type||opt.strategy||'').trim();
  const meta=getStrategyMeta(st);
  const familyLabel=meta.family==='ml'?'ML驱动':((meta.family==='ai_glm'||meta.family==='ai_openai')?'OpenAI/AI驱动':'传统规则');
  const symbol=String(opt.symbol||document.getElementById('backtest-symbol')?.value||'BTC/USDT');
  const tf=String(opt.timeframe||document.getElementById('backtest-timeframe')?.value||'1h');
  const capital=Number(document.getElementById('backtest-capital')?.value||opt.initial_capital||10000);
  const sdInput=backtestFormBound('backtest-start-date');
  const edInput=backtestFormBound('backtest-end-date');
  const sd=sdInput||String(opt.requested_start_date||opt.start_date||'').trim();
  const ed=edInput||String(opt.requested_end_date||opt.end_date||'').trim();
  const cr=Number(opt.commission_rate ?? 0.0004);
  const sb=Number(opt.slippage_bps ?? 2);
  const params=(row.params&&typeof row.params==='object')?row.params:{};
  let u=`/backtest/run_custom?strategy=${encodeURIComponent(st)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(tf)}&initial_capital=${encodeURIComponent(capital)}&commission_rate=${encodeURIComponent(cr)}&slippage_bps=${encodeURIComponent(sb)}&include_series=true`;
  if(sd)u+=`&start_date=${encodeURIComponent(sd)}`;
  if(ed)u+=`&end_date=${encodeURIComponent(ed)}`;
  if(Object.keys(params).length)u+=`&params_json=${encodeURIComponent(JSON.stringify(params))}`;
  u=appendBacktestProtectionParams(u);
  const previewTimeoutMs=estimateBacktestOptimizeTimeoutMs(st,Number(opt.max_trials||opt.trials||48),tf,estimateBacktestWindowDays(),params);
  notify(`正在预览参数组合 #${Number(rankIndex)+1}`);
  const r=await api(u,{method:'POST',timeoutMs:previewTimeoutMs});
  r._from_optimize_preview=true;
  r._optimize_rank=Number(rankIndex)+1;
  r._optimize_params=params;
  renderBacktest(r);
  const box=document.getElementById('backtest-results');
  if(box){
    const hint=document.createElement('div');
    hint.className='list-item';
    hint.style.marginTop='8px';
    const dataMode=String(r?.data_mode||opt?.data_mode|| (meta.aiDriven?'OHLCV only':'OHLCV'));
    const newsCount=Math.max(0,Number(r?.news_events_count ?? opt?.news_events_count ?? 0));
    const fundingText=(r?.funding_available ?? opt?.funding_available) ? 'Macro On' : 'Macro Off';
    const entrySignals=Number(r?.entry_signals ?? row?.metrics?.entry_signals ?? 0);
    const exitSignals=Number(r?.exit_signals ?? row?.metrics?.exit_signals ?? 0);
    const zeroTradeReason=String(r?.zero_trade_reason ?? row?.metrics?.zero_trade_reason ?? '').trim();
    const tradePointText=`${entrySignals+exitSignals} (${entrySignals}/${exitSignals})`;
    hint.innerHTML=`<span>参数优化预览来源</span><span>#${Number(rankIndex)+1} ${esc(st)} | ${esc(familyLabel)} | ${esc(dataMode)} | News ${newsCount} | ${esc(fundingText)} | 交易点 ${esc(tradePointText)}${zeroTradeReason?` | ${esc(zeroTradeReason)}`:''} | ${esc(Object.entries(params).map(([k,v])=>`${k}=${v}`).join(', ')||'默认参数')}</span>`;
    box.appendChild(hint);
  }
  notify(`已在上方展示参数组合 #${Number(rankIndex)+1} 的回测图`);
}catch(e){notify(`参数组合预览失败: ${e.message}`,true);}
}
async function previewCompareStrategyByRank(rankIndex){
try{
  backtestUIState.lastComparePreviewRank=Number(rankIndex)||0;
  document.querySelectorAll('.bt-compare-row').forEach(row=>{
    row.classList.toggle('active-preview', Number(row.getAttribute('data-rank-index')||-1)===backtestUIState.lastComparePreviewRank);
    if(Number(row.getAttribute('data-rank-index')||-1)===backtestUIState.lastComparePreviewRank){
      row.style.background='rgba(32,191,120,.10)';
      row.style.outline='1px solid rgba(32,191,120,.25)';
    }else{
      row.style.background='';
      row.style.outline='';
    }
  });
  const compare=backtestUIState?.lastCompare||{};
  const ranked=Array.isArray(compare.ranked)?compare.ranked:[];
  const row=ranked[Number(rankIndex)||0];
  if(!row){notify('未找到该排名策略',true);return;}
  const st=String(row.strategy||'').trim();
  const symbol=String(row?.symbol||compare.symbol||document.getElementById('backtest-symbol')?.value||'BTC/USDT');
  const tf=String(row?.timeframe||compare.timeframe||document.getElementById('backtest-timeframe')?.value||'1h');
  const capital=Number(compare.initial_capital||document.getElementById('backtest-capital')?.value||10000);
  const sd=String(row?.requested_start_date||compare.requested_start_date||compare?._compare_request_meta?.effectiveStartDate||backtestFormBound('backtest-start-date')).trim();
  const ed=String(row?.requested_end_date||compare.requested_end_date||compare?._compare_request_meta?.effectiveEndDate||backtestFormBound('backtest-end-date')).trim();
  const cr=Number(compare.commission_rate ?? 0.0004);
  const sb=Number(compare.slippage_bps ?? 2);
  const params=(row?.register_spec?.params&&typeof row.register_spec.params==='object')?row.register_spec.params:((row.optimization_applied&&row.optimized_params&&typeof row.optimized_params==='object')?row.optimized_params:null);
  const previewProtection=resolveBacktestRuntimeProtection({
    exit_template: row?.exit_template||compare?.exit_template||compare?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE,
    default_exit_template: compare?.default_exit_template||DEFAULT_BACKTEST_EXIT_TEMPLATE,
    use_stop_take: row?.use_stop_take ?? compare?.use_stop_take ?? false,
    stop_loss_pct: row?.stop_loss_pct ?? compare?.stop_loss_pct ?? null,
    take_profit_pct: row?.take_profit_pct ?? compare?.take_profit_pct ?? null,
    params: params||{},
  });
  let u=`/backtest/run_custom?strategy=${encodeURIComponent(st)}&symbol=${encodeURIComponent(symbol)}&timeframe=${encodeURIComponent(tf)}&initial_capital=${encodeURIComponent(capital)}&commission_rate=${encodeURIComponent(cr)}&slippage_bps=${encodeURIComponent(sb)}&include_series=true`;
  if(sd)u+=`&start_date=${encodeURIComponent(sd)}`;
  if(ed)u+=`&end_date=${encodeURIComponent(ed)}`;
  if(params)u+=`&params_json=${encodeURIComponent(JSON.stringify(params))}`;
  u=appendBacktestProtectionParams(u,previewProtection);
  const previewTimeoutMs=estimateBacktestOptimizeTimeoutMs(st,Number(compare.optimize_max_trials||compare?.compare_optimization?.effective_trials||48),tf,Number(compare?._compare_request_meta?.windowDays||0)||estimateBacktestWindowDays(),params||{});
  notify(`正在预览: ${backtestCompareEntryTitle(row)}`);
  const r=await api(u,{method:'POST',timeoutMs:previewTimeoutMs});
  r._from_compare_preview=true;
  r._compare_rank=Number(rankIndex)+1;
  r._compare_optimized=!!params;
  if(row?.model_id){
    r.model_id=String(row.model_id||'').trim();
    r.display_name=backtestCompareEntryTitle(row);
    r.model_label=String(row.model_label||'').trim();
    if(Number.isFinite(Number(params?.threshold)))r.threshold=Number(params.threshold);
    if(Array.isArray(params?.feature_columns))r.feature_columns=params.feature_columns;
  }
  renderBacktest(r);
  const box=document.getElementById('backtest-results');
  if(box){
    const hint=document.createElement('div');
    hint.className='list-item';
    hint.style.marginTop='8px';
    hint.innerHTML=`<span>对比预览来源</span><span>#${Number(rankIndex)+1} ${esc(backtestCompareEntryTitle(row))} ${params?'（已带模型/参数）':'（默认参数）'}</span>`;
    box.appendChild(hint);
  }
  notify(`已在上方展示 #${Number(rankIndex)+1} ${backtestCompareEntryTitle(row)} 的区间回测结果`);
}catch(e){notify(`预览回测失败: ${e.message}`,true);}
}
function buildNotifyRulePayload(){const name=(document.getElementById('notify-rule-name')?.value||'自定义规则').trim(),rule_type=(document.getElementById('notify-rule-type')?.value||'price_above').trim(),symbol=(document.getElementById('notify-rule-symbol')?.value||'BTC/USDT').trim(),thresholdRaw=document.getElementById('notify-rule-threshold')?.value||'0',threshold=Number(thresholdRaw||0);let params={channels:['feishu']};if(rule_type==='price_above'||rule_type==='price_below'){params={...params,symbol,threshold};}if(rule_type==='daily_pnl_below_pct'){params={...params,threshold_pct:threshold||-2};}if(rule_type==='position_count_above'){params={...params,threshold:Math.max(1,parseInt(String(threshold||1),10))};}if(rule_type==='exchange_disconnected'){params={...params,exchanges:symbol.split(',').map(x=>x.trim().toLowerCase()).filter(Boolean)};}if(rule_type==='stale_strategy_count_above'||rule_type==='running_strategy_count_below'){params={...params,threshold:Math.max(1,parseInt(String(threshold||1),10))};}if(rule_type==='strategy_not_running'){params={...params,strategies:symbol.split(',').map(x=>x.trim()).filter(Boolean)};}return{name,rule_type,params,enabled:true,cooldown_seconds:300};}
function renderNotifyRules(rules){
  const box=document.getElementById('notify-rules-list');
  if(!box)return;
  if(!rules?.length){box.innerHTML='<div class="list-item">暂无规则</div>';return;}
  box.innerHTML=rules.map(r=>`<div class="list-item notify-rule">
    <strong>${esc(r.name)}</strong>
    <small>${esc(r.rule_type)}</small>
    <div class="inline-actions">
      <span class="${r.enabled?'positive':'u-hint'}">${r.enabled?'已启用':'已停用'}</span>
      <button class="btn btn-sm" onclick="editNotifyRule(${jsArg(r.id)})">编辑</button>
      <button class="btn btn-sm" onclick="toggleNotifyRule(${jsArg(r.id)})">${r.enabled?'停用':'启用'}</button>
      <button class="btn btn-sm notify-delete" onclick="deleteNotifyRule(${jsArg(r.id)})">删除</button>
    </div>
  </div>`).join('');
}
async function loadNotificationCenter(){return runRequestSingleFlight('notificationCenter',async()=>{const out=document.getElementById('notify-output');if(!out)return;try{const [ch,rules,events]=await Promise.all([api('/notifications/channels'),api('/notifications/rules'),api('/notifications/events?limit=20')]);const list=rules.rules||[];state.notifyRules=Object.fromEntries(list.map(x=>[x.id,x]));renderNotifyRules(list);out.textContent=JSON.stringify({channels:ch.channels||{},rules:list.slice(-20),recent_events:(events.events||[]).slice(-20)},null,2);}catch(e){out.textContent=`加载通知中心失败: ${e.message}`;}});}
async function sendTestNotification(channel){const msg=(document.getElementById('notify-test-msg')?.value||'系统测试通知').trim();const out=document.getElementById('notify-output');try{const r=await api('/notifications/test',{method:'POST',body:JSON.stringify({title:'交易系统测试通知',message:msg,channels:[channel]})});if(out)out.textContent=JSON.stringify(r,null,2);notify(`${channel} 测试通知已发送`);await loadNotificationCenter();}catch(e){if(out)out.textContent=`测试通知失败: ${e.message}`;notify(`测试通知失败: ${e.message}`,true);}}
async function createNotifyRule(){const out=document.getElementById('notify-output');try{const payload=buildNotifyRulePayload();const r=await api('/notifications/rules',{method:'POST',body:JSON.stringify(payload)});if(out)out.textContent=JSON.stringify(r,null,2);notify('通知规则创建成功');await loadNotificationCenter();}catch(e){if(out)out.textContent=`创建规则失败: ${e.message}`;notify(`创建规则失败: ${e.message}`,true);}}
async function runNotifyRules(){const out=document.getElementById('notify-output');try{const r=await api('/notifications/evaluate',{method:'POST',body:JSON.stringify({exchange:'gate',symbols:['BTC/USDT','ETH/USDT','SOL/USDT']})});if(out)out.textContent=JSON.stringify(r,null,2);notify(`规则评估完成，触发 ${r?.result?.triggered_count||0} 条`);await Promise.all([loadNotificationCenter(),loadAuditLogs()]);}catch(e){if(out)out.textContent=`规则评估失败: ${e.message}`;notify(`规则评估失败: ${e.message}`,true);}}
async function editNotifyRule(id){const rule=state.notifyRules[id];if(!rule){notify('规则不存在',true);return;}const out=document.getElementById('notify-output');try{const name=prompt('规则名称',rule.name);if(name===null)return;const updates={name:name.trim()||rule.name};const rt=rule.rule_type,p=rule.params||{};if(rt==='price_above'||rt==='price_below'){const symbol=prompt('交易对',String(p.symbol||'BTC/USDT'));if(symbol===null)return;const threshold=prompt('阈值',String(p.threshold??0));if(threshold===null)return;updates.params={...p,symbol:symbol.trim()||'BTC/USDT',threshold:Number(threshold||0)};}if(rt==='daily_pnl_below_pct'){const v=prompt('阈值(%)',String(p.threshold_pct??-2));if(v===null)return;updates.params={...p,threshold_pct:Number(v||-2)};}if(rt==='position_count_above'){const v=prompt('持仓阈值',String(p.threshold??1));if(v===null)return;updates.params={...p,threshold:Math.max(1,parseInt(v,10)||1)};}if(rt==='exchange_disconnected'){const v=prompt('交易所列表(逗号分隔)',(p.exchanges||[]).join(','));if(v===null)return;updates.params={...p,exchanges:v.split(',').map(x=>x.trim().toLowerCase()).filter(Boolean)};}if(rt==='stale_strategy_count_above'||rt==='running_strategy_count_below'){const v=prompt('阈值',String(p.threshold??1));if(v===null)return;updates.params={...p,threshold:Math.max(1,parseInt(v,10)||1)};}if(rt==='strategy_not_running'){const v=prompt('策略名称列表(逗号分隔)',(p.strategies||[]).join(','));if(v===null)return;updates.params={...p,strategies:v.split(',').map(x=>x.trim()).filter(Boolean)};}const r=await api(`/notifications/rules/${encodeURIComponent(id)}`,{method:'PUT',body:JSON.stringify(updates)});if(out)out.textContent=JSON.stringify(r,null,2);notify('规则已更新');await loadNotificationCenter();}catch(e){if(out)out.textContent=`更新规则失败: ${e.message}`;notify(`更新规则失败: ${e.message}`,true);}}
async function toggleNotifyRule(id){const rule=state.notifyRules[id];if(!rule){notify('规则不存在',true);return;}const out=document.getElementById('notify-output');try{const r=await api(`/notifications/rules/${encodeURIComponent(id)}`,{method:'PUT',body:JSON.stringify({enabled:!rule.enabled})});if(out)out.textContent=JSON.stringify(r,null,2);notify(`规则已${rule.enabled?'停用':'启用'}`);await loadNotificationCenter();}catch(e){if(out)out.textContent=`切换规则失败: ${e.message}`;notify(`切换规则失败: ${e.message}`,true);}}
async function deleteNotifyRule(id){if(!confirm('确认删除该规则吗？'))return;const out=document.getElementById('notify-output');try{const r=await api(`/notifications/rules/${encodeURIComponent(id)}`,{method:'DELETE'});if(out)out.textContent=JSON.stringify(r,null,2);notify('规则已删除');await loadNotificationCenter();}catch(e){if(out)out.textContent=`删除规则失败: ${e.message}`;notify(`删除规则失败: ${e.message}`,true);}}
function bindNotificationCenter(){const f=document.getElementById('btn-test-feishu'),b1=document.getElementById('btn-test-telegram'),b2=document.getElementById('btn-test-email'),b3=document.getElementById('btn-create-rule'),b4=document.getElementById('btn-run-rules'),b5=document.getElementById('btn-refresh-heatmap');if(f)f.onclick=()=>sendTestNotification('feishu');if(b1)b1.onclick=()=>sendTestNotification('telegram');if(b2)b2.onclick=()=>sendTestNotification('email');if(b3)b3.onclick=createNotifyRule;if(b4)b4.onclick=runNotifyRules;if(b5)b5.onclick=loadPnlHeatmap;}

function renderAuditLogs(logs){
  const box=document.getElementById('audit-log-list');
  if(!box)return;
  if(!logs?.length){box.innerHTML='<div class="list-item">暂无审计日志</div>';return;}
  box.innerHTML=logs.slice(0,100).map(i=>`<div class="list-item audit-entry">
    <time>${esc(String(i.timestamp||'').replace('T',' ').slice(0,19))}</time>
    <strong>${esc(i.module)}/${esc(i.action)}</strong><span>${esc(i.status)}</span>
    <span>${esc((i.message||'-').substring(0,72))}</span>
  </div>`).join('');
}
async function loadAuditLogs(){return runRequestSingleFlight('auditLogs',async()=>{try{const d=await api('/trading/audit?hours=168&limit=100',{timeoutMs:12000});renderAuditLogs(d.logs||[]);}catch(e){const box=document.getElementById('audit-log-list');if(box)box.innerHTML=`<div class="list-item">审计日志加载失败: ${esc(e.message)}</div>`;}});}
function bindAudit(){const b=document.getElementById('btn-refresh-audit');if(b)b.onclick=loadAuditLogs;}

let wsClient=null,wsRetryTimer=null,softRefreshTimer=null,replaySessionId='',lastTickRenderAt=0;
let aiResearchRefreshPromise=null;
function refreshAiResearchModules(){
const ai=window.AI||{};
const modules=ai.modules||{};
const activeTab=getActiveTabName();
if(activeTab==='ai-research'&&typeof ai.refreshResearchDesk==='function'&&!aiResearchRefreshPromise){
  const task=Promise.resolve(ai.refreshResearchDesk())
    .catch(err=>console.warn('refreshAiResearchModules failed:',err?.message||err))
    .finally(()=>{if(aiResearchRefreshPromise===task)aiResearchRefreshPromise=null;});
  aiResearchRefreshPromise=task;
}
if(activeTab==='ai-research')refreshResearchTrackersIfStale().catch(()=>{});
if(activeTab==='ai-agent'){try{modules.agent?.refresh?.({includeDetails:true});}catch{}}
try{modules.runtime?.render?.();}catch{}
return aiResearchRefreshPromise||Promise.resolve();
}
function clearAccountPanels(){
  PositionMarks.clear();
  state.accountDisplay=null;state.positionSnapshot=null;state.positionStructure=null;state.positions=[];
  setMetric(document.getElementById('position-funding-total'),'');
  setMetric(document.getElementById('pnl-label'),'持仓浮盈亏');
  for(const id of ['active-account-value','total-pnl','open-positions','positions-total-value'])setMetric(document.getElementById(id),'—');
  for(const id of ['positions-age','pnl-source','balance-age'])setMetric(document.getElementById(id),'');
  const t=document.getElementById('positions-tbody');
  if(t)t.innerHTML='<tr><td colspan="8">正在切换账户…</td></tr>';
}
function refreshAccountPanels(){
  const tab=getActiveTabName();
  if(document.hidden||!['dashboard','trading'].includes(tab))return;
  const group=sharedPollGroupForTab(tab);
  if(group&&!canRunSharedPolling(group))return;
  return Promise.allSettled([loadSummary({balancesOnly:true}),loadPositions({preview:true})]);
}
function softRefresh(delay=250){
// A continuous burst must not defer the refresh indefinitely.
if(softRefreshTimer)return;
softRefreshTimer=setTimeout(()=>{
  softRefreshTimer=null;
  if(document.hidden)return;
  const tab=getActiveTabName();
  const group=sharedPollGroupForTab(tab);
  if(group&&!canRunSharedPolling(group))return;
  if(tab==='dashboard')Promise.allSettled([loadSummary(),loadPositions(),loadOrders(),loadOpenOrders(),loadRisk()]);
  else if(tab==='trading')Promise.allSettled([loadSummary(),loadPositions(),loadOrders(),loadOpenOrders(),loadConditionalOrders(),loadAccounts(),loadModeInfo(),loadRisk(),loadLiveTradeReview({showLoading:false,minIntervalMs:15000})]);
  else if(tab==='strategies')refreshStrategiesCore({event:true});
  else if(tab==='ai-research')refreshAiResearchModules();
  else if(tab==='ai-agent')refreshAiResearchModules();
},delay);
}
function setWsBadge(connected){if(!connected&&state.wsConnected){PositionMarks.clear();scheduleMarks();}state.wsConnected=!!connected;const st=document.getElementById('system-status');if(st&&state._systemStatusLast?.status==='running'&&!state._systemStatusFailCount)st.textContent=connected?'运行中 · WS':'运行中 · 轮询';}
function applyMarketTick(payload){try{const ex=marketDataState.exchange||document.getElementById('data-exchange')?.value,sym=marketDataState.symbol||document.getElementById('data-symbol')?.value,tf=marketDataState.timeframe||document.getElementById('data-timeframe')?.value||'1m';if(!ex||!sym||!marketDataState.bars?.length)return;const t=payload?.[ex]?.[sym];if(!t)return;const px=Number(t.last||0);if(px<=0)return;const tfSec=timeframeSeconds(tf);const nowMs=Date.now();const bucketMs=Math.floor(nowMs/(tfSec*1000))*(tfSec*1000);const bars=marketDataState.bars;const last=bars[bars.length-1];const lastMs=klineToMs(last?.timestamp);if(!Number.isFinite(lastMs))return;const lastBucket=Math.floor(lastMs/(tfSec*1000))*(tfSec*1000);if(lastBucket===bucketMs){last.high=Math.max(Number(last.high||px),px);last.low=Math.min(Number(last.low||px),px);if(!Number.isFinite(last.low))last.low=px;if(!Number.isFinite(last.high))last.high=px;last.close=px;}else if(bucketMs>lastBucket){if(isSubMinuteTf(tf)){return;}const openPx=Number(last.close||px);bars.push({timestamp:klineUtcIso(bucketMs),open:openPx,high:Math.max(openPx,px),low:Math.min(openPx,px),close:px,volume:0});marketDataState.bars=cropBars(mergeBars([],bars));}const renderThrottle=isSubMinuteTf(tf)?900:450;const now=Date.now();if(isDataTabActive()&&now-lastTickRenderAt>=renderThrottle){lastTickRenderAt=now;renderKlineChart(true);}}catch(e){console.error(e);}}
// WS reconnect uses exponential backoff (2s→30s) so we don't hammer the
// server when it's already overloaded. Reset on successful open.
const WS_RECONNECT_BASE_MS=2000;
const WS_RECONNECT_MAX_MS=30000;
// Client-side heartbeat: send ping every 25s, expect a pong within 10s.
// Without this, a dead intermediate proxy can keep the socket "open" while
// no events flow, leaving the UI permanently stale.
const WS_HEARTBEAT_INTERVAL_MS=25000;
const WS_HEARTBEAT_TIMEOUT_MS=10000;
let wsReconnectAttempt=0;
let wsHeartbeatTimer=0;
let wsHeartbeatDeadlineTimer=0;
let wsLastPongAt=0;
function _ws_clearHeartbeat(){
if(wsHeartbeatTimer){clearTimeout(wsHeartbeatTimer);wsHeartbeatTimer=0;}
if(wsHeartbeatDeadlineTimer){clearTimeout(wsHeartbeatDeadlineTimer);wsHeartbeatDeadlineTimer=0;}
}
function _ws_scheduleHeartbeat(socket){
_ws_clearHeartbeat();
if(!socket||socket.readyState!==WebSocket.OPEN)return;
wsHeartbeatTimer=setTimeout(()=>{
  try{
    if(!socket||socket.readyState!==WebSocket.OPEN)return;
    socket.send('ping');
    // Arm a deadline: if no pong within window, force-close so onclose
    // triggers a reconnect with backoff. Without this, a half-open TCP
    // can stay alive for minutes.
    wsHeartbeatDeadlineTimer=setTimeout(()=>{
      try{console.warn('[ws] heartbeat timeout, closing socket');}catch{}
      try{socket.close();}catch{}
    },WS_HEARTBEAT_TIMEOUT_MS);
  }catch{}
},WS_HEARTBEAT_INTERVAL_MS);
}
function closeWebSocketClient(){
if(wsRetryTimer){clearTimeout(wsRetryTimer);wsRetryTimer=null;}
_ws_clearHeartbeat();
if(!wsClient){setWsBadge(false);return;}
try{
  wsClient.onopen=null;
  wsClient.onmessage=null;
  wsClient.onclose=null;
  wsClient.onerror=null;
  wsClient.close();
}catch{}
wsClient=null;
setWsBadge(false);
}
function initWebSocket(){
try{
if(document.hidden){closeWebSocketClient();return;}
if(wsClient&&(wsClient.readyState===WebSocket.OPEN||wsClient.readyState===WebSocket.CONNECTING))return;
if(wsClient)closeWebSocketClient();
const proto=location.protocol==='https:'?'wss':'ws';
const socket=new WebSocket(`${proto}://${location.host}/ws`);
wsClient=socket;
socket.onopen=()=>{
  if(wsClient===socket){
    setWsBadge(true);
    wsReconnectAttempt=0;  // healthy connect → reset backoff
    wsLastPongAt=Date.now();
    _ws_scheduleHeartbeat(socket);
    if(state.wsWasOpen&&state.bootCompleted){
      if(getActiveTabName()==='strategies'){
        if(Date.now()-(strategyBoard.received||0)>3000)refreshStrategiesCore();
      }else refreshAccountPanels();
    }
    state.wsWasOpen=true;
  }
};
socket.onmessage=e=>{try{
  const m=JSON.parse(e.data||'{}');
  const ev=m.event||'';
  // CRITICAL: only refresh on events that actually change data.
  // runtime_snapshot fires every 2s as a heartbeat — refreshing on it
  // caused a 9-call burst every 2s on the trading tab (~330 req/min).
  // strategy_signal is informational only; it goes into the realtime feed
  // but does not change tables — no refresh needed.
  if(['order_event','position_event','execution_event','mode_changed'].includes(ev)){
    // Bigger debounce on trading tab — collapses bursts (e.g. cancel-all)
    // into a single refresh cycle rather than firing 9 calls per event.
    softRefresh(getActiveTabName()==='trading'?500:120);
  }
  if(ev==='pong'){
    wsLastPongAt=Date.now();
    if(wsHeartbeatDeadlineTimer){clearTimeout(wsHeartbeatDeadlineTimer);wsHeartbeatDeadlineTimer=0;}
    _ws_scheduleHeartbeat(socket);
  }
  if(ev==='hello'){
    // Server hello arrives once per (re)connect. It's not a data-change
    // event — do not trigger refresh. Tab data is already loaded from
    // initial GET calls or will load on tab activation.
  }
  if(ev==='mode_changed'){
    clearAccountPanels();
    strategyBoard.runtime=null;strategyBoard.runtimeSignature=null;strategyBoard.received=0;strategyBoard.summaryAt=0;
    strategyBoard.signalAt=0;
    const signal=document.getElementById('strategy-last-signal');if(signal)signal.hidden=true;
    liveMirrorUI.book={};liveMirrorUI.records={};liveMirrorUI.recordRequests={};
    strategyBoard.request++;strategyBoard.pending=null;
    strategyBoard.summaryRequest=null;strategyBoard.summaryPending=null;
    summaryFetchState.strategySummaryTask=null;
    summaryFetchState.strategySummaryTaskLastResult=null;
    strategyBoard.selected=null;
    liveMirrorUI.rows=[];
    state.summary={running:[],recent_signals:[],runtime:{}};
    refreshStrategyBoard();renderStrategyDetail(null);
    closeStrategyMonitor();
    scheduleMarks();
    loadSystemStatus();notify(`交易模式已切换: ${m?.payload?.mode||'-'}`);}
  if(ev==='order_event'){const o=m?.payload?.order||{};notify(`订单更新: ${o.symbol||''} ${mapOrderStatus(o.status||'')}`);}
  if(ev==='runtime_snapshot')updateEngineRuntime(m?.payload?.strategy_summary);
  if(ev==='strategy_signal'){pushRealtimeSignal(m?.payload||{});}
  if(ev==='position_marks'&&PositionMarks.ingest(m.payload,'mark'))scheduleMarks();
  if(ev==='market_tick'){
    const paper=getActiveTabName()==='strategies'
      ?_monitorSnapshot?.data.runtime_mode==='paper'||strategyBoard.rows.some(r=>r.mode==='paper'&&r.open>0)
      :state.positionSnapshot?.mode==='paper';
    if(paper&&PositionMarks.ingest(m.payload,'last'))scheduleMarks();
    applyMarketTick(m?.payload||{});
  }
}catch{}};
socket.onclose=()=>{
  if(wsClient===socket)wsClient=null;
  setWsBadge(false);
  _ws_clearHeartbeat();
  if(document.hidden)return;
  // Exponential backoff: 2s, 4s, 8s, 16s, 30s (cap).
  const delay=Math.min(WS_RECONNECT_MAX_MS,WS_RECONNECT_BASE_MS*Math.pow(2,wsReconnectAttempt));
  wsReconnectAttempt=Math.min(wsReconnectAttempt+1,5);
  if(wsRetryTimer)clearTimeout(wsRetryTimer);
  wsRetryTimer=setTimeout(()=>initWebSocket(),delay);
};
socket.onerror=()=>{setWsBadge(false);};
}catch{setWsBadge(false);}
}

async function loadConditionalOrders(){return runRequestSingleFlight('conditionalOrders',async()=>{try{
const d=await api('/trading/orders/conditional',{timeoutMs:TRADING_OPEN_ORDERS_TIMEOUT_MS});
const t=document.getElementById('conditional-orders-tbody');if(!t)return;
const rows=d.orders||[];
const fb=d.cache_fallback||{};
const note=fb.used?`<div class="order-reject-reason">使用缓存 ${Number(fb.age_sec||0).toFixed(1)}s：${esc(fb.reason||'交易所暂不可用')}</div>`:(fb.reason?`<div class="order-reject-reason">交易所条件单同步异常：${esc(fb.reason)}</div>`:'');
if(!rows.length){t.innerHTML=`<tr><td colspan="7">暂无条件单${note}</td></tr>`;return;}
t.innerHTML=rows.map(o=>{
const isExchange=String(o.source||'').toLowerCase()==='exchange';
const oid=String(o.exchange_order_id||o.conditional_id||'');
const cid=String(o.conditional_id||'');
const sym=String(o.symbol||'');
const ex=String(o.exchange||'binance');
const action=isExchange?`<button class="btn btn-danger btn-sm" onclick="cancelOrder(${jsArg(oid)},${jsArg(sym)},${jsArg(ex)})">撤销</button>`:`<button class="btn btn-danger btn-sm" onclick="cancelConditional(${jsArg(cid)})">取消</button>`;
return `<tr><td>${esc(cid)}</td><td>${esc(ex)} ${esc(sym)}</td><td>${mapSide(o.side)}</td><td>${MarketDisplay.priceMarkup(o.trigger_price)}</td><td>${Number(o.amount||0)}</td><td>${esc(o.account_id||'main')}</td><td>${action}</td></tr>`;
}).join('')+(note?`<tr><td colspan="7">${note}</td></tr>`:'');
}catch(e){console.error(e);const t=document.getElementById('conditional-orders-tbody');if(t)t.innerHTML=`<tr><td colspan="7">条件单加载失败：${esc(e.message||'未知错误')}</td></tr>`;}});}
async function cancelConditional(id){try{await api(`/trading/orders/conditional/${encodeURIComponent(id)}`,{method:'DELETE'});notify('条件单已取消');await loadConditionalOrders();}catch(e){notify(`取消条件单失败: ${e.message}`,true);}}

async function loadAccounts(){return runRequestSingleFlight('accounts',async()=>{try{const d=await api('/trading/accounts/summary');const out=document.getElementById('accounts-output');if(out)out.textContent=JSON.stringify(d,null,2);}catch(e){const out=document.getElementById('accounts-output');if(out)out.textContent=`账户加载失败: ${e.message}`;}});}
async function createAccount(){try{const payload={account_id:document.getElementById('account-id').value.trim(),name:document.getElementById('account-name').value.trim(),exchange:document.getElementById('account-exchange').value,mode:document.getElementById('account-mode').value,parent_account_id:null,enabled:true,metadata:{}};const r=await api('/trading/accounts',{method:'POST',body:JSON.stringify(payload)});notify(`账户 ${r?.account?.account_id||payload.account_id} 已创建`);await loadAccounts();}catch(e){notify(`创建账户失败: ${e.message}`,true);}}

// The live mirrors follow this card's switch: show which are live, which stayed dry run and why.
function renderModeMirrors(lm,subAccounts=[]){
const el=document.getElementById('mode-mirrors');if(!el)return;
const drawer=document.getElementById('mirror-disclosure'),summary=document.getElementById('mirror-summary');
const available=Array.isArray(lm?.mirrors);
drawer.hidden=!available&&!lm?.error;
if(!available){
  summary.textContent='读取失败';
  summary.classList.add('needs-attention');
  el.textContent=lm?.error||'';
  return;
}
const blocked=lm.mirrors.filter(m=>m.blocked).length;
const draining=lm.mirrors.filter(m=>m.draining==='live').length;
summary.textContent=[`${Number(lm.live_count||0)} / ${lm.mirrors.length} 实盘`,blocked?`${blocked} 待核验`:'',draining?`${draining} 平仓中`:''].filter(Boolean).join(' · ');
summary.classList.toggle('needs-attention',Boolean(blocked||draining));
const blockedText={live_not_confirmed:'等待确认切换实盘',live_key_not_verified:'账户密钥已变更，等待重新核验',keys_missing:'缺密钥',account_not_configured:'未配置账户'};
const renderMirror=(m,showAccount=false)=>{
  const live=m.mode==='live'&&m.authorized!==false&&!m.blocked;
  const modeLabel=live?'实盘':m.blocked||m.mode==='live'?'等待实盘':m.mode==='demo'?'模拟交易':'空跑';
  const notes=[];
  if(m.account_equity_pct!=null)notes.push(`子账户权益 × ${m.account_equity_pct}%`);
  if(m.pending_account_equity_pct!=null)notes.push(`待确认 · 子账户权益 × ${m.pending_account_equity_pct}%`);
  if(m.draining==='live')notes.push('实盘持仓平仓中');
  if(m.blocked)notes.push(blockedText[m.blocked]||m.blocked);
  if(!live&&m.last_reason)notes.push(m.last_reason);
  const account=showAccount?` · ${esc(m.account||'无账户')}`:'';
  return `<div class="list-item"><span>${esc(m.name)}<span class="u-hint">${account} · ${esc(m.capital_usdt??'—')} USDT</span>${notes.length?`<br><span class="u-hint">${esc(notes.join('；'))}</span>`:''}</span><span class="${live?'status-badge warning':'u-hint'}">${modeLabel}</span></div>`;
};
const grouped=new Map(subAccounts.map(account=>[account.key,[]]));
const ungrouped=[];
for(const mirror of lm.mirrors){
  (grouped.get(mirror.account)||ungrouped).push(mirror);
}
const groups=subAccounts.map(account=>{
  const strategies=grouped.get(account.key);
  const equity=Number.isFinite(account.total_usd)
    ? `${account.total_usd.toLocaleString('zh-CN',{minimumFractionDigits:2,maximumFractionDigits:2})} USD${account.stale?' · 缓存':''}`
    : '暂不可用';
  return `<div class="mode-sub-account">
    <div class="list-item mode-sub-account-header">
      <div><strong>${esc(account.name)}</strong><br><span class="u-hint">${esc(account.email||'邮箱未配置')}</span></div>
      <div><span class="u-hint">合约权益</span><br><strong>${equity}</strong></div>
    </div>
    ${strategies.length?strategies.map(mirror=>renderMirror(mirror)).join(''):'<div class="list-item u-hint">暂无启用的策略</div>'}
  </div>`;
}).join('');
el.innerHTML=`${groups}${ungrouped.map(mirror=>renderMirror(mirror,true)).join('')}`||'<div class="list-item u-hint">暂无实盘镜像</div>';
}
async function loadModeInfo(){return runRequestSingleFlight('modeInfo',async()=>{try{const {sub_accounts:subAccounts,...d}=await api('/trading/mode');const cur=document.getElementById('mode-current-text'),pend=document.getElementById('mode-pending-text');if(cur)cur.textContent=modeLabel(d.mode);if(pend)pend.textContent=(d.pending_switches||[]).length?`待确认切换至${modeLabel(d.pending_switches[0].target_mode)}`:'无待确认请求';renderModeMirrors(d.live_mirrors,subAccounts);const out=document.getElementById('mode-output');if(out)out.textContent=JSON.stringify(d,null,2);}catch(e){const out=document.getElementById('mode-output');if(out)out.textContent=`加载模式失败: ${e.message}`;}});}
async function requestModeSwitch(){try{const payload={target_mode:document.getElementById('mode-target').value,reason:document.getElementById('mode-reason').value||''};const r=await api('/trading/mode/request',{method:'POST',body:JSON.stringify(payload)});state.modeToken=r.token||'';const out=document.getElementById('mode-output');if(out)out.textContent=JSON.stringify(r,null,2);notify('模式切换申请已创建，请二次确认');await loadModeInfo();}catch(e){notify(`申请切换失败: ${e.message}`,true);}}
async function confirmModeSwitch(){try{if(!state.modeToken){await loadModeInfo();}if(!state.modeToken){notify('没有待确认切换令牌',true);return;}const text=prompt('请输入确认文本：CONFIRM LIVE TRADING\n切到实盘时，实盘镜像也会检查各自账户，条件通过的一起用真实资金下单；切回模拟盘时一起退出。','');if(text===null)return;notify('正在切换，并检查各实盘镜像的账户（经代理约需十几秒）…');const r=await api('/trading/mode/confirm',{method:'POST',timeoutMs:60000,body:JSON.stringify({token:state.modeToken,confirm_text:text})});const out=document.getElementById('mode-output');if(out)out.textContent=JSON.stringify(r,null,2);const lm=r.live_mirrors||{};notify(`交易模式已切换为 ${r.mode}；${lm.status==='checking'?'实盘镜像还在检查账户，结果稍后显示在本卡片':`实盘镜像 ${Number(lm.live_count||0)} 个在实盘`}`);state.modeToken='';await loadModeInfo();await loadSystemStatus();}catch(e){notify(`确认切换失败: ${e.message}`,true);}}

function bindModeControls(){const b1=document.getElementById('btn-mode-request'),b2=document.getElementById('btn-mode-confirm');if(b1)b1.onclick=requestModeSwitch;if(b2)b2.onclick=confirmModeSwitch;}
function bindAccountControls(){const b1=document.getElementById('btn-account-create'),b2=document.getElementById('btn-account-refresh'),b3=document.getElementById('btn-refresh-conditional');if(b1)b1.onclick=createAccount;if(b2)b2.onclick=loadAccounts;if(b3)b3.onclick=loadConditionalOrders;}

async function loadStrategyLibrary(){
const out=document.getElementById('strategy-library-output');
try{
const d=await api('/strategies/library',{timeoutMs:18000});
state.strategyLibraryRows=Array.isArray(d?.library)?d.library:[];
if(out)out.textContent=JSON.stringify(d,null,2);
}catch(e){
try{
const d=await api('/strategies/runtime',{timeoutMs:12000});
if(out)out.textContent=JSON.stringify({fallback:'runtime',note:'策略库接口异常，已降级展示运行面板',data:d},null,2);
}catch(e2){
if(out)out.textContent=`策略库加载失败: ${e.message||e2.message}`;
}
}
}
function bindStrategyAdvanced(){const exp=document.getElementById('btn-strategy-export-all'),imp=document.getElementById('btn-strategy-import-json'),rk=document.getElementById('btn-strategy-ranking'),lib=document.getElementById('btn-strategy-library'),out=document.getElementById('strategy-health-output');if(exp)exp.onclick=async()=>{try{const d=await api('/strategies/export');if(out)out.textContent=JSON.stringify(d,null,2);notify('策略JSON已导出到面板');}catch(e){notify(`导出失败: ${e.message}`,true);}};if(imp)imp.onclick=async()=>{try{const raw=document.getElementById('strategy-import-json').value.trim();if(!raw){notify('请先粘贴JSON',true);return;}const payload=JSON.parse(raw);const d=await api('/strategies/import',{method:'POST',body:JSON.stringify(payload)});if(out)out.textContent=JSON.stringify(d,null,2);notify('策略导入完成');await Promise.all([loadStrategies(),loadStrategySummary({force:true})]);}catch(e){notify(`导入失败: ${e.message}`,true);}};if(rk)rk.onclick=async()=>{try{const s=document.getElementById('backtest-symbol')?.value||'BTC/USDT',tf=document.getElementById('backtest-timeframe')?.value||'1h';const d=await api(`/strategies/ranking?symbol=${encodeURIComponent(s)}&timeframe=${tf}&initial_capital=10000&top_n=20`);if(out)out.textContent=JSON.stringify(d,null,2);notify('策略评分完成');}catch(e){notify(`评分失败: ${e.message}`,true);}};if(lib)lib.onclick=loadStrategyLibrary;}

function getResearchOutputEl(){return document.getElementById('research-output')||document.getElementById('analytics-output')||document.getElementById('factor-output');}
function getResearchSummaryEl(){return document.getElementById('research-quick-summary');}
function getResearchExchange(){return document.getElementById('research-exchange')?.value||document.getElementById('data-exchange')?.value||'binance';}
function getResearchSymbol(){return (document.getElementById('research-symbol')?.value||document.getElementById('data-symbol')?.value||'BTC/USDT').trim()||'BTC/USDT';}
function getResearchTimeframe(){return document.getElementById('research-timeframe')?.value||'1h';}
function getResearchLookback(){return Math.max(120,Number(document.getElementById('research-lookback')?.value||1000));}
function getResearchExcludeRetired(){return (document.getElementById('research-exclude-retired')?.checked)!==false;}
function getResearchSymbols(){const raw=getSelectValues('research-symbols');return raw.length?raw:[getResearchSymbol()];}
function resetResearchResults(){
  researchState.lastSentimentReqId=Number(researchState.lastSentimentReqId||0)+1;
  for(const key of ['lastFactorLibrary','lastFama','lastMultiAsset','lastOnchain','lastSentiment','lastAnalytics'])researchState[key]=null;
  for(const kind of Object.keys(researchState.pendingTimers||{}))clearResearchPendingTimer(kind);
  for(const id of ['factor-corr-chart','multi-asset-corr-chart','market-sentiment-chart','fama-factor-chart','onchain-overview-chart']){
    const host=document.getElementById(id);if(host){clearPlotlyHost(host);host.textContent='待分析';}
  }
  for(const id of ['research-quick-summary','analytics-overview-summary','analytics-module-grid','market-sentiment-summary','market-sentiment-grid',
    'factor-library-summary','factor-library-grid','fama-factor-summary','multi-asset-summary','onchain-overview-summary','external-info-summary',
    'discipline-summary','discipline-grid','regime-calendar-grid','rw-factor-count','research-output']){
    const host=document.getElementById(id);if(host)host.textContent='';
  }
  for(const body of document.querySelectorAll('#research tbody'))body.replaceChildren();
}
function timeframeToMinutes(tf){
const raw=String(tf||'1h').trim();
const m=raw.match(/^(\d+)([smhdwM])$/i);
if(!m)return 60;
const n=Math.max(1,Number(m[1]||1));
const unit=String(m[2]||'h').toLowerCase();
if(unit==='s')return n/60;
if(unit==='m')return n;
if(unit==='h')return n*60;
if(unit==='d')return n*1440;
if(unit==='w')return n*10080;
if(unit==='m'&&String(m[2])==='M')return n*43200;
return 60;
}
function estimateResearchWindowHours(){
  const hours=(getResearchLookback()*timeframeToMinutes(getResearchTimeframe()))/60;
  return Math.max(1,Math.min(24*180,Math.round(hours)));
}
function estimateResearchWindowDays(){
  return Math.max(1,Math.min(365,Math.ceil(estimateResearchWindowHours()/24)));
}
function symbolBaseAsset(sym){
  return String(sym||'').trim().toUpperCase().split(':')[0].split('/')[0]||'BTC';
}
function buildResearchTargetAllocations(limit=3){
  const picks=getResearchSymbols().slice(0,Math.max(1,limit)).map(symbolBaseAsset).filter(Boolean);
  if(!picks.length)return 'BTC:0.4,ETH:0.3,USDT:0.3';
  const cashWeight=0.2;
  const each=((1-cashWeight)/picks.length);
  const out=picks.map(asset=>`${asset}:${each.toFixed(2)}`);
  out.push(`USDT:${cashWeight.toFixed(2)}`);
  return out.join(',');
}
function renderResearchStatusCards(){
if(document.getElementById('rw-run-status')&&!window.workbenchState?.initialized)return;
if(window.workbenchState?.initialized&&typeof window.renderResearchStatusCards==='function'&&window.renderResearchStatusCards!==renderResearchStatusCards)return window.renderResearchStatusCards();
const configEl=document.getElementById('research-config-snapshot');
const dataEl=document.getElementById('research-data-snapshot');
const moduleEl=document.getElementById('research-module-snapshot');
const nextEl=document.getElementById('research-next-step');
if(!configEl||!dataEl||!moduleEl||!nextEl)return;
const symbols=getResearchSymbols();
const configText=`研究配置：${getResearchExchange()} / ${getResearchSymbol()} / ${getResearchTimeframe()} | 观察窗口约 ${estimateResearchWindowDays()} 天 | 多币种 ${symbols.length} 个`;
const factorData=(researchState.lastFactorLibrary&&!researchState.lastFactorLibrary.error)?researchState.lastFactorLibrary:null;
const multiData=(researchState.lastMultiAsset&&!researchState.lastMultiAsset.error)?researchState.lastMultiAsset:null;
const sentiment=researchState.lastSentiment&& !researchState.lastSentiment.error ? researchState.lastSentiment : null;
const analytics=(researchState.lastAnalytics&&!researchState.lastAnalytics.error)?researchState.lastAnalytics:null;
const onchain=(researchState.lastOnchain&&!researchState.lastOnchain.error)?researchState.lastOnchain:null;
const fama=(researchState.lastFama&&!researchState.lastFama.error)?researchState.lastFama:null;
configEl.textContent=configText;
const coverageParts=[
  factorData?`因子 ${(factorData.factors||[]).length} / 样本 ${Number(factorData.points||0)}`:'因子未加载',
  fama?`Fama ${Number(fama.points||0)} 点`:'Fama 未加载',
  multiData?`多币 ${Number(multiData.count||0)}`:'多币未加载',
  sentiment?`新闻 ${Number(sentiment.news_events||0)}`:'情绪未加载',
  onchain?`巨鲸 ${Number(onchain?.whale_activity?.count||0)}`:'链上未加载',
];
dataEl.textContent=`数据覆盖：${coverageParts.join(' | ')}`;
const moduleStates=[
  analytics?'分析总览':'分析待加载',
  factorData?'因子库':'因子待加载',
  fama?'Fama':'Fama待加载',
  multiData?'多币种':'多币待加载',
  sentiment?'情绪':'情绪待加载',
  onchain?'链上':'链上待加载',
];
moduleEl.textContent=`模块状态：${moduleStates.join(' / ')}`;
let nextAction='下一步：先运行研究总览';
if(analytics && !sentiment)nextAction='下一步：补跑市场情绪仪表盘，确认新闻/资金费率方向';
else if(analytics && !factorData)nextAction='下一步：刷新因子库，补齐横截面打分';
else if(analytics && factorData && !multiData)nextAction='下一步：运行多币种概览，确认广度与相关性';
else if(analytics && factorData && multiData && !onchain)nextAction='下一步：补跑链上概览，确认巨鲸与链上资金扰动';
else if(analytics && factorData && multiData && sentiment)nextAction='下一步：查看研究结论，选择顺势/回归方向再执行';
nextEl.textContent=nextAction;
}

function cloneJsonValue(value){
try{return JSON.parse(JSON.stringify(value??{}));}catch{return {};}
}

function symbolQuoteAsset(sym){
const text=String(sym||'').trim().toUpperCase();
if(!text)return'USDT';
const main=text.split(':')[0];
if(main.includes('/'))return main.split('/')[1]||'USDT';
return'USDT';
}

function getArbitrageSelectedStrategy(){
return String(document.getElementById('arbitrage-strategy')?.value||arbitrageState.selectedStrategy||'PairsTradingStrategy').trim()||'PairsTradingStrategy';
}

function getArbitrageExchange(){return String(document.getElementById('arbitrage-exchange')?.value||'binance').trim().toLowerCase()||'binance';}
function getArbitrageTimeframe(){return String(document.getElementById('arbitrage-timeframe')?.value||'1h').trim()||'1h';}
function getArbitragePrimarySymbol(){return String(document.getElementById('arbitrage-primary-symbol')?.value||'BTC/USDT').trim()||'BTC/USDT';}
function getArbitrageSecondarySymbol(){
const current=String(document.getElementById('arbitrage-secondary-symbol')?.value||'').trim();
if(current&&current!==getArbitragePrimarySymbol())return current;
return getArbitrageUniverse().find(sym=>sym!==getArbitragePrimarySymbol())||'ETH/USDT';
}
function getArbitrageLookback(){
const value=Number(document.getElementById('arbitrage-lookback')?.value||720);
return Math.max(20,Math.min(getArbitrageSelectedStrategy()==='PairsTradingStrategy'?2400:5000,Math.floor(value)||720));
}
function getArbitrageAllocation(){return Math.max(0,Math.min(1,Number(document.getElementById('arbitrage-allocation')?.value||DEFAULT_STRATEGY_ALLOCATION)));}
function getArbitrageSuffix(){return normalizeInstanceSuffixText(document.getElementById('arbitrage-suffix')?.value||'');}
function getArbitrageAutoStart(){return !!document.getElementById('arbitrage-auto-start')?.checked;}
function getArbitrageUniverse(){
const raw=getSelectValues('arbitrage-universe');
const out=Array.from(new Set(raw.map(v=>String(v||'').trim()).filter(Boolean)));
if(out.length)return out;
return ['BTC/USDT','ETH/USDT'];
}
function getArbitrageVenues(){
const raw=getSelectValues('arbitrage-venues').map(v=>String(v||'').trim().toLowerCase()).filter(Boolean);
return raw.length?raw:['binance','okx','gate'];
}
function getArbitrageCatalogRows(){
const map=strategyCatalogMap();
const rows=ARBITRAGE_STRATEGY_ORDER.map(name=>map[name]).filter(Boolean);
arbitrageState.catalog=rows;
return rows;
}
function getArbitrageOutputEl(){return document.getElementById('arbitrage-run-output');}
function isArbitrageOutputContextCurrent(strategyType){
const expected=String(strategyType||'').trim();
const current=String(getArbitrageSelectedStrategy()||'').trim();
return !expected||expected===current;
}
function setArbitrageOutputIfCurrent(strategyType,text){
const out=getArbitrageOutputEl();
if(!out||!isArbitrageOutputContextCurrent(strategyType))return false;
out.textContent=String(text||'');
return true;
}
function resetArbitrageOutputForTemplate(strategyType){
const selected=String(strategyType||getArbitrageSelectedStrategy()||'PairsTradingStrategy').trim()||'PairsTradingStrategy';
const primary=getArbitragePrimarySymbol();
const secondary=getArbitrageSecondarySymbol();
const pairText=selected==='PairsTradingStrategy'&&secondary&&secondary!==primary
  ? `${primary} / ${secondary}`
  : primary;
setArbitrageOutputIfCurrent(selected,`已切换到 ${strategyTypeShortName(selected)} 模板\n研究对象: ${pairText}\n周期: ${getArbitrageTimeframe()}\n下一步: 先看上方风控卡，再决定回测、加入观察或运行。`);
}
function mapArbitrageEntryState(state){
const key=String(state||'').trim();
return({
  long_spread:'可开多价差',
  short_spread:'可开空价差',
  watch:'当前仅观察',
  no_trade:'暂不追单',
  unknown:'等待评估',
}[key]||'当前仅观察');
}
function formatArbitragePercent(value,digits=2){
const num=Number(value);
return Number.isFinite(num)?`${num.toFixed(digits)}%`:'--';
}
function formatArbitrageNumber(value,digits=2){
const num=Number(value);
return Number.isFinite(num)?num.toFixed(digits):'--';
}
function formatArbitrageTimestamp(value){
const text=String(value||'').trim();
if(!text)return'--';
try{
  const dt=new Date(/^\d{4}-\d{2}-\d{2}T[\d:.]+$/.test(text)?text+'Z':text);
  if(!Number.isNaN(dt.getTime())){
    return dt.toLocaleString(TIME_LOCALE,{timeZone:TIME_ZONE,month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});
  }
}catch{}
return text;
}
function mapArbitrageToneByAction(action){
const key=String(action||'').trim();
return({
  '允许开仓':'ok',
  '加入观察':'warn',
  '先回测':'warn',
  '先补数据':'bad',
}[key]||'info');
}
function describeArbitrageBacktestMode(status,row){
const mode=String(status?.mode||'').trim();
if(mode==='spread_approx')return'近似回测';
if(mode==='factor_backtest')return'可回测';
if(mode==='realtime_only')return'仅实时验证';
return row?.backtest_supported?'可回测':'仅实时验证';
}
function buildArbitrageReadinessKey(spec={}){
return JSON.stringify({
  strategy:String(spec?.strategy_type||spec?.strategy||'').trim(),
  exchange:String(spec?.exchange||'').trim(),
  timeframe:String(spec?.timeframe||'').trim(),
  symbol:String(spec?.symbol||'').trim(),
  pair_symbol:String(spec?.params?.pair_symbol||'').trim(),
  symbols:Array.isArray(spec?.symbols)?spec.symbols.map(v=>String(v||'').trim()).filter(Boolean):[],
  venues:Array.isArray(spec?.venues)?spec.venues.map(v=>String(v||'').trim()).filter(Boolean):[],
  lookback:Number(spec?.params?.lookback_period||spec?.params?.lookback_bars||0)||0,
  initial_capital:Number(spec?.initial_capital||0)||0,
});
}
function buildArbitrageReadinessQuery(spec={}){
const params=new URLSearchParams();
params.set('strategy',String(spec?.strategy_type||spec?.strategy||'').trim()||'PairsTradingStrategy');
params.set('exchange',String(spec?.exchange||'binance').trim().toLowerCase()||'binance');
params.set('timeframe',String(spec?.timeframe||'1h').trim()||'1h');
params.set('symbol',String(spec?.symbol||'BTC/USDT').trim()||'BTC/USDT');
params.set('pair_symbol',String(spec?.params?.pair_symbol||'').trim());
params.set('symbols',(Array.isArray(spec?.symbols)?spec.symbols:[]).map(v=>String(v||'').trim()).filter(Boolean).join(','));
params.set('venues',(Array.isArray(spec?.venues)?spec.venues:[]).map(v=>String(v||'').trim()).filter(Boolean).join(','));
params.set('lookback',String(Number(spec?.params?.lookback_period||spec?.params?.lookback_bars||0)||getArbitrageLookback()));
params.set('initial_capital',String(Number(spec?.initial_capital||10000)||10000));
return params.toString();
}
function getArbitrageReadinessForSpec(spec){
const key=buildArbitrageReadinessKey(spec);
return arbitrageState.readiness&&arbitrageState.readinessKey===key?arbitrageState.readiness:null;
}
function getArbitrageBlockedReasons(readiness){
const base=Array.isArray(readiness?.gates?.blocked_reasons)?readiness.gates.blocked_reasons.filter(Boolean):[];
if(!readiness?.entry_status?.entry_ready)return base;
const entryReasons=Array.isArray(readiness?.entry_status?.reasons)?readiness.entry_status.reasons.filter(Boolean):[];
if(!entryReasons.length)return base;
const entrySet=new Set(entryReasons.map(text=>String(text||'').trim()).filter(Boolean));
return base.filter(text=>!entrySet.has(String(text||'').trim()));
}
async function fetchArbitrageReadinessForSpec(spec,{updateState=false}={}){
const query=buildArbitrageReadinessQuery(spec);
const resp=await api(`/data/research/arbitrage-readiness?${query}`,{timeoutMs:45000});
if(resp?.strategy==='PairsTradingStrategy'&&resp.data_status&&resp.data_status.stale==null){
  const timestamp=String(resp.data_status.latest_timestamp||'');
  const last=Date.parse(/(Z|[+-]\d{2}:\d{2})$/.test(timestamp)?timestamp:timestamp+'Z');
  const interval={ '1m':60,'5m':300,'15m':900,'1h':3600,'4h':14400,'1d':86400 }[spec.timeframe];
  resp.data_status.stale=!Number.isFinite(last)||!interval||Date.now()-last>3000*interval;
  if(resp.data_status.stale&&resp.recommended_action==='允许开仓')resp.recommended_action='加入观察';
}
if(updateState){
  if(JSON.stringify(spec)!==JSON.stringify(buildArbitrageStrategySpec()))throw new Error('验证参数已变化，请重新确认');
  arbitrageState.readiness=resp||null;
  arbitrageState.readinessKey=buildArbitrageReadinessKey(spec);
  arbitrageState.readinessError='';
}
return resp||null;
}
async function refreshArbitrageReadiness({force=false}={}){
const spec=arbitrageState.lastSpec||buildArbitrageStrategySpec();
const key=buildArbitrageReadinessKey(spec);
if(!force&&arbitrageState.readiness&&arbitrageState.readinessKey===key&&!arbitrageState.readinessError){
  arbitrageState.readinessLoading=false;
  renderArbitragePanel();
  return arbitrageState.readiness;
}
const seq=++arbitrageState.readinessSeq;
arbitrageState.readinessLoading=true;
arbitrageState.readinessError='';
renderArbitragePanel();
try{
  const resp=await fetchArbitrageReadinessForSpec(spec);
  if(seq!==arbitrageState.readinessSeq)return resp;
  arbitrageState.readiness=resp;
  arbitrageState.readinessKey=key;
  arbitrageState.readinessError='';
  return resp;
}catch(e){
  if(seq!==arbitrageState.readinessSeq)return null;
  arbitrageState.readiness=null;
  arbitrageState.readinessKey=key;
  arbitrageState.readinessError=String(e?.message||e||'套利风控评估失败');
  return null;
}finally{
  if(seq===arbitrageState.readinessSeq){
    arbitrageState.readinessLoading=false;
    renderArbitragePanel();
  }
}
}
function scheduleArbitrageReadinessRefresh(force=false){
arbitrageState.readinessSeq++;
arbitrageState.readinessError='';
if(arbitrageState.readinessTimer){
  clearTimeout(arbitrageState.readinessTimer);
  arbitrageState.readinessTimer=null;
}
const spec=buildArbitrageStrategySpec();
const key=buildArbitrageReadinessKey(spec);
arbitrageState.lastSpec=spec;
if(!force&&arbitrageState.readiness&&arbitrageState.readinessKey===key&&!arbitrageState.readinessError){
  arbitrageState.readinessLoading=false;
  renderArbitragePanel();
  return;
}
arbitrageState.readinessLoading=true;
renderArbitragePanel();
arbitrageState.readinessTimer=setTimeout(()=>{
  refreshArbitrageReadiness({force}).catch(err=>console.warn('refreshArbitrageReadiness failed',err?.message||err));
},force?0:180);
}
function getArbitrageCtaState(row,readiness){
if(arbitrageState.readinessLoading){
  return{
    registerText:'评估中...',
    registerDisabled:true,
    registerMode:'hold',
    registerReason:'正在评估当前风控闸门，请稍候',
    backtestText:row?.backtest_supported?'评估中...':'仅实时验证',
    backtestDisabled:true,
    backtestReason:'正在评估当前风控闸门，请稍候',
    summary:'正在评估是否应先补数据、先回测、加入观察或允许开仓。',
  };
}
if(arbitrageState.readinessError&&!readiness){
  return{
    registerText:'评估失败',
    registerDisabled:true,
    registerMode:'hold',
    registerReason:arbitrageState.readinessError,
    backtestText:'评估失败',
    backtestDisabled:true,
    backtestReason:arbitrageState.readinessError,
    summary:`风控评估失败：${arbitrageState.readinessError}`,
  };
}
const action=String(readiness?.recommended_action||'').trim();
const dataReady=!!readiness?.data_status?.ready;
const liveOnly=!!readiness?.gates?.live_only||!row?.backtest_supported;
const blockedReasons=getArbitrageBlockedReasons(readiness);
if(!readiness){
  return{
    registerText:'等待验证',
    registerDisabled:true,
    registerMode:'hold',
    registerReason:'等待评估',
    backtestText:row?.backtest_supported?'带配置进入回测':'仅实时验证',
    backtestDisabled:!row?.backtest_supported,
    backtestReason:String(row?.backtest_reason||'').trim(),
    summary:row?.backtest_supported?'建议先跑一次回测，再决定是否注册实例。':'该策略仅适合实时验证与观察。',
  };
}
if(!dataReady){
  return{
    registerText:'先补数据',
    registerDisabled:true,
    registerMode:'hold',
    registerReason:blockedReasons[0]||'当前样本不足，先补足历史数据再继续',
    backtestText:'补数据后回测',
    backtestDisabled:true,
    backtestReason:blockedReasons[0]||'当前样本不足，无法给出稳定结论',
    summary:'当前数据闸门未通过，先补足样本再讨论回测或运行。',
  };
}
if(liveOnly){
  return{
    registerText:'加入观察清单',
    registerDisabled:false,
    registerMode:'observe',
    registerReason:'',
    backtestText:'仅实时验证',
    backtestDisabled:true,
    backtestReason:String(readiness?.backtest_status?.reason||row?.backtest_reason||'').trim()||'该策略依赖实时盘口 / 链上流动性',
    summary:'该策略仅做实时风险预检，页面不直接给开仓建议。',
  };
}
if(action==='先回测'){
  return{
    registerText:'先回测后再运行',
    registerDisabled:true,
    registerMode:'hold',
    registerReason:String(readiness?.cost_status?.headline||'先回测').trim()||'先回测',
    backtestText:'先回测验证',
    backtestDisabled:false,
    backtestReason:'',
    summary:'当前成本或可信度尚未过闸门，先完成回测验证更稳妥。',
  };
}
if(action==='加入观察'||readiness.data_status?.stale){
  return{
    registerText:'加入观察清单',
    registerDisabled:false,
    registerMode:'observe',
    registerReason:'',
    backtestText:'带配置进入回测',
    backtestDisabled:false,
    backtestReason:'',
    summary:readiness.data_status?.stale?'共同 K 线过期，仅供复盘。请先更新行情。':'价差尚未触线，可继续跟踪。',
  };
}
return{
  registerText:getArbitrageAutoStart()?'注册并自动启动':'注册到策略库',
  registerDisabled:false,
  registerMode:'run',
  registerReason:'',
  backtestText:'带配置进入回测',
  backtestDisabled:false,
  backtestReason:'',
  summary:'当前配置已通过基础闸门，可以回测验证后再决定是否直接运行。',
};
}
function setArbitrageRiskCard(id,{tone='info',value='等待评估',meta=''}={}){
const el=document.getElementById(id);
if(!el)return;
el.setAttribute('data-tone',tone);
const valueEl=el.querySelector('.arbitrage-risk-value');
const metaEl=el.querySelector('.arbitrage-risk-meta');
if(valueEl)valueEl.textContent=value;
if(metaEl)metaEl.textContent=meta;
}
function renderArbitrageRiskConsole(row,spec,readiness){
const actionSummary=document.getElementById('arbitrage-action-summary');
const actionChip=document.getElementById('arbitrage-action-chip');
const diagnostics=document.getElementById('arbitrage-risk-diagnostics');
if(arbitrageState.readinessLoading){
  setArbitrageRiskCard('arbitrage-data-card',{tone:'info',value:'评估中...',meta:'正在读取当前样本覆盖与公共区间...'});
  setArbitrageRiskCard('arbitrage-backtest-card',{tone:'info',value:'评估中...',meta:'正在判断当前策略的回测形态与可信度...'});
  setArbitrageRiskCard('arbitrage-cost-card',{tone:'info',value:'评估中...',meta:'正在检查结构边际、成本拖累与异常样本...'});
  setArbitrageRiskCard('arbitrage-entry-card',{tone:'info',value:'评估中...',meta:'正在判断当前是否进入开仓区，或仅应观察...'});
  if(actionSummary)actionSummary.textContent='正在评估当前套利配置的样本覆盖、回测可信度、成本压缩与入场状态...';
  if(actionChip){
    actionChip.textContent='评估中';
    actionChip.setAttribute('data-tone','info');
  }
  if(diagnostics)diagnostics.innerHTML='<div class="list-item"><span>诊断</span><span>正在请求 arbitrage-readiness，请稍候...</span></div>';
  return;
}
if(arbitrageState.readinessError&&!readiness){
  const err=arbitrageState.readinessError;
  setArbitrageRiskCard('arbitrage-data-card',{tone:'bad',value:'评估失败',meta:err});
  setArbitrageRiskCard('arbitrage-backtest-card',{tone:'bad',value:'评估失败',meta:'当前无法确认该策略是可回测还是仅实时验证'});
  setArbitrageRiskCard('arbitrage-cost-card',{tone:'bad',value:'评估失败',meta:'请先修复接口或参数错误，再继续判断成本诊断'});
  setArbitrageRiskCard('arbitrage-entry-card',{tone:'bad',value:'评估失败',meta:'当前无法确认是否处于观察区或可开仓状态'});
  if(actionSummary)actionSummary.textContent=`套利风控评估失败：${err}`;
  if(actionChip){
    actionChip.textContent='评估失败';
    actionChip.setAttribute('data-tone','bad');
  }
  if(diagnostics)diagnostics.innerHTML=`<div class="list-item"><span>错误</span><span>${esc(err)}</span></div>`;
  return;
}
const dataStatus=readiness?.data_status||{};
const backtestStatus=readiness?.backtest_status||{};
const costStatus=readiness?.cost_status||{};
const entryStatus=readiness?.entry_status||{};
const blockedReasons=getArbitrageBlockedReasons(readiness);
const action=dataStatus.stale?'行情过期':String(readiness?.recommended_action||'待评估').trim()||'待评估';
const cta=getArbitrageCtaState(row,readiness);
const eligibleLegs=Number(dataStatus.eligible_leg_count||0);
const requestedLegs=Number(dataStatus.requested_leg_count||0);
const overlapBars=Number(dataStatus.overlap_bars||0);
const latestTs=formatArbitrageTimestamp(dataStatus.latest_timestamp);
const dataMeta=dataStatus.ready
  ? `达标 ${eligibleLegs}/${requestedLegs} · 共同 ${overlapBars} 根 · 最新 ${latestTs}`
  : String((dataStatus.reasons||[])[0]||`达标 ${eligibleLegs}/${requestedLegs} · 共同 ${overlapBars} 根`).trim();
setArbitrageRiskCard('arbitrage-data-card',{
  tone:dataStatus.stale?'warn':dataStatus.ready?'ok':'bad',
  value:dataStatus.stale?'行情过期':dataStatus.ready?'样本已就绪':'样本不足',
  meta:dataMeta,
});
const backtestTone=!backtestStatus.supported?'warn':(String(backtestStatus.mode||'')==='spread_approx'?'warn':'ok');
setArbitrageRiskCard('arbitrage-backtest-card',{
  tone:backtestTone,
  value:String(backtestStatus.headline||describeArbitrageBacktestMode(backtestStatus,row)).trim()||describeArbitrageBacktestMode(backtestStatus,row),
  meta:String(backtestStatus.reason||'').trim()||'等待判断回测可信度',
});
const costTone=String(costStatus.status||'unknown')==='pass'?'ok':String(costStatus.status||'unknown')==='warn'?'warn':String(costStatus.status||'unknown')==='fail'?'bad':'info';
const costDetail=[
  Number.isFinite(costStatus.gross_total_return)?`毛收益 ${formatArbitragePercent(costStatus.gross_total_return)}`:'',
  Number.isFinite(costStatus.net_total_return)?`净收益 ${formatArbitragePercent(costStatus.net_total_return)}`:'',
  Number.isFinite(costStatus.cost_drag_return_pct)?`成本拖累 ${formatArbitragePercent(costStatus.cost_drag_return_pct)}`:'',
].filter(Boolean).join(' · ');
setArbitrageRiskCard('arbitrage-cost-card',{
  tone:costTone,
  value:String(costStatus.headline||'等待评估').trim()||'等待评估',
  meta:costDetail||String((costStatus.reasons||[])[0]||'等待最近回测结果后再评估成本压缩').trim(),
});
const entryTone=entryStatus.entry_ready&&!dataStatus.stale?'ok':'warn';
const entryMeta=Number.isFinite(entryStatus.latest_z_score)
  ? `预检 Z ${formatArbitrageNumber(entryStatus.latest_z_score,4)} · 触线 ±${spec.params?.entry_z_score??2} · 平衡区 ±${spec.params?.exit_z_score??0.6}`
  : String((entryStatus.reasons||[])[0]||'').trim();
setArbitrageRiskCard('arbitrage-entry-card',{
  tone:entryTone,
  value:dataStatus.stale?'仅供复盘':String(entryStatus.headline||mapArbitrageEntryState(entryStatus.state)).trim()||mapArbitrageEntryState(entryStatus.state),
  meta:entryMeta||'当前等待进一步验证入场状态',
});
if(actionSummary)actionSummary.textContent=cta.summary;
if(actionChip){
  actionChip.textContent=action;
  actionChip.setAttribute('data-tone',mapArbitrageToneByAction(action));
}
if(diagnostics){
  const rows=[
    {label:'当前配置',value:`${spec.exchange} / ${spec.timeframe} / ${spec.symbol}${spec.params?.pair_symbol?` vs ${spec.params.pair_symbol}`:''}`},
    ...(readiness?.gates?.derivatives_notes||[]).map(value=>({label:'衍生品风险',value})),
    ...blockedReasons.slice(0,4).map((reason,idx)=>({label:`阻塞 ${idx+1}`,value:reason})),
  ];
  if(!blockedReasons.length&&!dataStatus.stale){
    rows.push({label:'诊断',value:'当前配置已通过基础风控闸门，可继续回测验证或加入观察 / 运行。'});
  }
  diagnostics.innerHTML=rows.map(item=>`<div class="list-item"><span>${esc(item.label)}</span><span>${esc(item.value)}</span></div>`).join('');
}
}
async function scanArbitragePairsRanking(){
return window.ArbitrageResearch.scan(params=>api(`/data/research/pairs-ranking?${params}`,{timeoutMs:60000}));
}
function showArbitrageVerification(){
const panel=document.getElementById('arb-verify');
panel.open=true;
panel.scrollIntoView({block:'start'});
}
async function applyArbitragePairCandidate(index=0){
const result=window.ArbitrageResearch.result();
const row=result?.pairs?.[index];
if(!row?.primary_symbol||!row.pair_symbol)throw new Error('没有可验证的配对');
await ensureStrategyCatalog();
if(result!==window.ArbitrageResearch.result())return;
if(!strategyCatalogMap().PairsTradingStrategy)throw new Error('配对策略目录不可用，请重新加载');
arbitrageState.symbolSeq++;
document.getElementById('arbitrage-strategy').value='PairsTradingStrategy';
document.getElementById('arbitrage-exchange').value=result.exchange;
document.getElementById('arbitrage-timeframe').value=result.timeframe;
document.getElementById('arbitrage-lookback').value=String(row.signal_window_bars);
document.getElementById('arbitrage-auto-start').checked=false;
const symbols=[row.primary_symbol,row.pair_symbol];
for(const id of ['arbitrage-primary-symbol','arbitrage-secondary-symbol','arbitrage-universe']){
  [...symbols,...result.loaded_symbols].forEach(sym=>ensureSelectOption(id,sym));
}
setSelectValues('arbitrage-primary-symbol',[symbols[0]]);
setSelectValues('arbitrage-secondary-symbol',[symbols[1]]);
setSelectValues('arbitrage-universe',symbols);
getArbitrageOutputEl().textContent=`${result.legacy?"旧版初筛，验证时重新计算。":""}扫描 Z ${formatArbitrageNumber(row.current_z_score,4)} · 回看 ${row.signal_window_bars} 根 · 仅预检，未注册策略。`;
scheduleArbitrageReadinessRefresh(true);
showArbitrageVerification();
}
async function loadArbitrageSymbolOptions(exchange){
const seq=++arbitrageState.symbolSeq;
clearTimeout(arbitrageState.readinessTimer);
arbitrageState.readinessSeq++;
arbitrageState.readinessLoading=true;
renderArbitragePanel();
const renderArbitrageSelects=symbols=>{
  const normalized=[];
  const seen=new Set();
  (Array.isArray(symbols)?symbols:[]).forEach(sym=>{
    const text=String(sym||'').trim();
    if(!text||seen.has(text))return;
    seen.add(text);
    normalized.push(text);
  });
  const finalSymbols=normalized.length?normalized:[...RESEARCH_DEFAULT_SYMBOLS];
  const primaryEl=document.getElementById('arbitrage-primary-symbol');
  const secondaryEl=document.getElementById('arbitrage-secondary-symbol');
  const universeEl=document.getElementById('arbitrage-universe');
  const currentPrimary=getArbitragePrimarySymbol();
  const currentSecondary=String(secondaryEl?.value||'').trim();
  const currentUniverse=getArbitrageUniverse();
  if(primaryEl){
    primaryEl.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${sym===currentPrimary?' selected':''}>${esc(sym)}</option>`).join('');
    primaryEl.value=finalSymbols.includes(currentPrimary)?currentPrimary:(finalSymbols.includes('BTC/USDT')?'BTC/USDT':finalSymbols[0]);
  }
  const primaryValue=String(primaryEl?.value||currentPrimary||'BTC/USDT').trim()||'BTC/USDT';
  if(secondaryEl){
    const secondaryFallback=finalSymbols.find(sym=>sym!==primaryValue)||(finalSymbols[1]||finalSymbols[0]||'ETH/USDT');
    secondaryEl.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${sym===currentSecondary?' selected':''}>${esc(sym)}</option>`).join('');
    secondaryEl.value=(currentSecondary&&currentSecondary!==primaryValue&&finalSymbols.includes(currentSecondary))?currentSecondary:secondaryFallback;
  }
  if(universeEl){
    const chosen=currentUniverse.length?new Set(currentUniverse):new Set(finalSymbols.slice(0,Math.min(6,finalSymbols.length)));
    universeEl.innerHTML=finalSymbols.map(sym=>`<option value="${esc(sym)}"${chosen.has(sym)?' selected':''}>${esc(sym)}</option>`).join('');
    if(!Array.from(universeEl.selectedOptions||[]).length&&universeEl.options.length){
      setSelectValues('arbitrage-universe', finalSymbols.slice(0,Math.min(6,finalSymbols.length)), finalSymbols[0]);
    }
  }
};
try{
  const ex=String(exchange||getArbitrageExchange()||'binance').trim().toLowerCase()||'binance';
  const resp=await api(`/data/research/symbols?exchange=${encodeURIComponent(ex)}`,{timeoutMs:15000});
  const symbols=(Array.isArray(resp?.symbols)?resp.symbols:[]).filter(Boolean);
  if(seq!==arbitrageState.symbolSeq)return false;
  renderArbitrageSelects(symbols);
}catch(e){
  if(seq!==arbitrageState.symbolSeq)return false;
  renderArbitrageSelects(RESEARCH_DEFAULT_SYMBOLS);
}
return true;
}
function buildArbitrageTemplate(strategyType){
const row=(strategyCatalogMap()||{})[String(strategyType||'').trim()]||{};
const recommended=Array.isArray(row?.recommended_symbols)&&row.recommended_symbols.length?row.recommended_symbols:[...RESEARCH_DEFAULT_SYMBOLS.slice(0,6)];
const secondaryFallback=recommended.find(sym=>sym!==recommended[0])||'ETH/USDT';
const template={
  exchange:'binance',
  timeframe:String(row?.recommended_timeframe||'1h').trim()||'1h',
  primary:recommended[0]||'BTC/USDT',
  secondary:secondaryFallback,
  lookback:720,
  universe:recommended.slice(0,Math.min(12,recommended.length||12)),
  venues:['binance','okx','gate'],
};
if(strategyType==='PairsTradingStrategy'){
  template.lookback=720;
  template.universe=[template.primary,template.secondary];
}else if(strategyType==='FamaFactorArbitrageStrategy'){
  template.lookback=720;
  template.universe=(recommended.length?recommended:RESEARCH_DEFAULT_SYMBOLS).slice(0,12);
}else if(strategyType==='CEXArbitrageStrategy'){
  template.timeframe='5m';
  template.lookback=480;
  template.universe=RESEARCH_DEFAULT_SYMBOLS.slice(0,6);
  template.venues=['binance','okx','gate'];
}else if(strategyType==='TriangularArbitrageStrategy'){
  template.timeframe='5m';
  template.lookback=360;
  template.universe=RESEARCH_DEFAULT_SYMBOLS.slice(0,5);
  template.venues=['binance','okx','gate'];
}else if(strategyType==='DEXArbitrageStrategy'){
  template.timeframe='5m';
  template.lookback=360;
  template.universe=RESEARCH_DEFAULT_SYMBOLS.slice(0,5);
  template.venues=['uniswap','sushiswap'];
}else if(strategyType==='FlashLoanArbitrageStrategy'){
  template.timeframe='5m';
  template.lookback=240;
  template.universe=RESEARCH_DEFAULT_SYMBOLS.slice(0,4);
  template.venues=['uniswap','sushiswap'];
}
return template;
}
async function applyArbitrageTemplate(strategyType){
const selected=String(strategyType||getArbitrageSelectedStrategy()||'PairsTradingStrategy').trim()||'PairsTradingStrategy';
const template=buildArbitrageTemplate(selected);
arbitrageState.selectedStrategy=selected;
const stEl=document.getElementById('arbitrage-strategy');
const exEl=document.getElementById('arbitrage-exchange');
const tfEl=document.getElementById('arbitrage-timeframe');
const lookbackEl=document.getElementById('arbitrage-lookback');
if(stEl)stEl.value=selected;
if(exEl)exEl.value=template.exchange;
if(tfEl&&[...tfEl.options].some(opt=>String(opt.value||'').trim()===template.timeframe))tfEl.value=template.timeframe;
if(lookbackEl)lookbackEl.value=String(template.lookback);
document.getElementById('arbitrage-auto-start').checked=false;
if(!await loadArbitrageSymbolOptions(template.exchange))return;
for(const id of ['arbitrage-primary-symbol','arbitrage-secondary-symbol','arbitrage-universe']){
  template.universe.forEach(sym=>ensureSelectOption(id,sym));
}
setSelectValues('arbitrage-primary-symbol',[template.primary],template.primary);
setSelectValues('arbitrage-secondary-symbol',[template.secondary],template.secondary);
setSelectValues('arbitrage-universe',template.universe,template.primary);
setSelectValues('arbitrage-venues',template.venues,template.venues[0]||'binance');
renderArbitragePanel();
resetArbitrageOutputForTemplate(selected);
scheduleArbitrageReadinessRefresh(true);
}
function buildArbitrageStrategySpec(strategyType=getArbitrageSelectedStrategy()){
const selected=String(strategyType||getArbitrageSelectedStrategy()||'PairsTradingStrategy').trim()||'PairsTradingStrategy';
const row=(strategyCatalogMap()||{})[selected]||{};
const params=cloneJsonValue(row?.defaults||{});
const primary=getArbitragePrimarySymbol();
const secondary=getArbitrageSecondarySymbol();
const timeframe=getArbitrageTimeframe();
const lookback=getArbitrageLookback();
const allocation=getArbitrageAllocation();
const exchange=getArbitrageExchange();
const venues=getArbitrageVenues();
const suffix=getArbitrageSuffix();
const autoStart=getArbitrageAutoStart();
let universe=Array.from(new Set([primary,...getArbitrageUniverse()].filter(Boolean)));
if(universe.length<2){
  universe=Array.from(new Set([primary,secondary,...RESEARCH_DEFAULT_SYMBOLS.slice(0,6)].filter(Boolean))).slice(0,6);
}
let symbols=[primary];
params.exchange=exchange;
if(selected==='PairsTradingStrategy'){
  const pairSymbol=(secondary&&secondary!==primary?secondary:(universe.find(sym=>sym!==primary)||'ETH/USDT'));
  params.pair_symbol=pairSymbol;
  params.lookback_period=Math.max(20,Math.min(2400,lookback));
  symbols=[primary,pairSymbol];
}else if(selected==='FamaFactorArbitrageStrategy'){
  const famaUniverse=Array.from(new Set([primary,...universe,...RESEARCH_DEFAULT_SYMBOLS.slice(0,12)].filter(Boolean))).slice(0,12);
  params.exchange=exchange;
  params.factor_timeframe=timeframe;
  params.lookback_bars=Math.max(240,lookback);
  params.universe_symbols=famaUniverse;
  params.max_symbols=Math.max(4,Math.min(100,famaUniverse.length));
  params.min_universe_size=Math.max(4,Math.min(Number(params.min_universe_size||4),famaUniverse.length));
  params.top_n=Math.max(2,Math.min(Number(params.top_n||8),Math.max(2,Math.floor(famaUniverse.length/2))));
  symbols=famaUniverse;
}else if(selected==='CEXArbitrageStrategy'){
  const cexVenues=venues.filter(v=>['binance','okx','gate'].includes(v));
  params.exchanges=cexVenues.length?cexVenues:['binance','okx','gate'];
  params.min_spread=Math.max(0,Number(params.min_spread||0.002));
  params.alpha_threshold=Math.max(0,Number(params.alpha_threshold||params.min_spread||0.002));
  symbols=[primary];
}else if(selected==='TriangularArbitrageStrategy'){
  const quoteAsset=symbolQuoteAsset(primary);
  const baseAsset=symbolBaseAsset(primary);
  const bridges=Array.from(new Set(universe.map(symbolBaseAsset).filter(asset=>asset&&asset!==baseAsset&&asset!==quoteAsset))).slice(0,3);
  params.base_currency=quoteAsset;
  params.bridge_assets=bridges.length?bridges:['ETH','BNB','SOL'];
  params.min_profit=Math.max(0,Number(params.min_profit||params.alpha_threshold||0.002));
  params.alpha_threshold=Math.max(0,Number(params.alpha_threshold||params.min_profit||0.002));
  symbols=[primary];
}else if(selected==='DEXArbitrageStrategy'){
  const dexList=venues.filter(v=>['uniswap','sushiswap'].includes(v));
  params.dex_list=dexList.length?dexList:(Array.isArray(params.dex_list)&&params.dex_list.length?params.dex_list:['uniswap','sushiswap']);
  params.chain=String(params.chain||'ethereum').trim()||'ethereum';
  symbols=[primary];
}else if(selected==='FlashLoanArbitrageStrategy'){
  const dexList=venues.filter(v=>['uniswap','sushiswap'].includes(v));
  params.dex_list=dexList.length?dexList:(Array.isArray(params.dex_list)&&params.dex_list.length?params.dex_list:['uniswap','sushiswap']);
  symbols=[primary];
}
return{
  strategy_type:selected,
  strategy:selected,
  symbol:primary,
  symbols,
  universe_symbols:[...universe],
  venues:[...venues],
  timeframe,
  exchange,
  allocation,
  auto_start:autoStart,
  name_suffix:suffix,
  params,
  initial_capital:Number(document.getElementById('backtest-capital')?.value||10000)||10000,
};
}
function renderArbitrageStatusCards(row,spec,readiness){
renderArbitrageRiskConsole(row,spec,readiness);
}
function buildArbitrageCardBadges(row,isSelected,readiness){
const badges=[];
const baseText=describeArbitrageBacktestMode(readiness?.backtest_status,row);
const baseTone=!row?.backtest_supported?'warn':(String(readiness?.backtest_status?.mode||'').trim()==='spread_approx'?'warn':'ok');
badges.push({text:baseText,tone:baseTone});
if(!isSelected)return badges;
if(readiness?.data_status&&!readiness.data_status.ready)badges.push({text:'数据不足',tone:'bad'});
const costHeadline=String(readiness?.cost_status?.headline||'').trim();
if(String(readiness?.cost_status?.status||'')==='fail'&&costHeadline)badges.push({text:costHeadline,tone:'bad'});
else if(String(readiness?.cost_status?.status||'')==='warn'&&costHeadline)badges.push({text:costHeadline,tone:'warn'});
if(readiness?.entry_status&&!readiness.entry_status.entry_ready)badges.push({text:'当前仅观察',tone:'warn'});
return badges;
}
function renderArbitrageStrategyCards(readiness){
const box=document.getElementById('arbitrage-strategy-cards');
if(!box)return;
const rows=getArbitrageCatalogRows();
if(!rows.length){
  box.innerHTML='<div class="list-item"><span>套利策略</span><span>策略目录尚未加载</span></div>';
  return;
}
const selected=getArbitrageSelectedStrategy();
const primaryRows=rows.filter(row=>['PairsTradingStrategy','FamaFactorArbitrageStrategy'].includes(String(row.name||'')));
const advancedRows=rows.filter(row=>!['PairsTradingStrategy','FamaFactorArbitrageStrategy'].includes(String(row.name||'')));
  const renderCard=row=>{
  const isSelected=row.name===selected;
  const localReadiness=isSelected?readiness:null;
  const reason=String((localReadiness?.backtest_status?.reason)||row?.backtest_reason||'').trim();
  const symbols=Array.isArray(row?.recommended_symbols)?row.recommended_symbols.filter(Boolean):[];
  const badges=buildArbitrageCardBadges(row,isSelected,localReadiness);
  const selectedChipText=isSelected
    ? (arbitrageState.readinessLoading&&!localReadiness?'当前评估中':'当前策略')
    : '点击可切换';
  const selectedChipTone=isSelected
    ? (arbitrageState.readinessLoading&&!localReadiness?'info':'ok')
    : 'info';
  return `<article class="arbitrage-card" data-selected="${isSelected?'true':'false'}">
    <div class="arbitrage-card-header">
      <div>
        <div class="arbitrage-card-title">${esc(strategyTypeShortName(row.name||''))}</div>
        <div class="arbitrage-card-subtitle">${esc(String(row.name||''))}</div>
      </div>
      <span class="arbitrage-chip" data-tone="${esc(selectedChipTone)}">${esc(selectedChipText)}</span>
    </div>
    <div class="arbitrage-badges">
      ${badges.map(item=>`<span class="arbitrage-chip" data-tone="${esc(item.tone||'info')}">${esc(item.text||'')}</span>`).join('')}
      <span class="arbitrage-chip">${esc(String(row.category||'套利'))}</span>
      <span class="arbitrage-chip">${esc(String(row.risk||'medium'))} 风险</span>
      <span class="arbitrage-chip">${esc(String(row.recommended_timeframe||'-'))}</span>
    </div>
    <div class="arbitrage-card-body">${esc(String(row.usage||STRATEGY_META[row.name]?.desc||'多币种套利研究').trim()||'多币种套利研究')}</div>
    <div class="arbitrage-card-meta">
      <div class="list-item"><span>推荐交易对</span><span>${esc(symbols.slice(0,4).join(', ')||'-')}</span></div>
      <div class="list-item"><span>回测说明</span><span>${esc(row.backtest_supported?(reason||'支持带参数单策略回测'):(reason||'依赖实时盘口 / 链上执行'))}</span></div>
    </div>
    <div class="arbitrage-card-actions">
      <button type="button" class="btn btn-primary btn-sm" data-arbitrage-action="template" data-arbitrage-strategy="${esc(row.name)}">加载模板</button>
    </div>
  </article>`;
};
box.innerHTML=`<div class="arbitrage-strategy-groups">
  <section class="arbitrage-group">
    <div class="arbitrage-group-head">
      <h4>历史数据验证</h4>
      <div class="arbitrage-group-note">加载模板后可修改参数，检查样本与交易成本。</div>
    </div>
    <div class="arbitrage-strategy-grid">${primaryRows.map(renderCard).join('')}</div>
  </section>
  <details class="arbitrage-group-advanced"${advancedRows.some(row=>row.name===selected)?' open':''}>
    <summary>
      <span class="arbitrage-group-summary">高级 / 仅实时验证</span>
      <span class="arbitrage-chip" data-tone="warn">${advancedRows.length} 个策略</span>
    </summary>
    <div class="arbitrage-strategy-grid">${advancedRows.map(renderCard).join('')}</div>
  </details>
</div>`;
}
function renderArbitrageIntegrationNotes(row,spec,readiness){
const box=document.getElementById('arbitrage-integration-notes');
if(!box)return;
const cta=getArbitrageCtaState(row,readiness);
const blockedReasons=getArbitrageBlockedReasons(readiness);
const notes=[
  {label:'策略库',value:cta.registerMode==='observe'
    ? `加入观察清单会注册策略实例，并关闭自动启动。`
    : `注册时带入 ${spec.symbols.length} 个交易对、${spec.timeframe} 周期与完整参数。`},
  {label:'回测页',value:row?.backtest_supported
    ? '进入回测后会回填策略、交易对、周期与“自定义策略参数(JSON)”面板。'
    : '当前策略不适合单策略 K 线回测，建议先在策略页做实时 / 盘口 / 链上验证。'},
  {label:'风险诊断',value:blockedReasons[0]
    || String(readiness?.cost_status?.headline||readiness?.entry_status?.headline||'当前通过基础风控闸门，可继续验证').trim()},
];
box.innerHTML=notes.map(item=>`<div class="list-item"><span>${esc(item.label)}</span><span>${esc(item.value)}</span></div>`).join('');
}
function renderArbitrageActionButtons(row,readiness){
const registerBtn=document.getElementById('btn-arbitrage-register');
const backtestBtn=document.getElementById('btn-arbitrage-backtest');
const cta=getArbitrageCtaState(row,readiness);
if(registerBtn){
  registerBtn.textContent=cta.registerText;
  registerBtn.disabled=!!cta.registerDisabled;
  registerBtn.setAttribute('data-register-mode',cta.registerMode||'hold');
  registerBtn.title=cta.registerReason||'';
}
if(backtestBtn){
  backtestBtn.textContent=cta.backtestText;
  backtestBtn.disabled=!!cta.backtestDisabled;
  backtestBtn.title=cta.backtestReason||'';
}
}
function renderArbitragePanel(){
const rows=getArbitrageCatalogRows();
const selected=getArbitrageSelectedStrategy();
const row=rows.find(item=>item.name===selected);
if(!row){
  document.getElementById('btn-arbitrage-register').disabled=true;
  document.getElementById('btn-arbitrage-backtest').disabled=true;
  document.getElementById('arbitrage-action-summary').textContent='策略目录不可用，请重新加载页面。';
  return;
}
arbitrageState.selectedStrategy=row.name;
const spec=buildArbitrageStrategySpec(row.name);
arbitrageState.lastSpec=spec;
const readiness=getArbitrageReadinessForSpec(spec);
const summary=document.getElementById('arb-config-summary');
if(summary)summary.textContent=[strategyTypeShortName(row.name),spec.symbol,spec.params.pair_symbol,spec.timeframe].filter(Boolean).join(' · ');
document.getElementById('arbitrage-lookback').max=row.name==='PairsTradingStrategy'?'2400':'5000';
const preview=document.getElementById('arbitrage-payload-preview');
if(preview)preview.textContent=JSON.stringify(spec,null,2);
renderArbitrageStatusCards(row,spec,readiness);
renderArbitrageIntegrationNotes(row,spec,readiness);
renderArbitrageStrategyCards(readiness);
renderArbitrageActionButtons(row,readiness);
}
async function registerArbitrageStrategy(strategyType=null){
const selected=String(strategyType||getArbitrageSelectedStrategy()).trim()||getArbitrageSelectedStrategy();
const row=(strategyCatalogMap()||{})[selected]||{};
const spec=buildArbitrageStrategySpec(selected);
const readiness=await fetchArbitrageReadinessForSpec(spec,{updateState:true});
renderArbitragePanel();
const cta=getArbitrageCtaState(row,readiness);
if(cta.registerDisabled){
  const reason=cta.registerReason||'当前不建议直接运行';
  setArbitrageOutputIfCurrent(selected,`当前不建议直接运行: ${selected}\n建议动作: ${String(readiness?.recommended_action||'先评估').trim()||'先评估'}\n原因: ${reason}`);
  notify(reason,true);
  return false;
}
const finalSpec={...spec};
if(cta.registerMode==='observe')finalSpec.auto_start=false;
setArbitrageOutputIfCurrent(selected,`正在处理 ${selected} ...\n交易对: ${finalSpec.symbols.join(', ')}\n周期: ${finalSpec.timeframe}\n资金占比: ${finalSpec.allocation}\n模式: ${cta.registerMode==='observe'?'加入观察（关闭自动启动）':finalSpec.auto_start?'注册并自动启动':'注册后待启动'}`);
await registerStrategyInstanceFromBacktestSpec(finalSpec);
setArbitrageOutputIfCurrent(selected,`已提交到策略库: ${selected}\n说明: ${cta.registerMode==='observe'?'当前以观察模式接入，自动启动已关闭。':(row?.backtest_supported?'该策略可继续在回测页验证，再在策略页观察实例。':'该策略建议直接走实时验证与运行监控。')}`);
return true;
}
async function jumpToBacktestFromArbitrage(strategyType=null){
const selected=String(strategyType||getArbitrageSelectedStrategy()).trim()||getArbitrageSelectedStrategy();
const row=(strategyCatalogMap()||{})[selected]||{};
if(!row?.backtest_supported){
  const msg=String(row?.backtest_reason||`${selected} 当前不支持回测`).trim();
  setArbitrageOutputIfCurrent(selected,`无法进入回测: ${selected}\n原因: ${msg}\n建议: 直接注册到策略库后，在策略页做实时 / 盘口 / 链上验证。`);
  notify(msg,true);
  return false;
}
const spec=buildArbitrageStrategySpec(selected);
const readiness=getArbitrageReadinessForSpec(spec)||await fetchArbitrageReadinessForSpec(spec,{updateState:true});
renderArbitragePanel();
const cta=getArbitrageCtaState(row,readiness);
if(cta.backtestDisabled){
  const msg=cta.backtestReason||'当前不适合进入回测';
  setArbitrageOutputIfCurrent(selected,`当前不适合进入回测: ${selected}\n原因: ${msg}`);
  notify(msg,true);
  return false;
}
await openBacktestWithSpec(spec);
setArbitrageOutputIfCurrent(selected,`已将 ${selected} 的完整参数带入回测页。\n建议动作: ${String(readiness?.recommended_action||'先回测').trim()||'先回测'}\n下一步: 在回测页点击“运行回测”即可使用自定义参数 JSON 运行单策略验证。`);
return true;
}
function bindArbitragePage(){
if(arbitrageState._bound)return;
arbitrageState._bound=true;
if(!document.getElementById('arb-verify')||!window.ArbitrageResearch)return;
window.ArbitrageResearch.bind(scanArbitragePairsRanking,applyArbitragePairCandidate);
document.getElementById('arb-manual').onclick=showArbitrageVerification;
document.getElementById('arb-verify').addEventListener('toggle',async event=>{
  if(!event.target.open||arbitrageState.lastSpec)return;
  await ensureStrategyCatalog();
  if(!arbitrageState.lastSpec)await applyArbitrageTemplate(getArbitrageSelectedStrategy());
});
const update=()=>{
  const secondary=document.getElementById('arbitrage-secondary-symbol');
  if(secondary.value===getArbitragePrimarySymbol()){
    secondary.value=[...secondary.options].find(opt=>opt.value!==getArbitragePrimarySymbol())?.value||'';
  }
  getArbitrageOutputEl().textContent='';
  scheduleArbitrageReadinessRefresh();
};
const strategyEl=document.getElementById('arbitrage-strategy');
strategyEl.onchange=()=>applyArbitrageTemplate(strategyEl.value).catch(e=>notify(e.message,true));
const exchangeEl=document.getElementById('arbitrage-exchange');
exchangeEl.onchange=async()=>{if(await loadArbitrageSymbolOptions(exchangeEl.value))update();};
for(const id of ['timeframe','primary-symbol','secondary-symbol','universe','venues','allocation','auto-start','lookback','suffix']){
  document.getElementById('arbitrage-'+id).addEventListener(['lookback','suffix'].includes(id)?'input':'change',update);
}
document.getElementById('btn-arbitrage-apply-template').onclick=()=>strategyEl.onchange();
document.getElementById('btn-arbitrage-refresh').onclick=()=>scheduleArbitrageReadinessRefresh(true);
document.getElementById('btn-arbitrage-register').onclick=()=>registerArbitrageStrategy().catch(e=>notify(e.message,true));
document.getElementById('btn-arbitrage-backtest').onclick=()=>jumpToBacktestFromArbitrage().catch(e=>notify(e.message,true));
const cards=document.getElementById('arbitrage-strategy-cards');
if(cards)cards.addEventListener('click',e=>{
  const btn=e.target.closest('[data-arbitrage-action]');
  if(!btn)return;
  applyArbitrageTemplate(btn.dataset.arbitrageStrategy)
    .then(showArbitrageVerification)
    .catch(err=>notify(`套利模板加载失败: ${err.message}`,true));
});
}

function getFactorLookbackForTimeframe(tf,requested){
const q=Math.max(120,Number(requested||1000));
const t=String(tf||'1h').toLowerCase();
if(t.endsWith('s'))return Math.min(q,300);
if(t==='1m')return Math.min(q,480);
if(t==='5m')return Math.min(q,900);
if(t==='15m')return Math.min(q,1400);
if(t==='1h')return Math.min(q,1800);
return Math.min(q,2200);
}
function getFactorApiTimeoutMs(tf,symbolCount=0){
const t=String(tf||'1h').toLowerCase();
const n=Math.max(1,Number(symbolCount||0));
let base=30000;
if(t==='1m')base=45000;
else if(t==='5m')base=55000;
else if(t==='15m')base=65000;
else if(t==='1h')base=70000;
else base=80000;
return Math.min(120000, base + Math.min(30000, n*600));
}
function clamp01(v){return Math.max(0,Math.min(1,Number(v)||0));}
function clamp11(v){return Math.max(-1,Math.min(1,Number(v)||0));}
function hasFiniteScore(v){return v!==null&&v!==undefined&&v!==''&&Number.isFinite(Number(v));}
function symbolToNewsKey(sym){
const raw=String(sym||'').trim().toUpperCase();
if(!raw)return'';
const main=raw.split(':')[0];
if(main.includes('/'))return main.split('/')[0];
return main.replace(/(USDT|USDC|FDUSD|BUSD|USD)$/,'')||main;
}
function normalizeSymbolKey(sym){
const text=String(sym||'').trim().toUpperCase();
if(!text)return'';
return text.split(':')[0];
}
function hasUsableSpreadValue(micro){
const spread=Number(micro?.orderbook?.spread_bps);
const mid=Number(micro?.orderbook?.mid_price);
return Number.isFinite(spread)&&Number.isFinite(mid)&&mid>0;
}
function hasUsableFlowValue(micro){
const imbalance=Number(micro?.aggressor_flow?.imbalance);
return Number.isFinite(imbalance);
}
function getSentimentMicroFallback(exchange,symbol,maxAgeMs=15*60*1000){
const last=researchState?.lastSentiment;
const raw=last?.raw||{};
const micro=raw?.microstructure||null;
if(!micro)return null;
const sameExchange=String(raw?.exchange||'').toLowerCase()===String(exchange||'').toLowerCase();
const sameSymbol=normalizeSymbolKey(raw?.symbol)===normalizeSymbolKey(symbol);
if(!sameExchange||!sameSymbol)return null;
const ts=toMs(raw?.timestamp||last?.timestamp);
if(Number.isFinite(ts)&&Date.now()-ts>Math.max(5000,Number(maxAgeMs||0)))return null;
if(!hasUsableSpreadValue(micro)&&!hasUsableFlowValue(micro))return null;
return {
...micro,
orderbook:{...(micro?.orderbook||{})},
aggressor_flow:{...(micro?.aggressor_flow||{})},
};
}
function mergeMicrostructureWithFallback(liveMicro,cachedMicro){
const merged={
...(liveMicro||{}),
orderbook:{...((liveMicro||{})?.orderbook||{})},
aggressor_flow:{...((liveMicro||{})?.aggressor_flow||{})},
long_short_ratio:{...((liveMicro||{})?.long_short_ratio||{})},
};
const usedSpread=!hasUsableSpreadValue(merged)&&hasUsableSpreadValue(cachedMicro);
const usedFlow=!hasUsableFlowValue(merged)&&hasUsableFlowValue(cachedMicro);
const usedLongShort=(!Number(merged?.long_short_ratio?.long_short_ratio||0))&&Number(cachedMicro?.long_short_ratio?.long_short_ratio||0)>0;
if(usedSpread){
  merged.orderbook={...(cachedMicro?.orderbook||{}),available:true,stale:true};
}
if(usedFlow){
  merged.aggressor_flow={...(cachedMicro?.aggressor_flow||{}),available:true,stale:true};
}
if(usedLongShort){
  merged.long_short_ratio={...(cachedMicro?.long_short_ratio||{}),available:true,stale:true};
}
if(usedSpread||usedFlow||usedLongShort){
  const baseErr=String(merged?.source_error||merged?.error||'').trim();
  const fallbackMsg='实时微观结构波动，已回退最近快照';
  merged.available=true;
  merged.stale=true;
  merged.fallback_mode='recent_snapshot';
  merged.source_error=baseErr?`${baseErr}; ${fallbackMsg}`:fallbackMsg;
}
if(hasUsableSpreadValue(merged)&&merged?.orderbook?.available===undefined){
  merged.orderbook.available=true;
}
if(hasUsableFlowValue(merged)&&merged?.aggressor_flow?.available===undefined){
  merged.aggressor_flow.available=true;
}
return merged;
}
function renderMarketSentimentChart(metrics){
const el=document.getElementById('market-sentiment-chart');
if(!el||typeof Plotly==='undefined')return;
if(!metrics?.length){el.innerHTML='<div class="list-item">暂无情绪指标图</div>';return;}
preparePlotlyHost(el);
const valid=metrics.filter(m=>hasFiniteScore(m.score));
const y=valid.map(m=>m.name.split(/[（(]/)[0]),x=valid.map(m=>Number(m.score));
Plotly.react(el,[{type:'bar',orientation:'h',x,y,marker:{color:x.map(v=>MarketDisplay.color(v>=0?'positive':'negative')),opacity:.85},
  text:x.map(v=>v.toFixed(2)),textposition:'outside',hovertemplate:'%{y}：%{x:.4f}<extra></extra>'}],
  MarketDisplay.chartLayout({margin:{l:72,r:12,t:8,b:28},bargap:.45,xaxis:{range:[-1.45,1.45],tickvals:[-1,-.5,0,.5,1]},
    yaxis:{type:'category',automargin:true,autorange:'reversed',showgrid:false}}),{responsive:true,displaylogo:false,displayModeBar:false});
schedulePlotlyResize(document.getElementById('research')||document);
}
function renderMarketSentimentPanel(payload){
const summary=document.getElementById('market-sentiment-summary'),grid=document.getElementById('market-sentiment-grid');
if(summary)summary.innerHTML='<div class="list-item"><span>加载中...</span><span>-</span></div>';
if(grid)grid.innerHTML='加载中...';
if(!payload||payload.error){
const msg=payload?.error||'市场情绪加载失败';
researchState.lastSentiment={error:msg};
if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
if(grid)grid.innerHTML='<div class="list-item">暂无情绪细项</div>';
renderMarketSentimentChart([]);
renderResearchConclusionCard();
return;
}
const cachedMicro=getSentimentMicroFallback(payload?.exchange,payload?.symbol);
const micro=mergeMicrostructureWithFallback(payload?.microstructure||{},cachedMicro);
const community=payload.community||{},news=payload.news||{};
const spreadAvailable=micro?.orderbook?.available!==false&&hasUsableSpreadValue(micro);
const flowAvailable=micro?.aggressor_flow?.available!==false&&hasUsableFlowValue(micro);
const spreadBps=spreadAvailable?Number(micro?.orderbook?.spread_bps):null;
const imbalance=flowAvailable?Number(micro?.aggressor_flow?.imbalance):null;
const fundingFromMicro=firstFiniteNumber(micro?.funding_rate?.funding_rate,micro?.funding_rate?.rate);
const fundingFromOnchainPct=firstFiniteNumber(payload?.onchain?.funding_rate_multi_source?.mean_rate_pct,researchState?.lastOnchain?.funding_rate_multi_source?.mean_rate_pct);
const fundingFromOnchain=hasFiniteScore(fundingFromOnchainPct)?Number(fundingFromOnchainPct)/100:null;
const funding=firstFiniteNumber(fundingFromMicro,fundingFromOnchain,researchState?.lastSentiment?.funding_rate);
const fundingAvailable=hasFiniteScore(funding);
const basisPct=firstFiniteNumber(micro?.spot_futures_basis?.basis_pct,micro?.spot_futures_basis?.basis,researchState?.lastSentiment?.basis_pct);
const basisAvailable=hasFiniteScore(basisPct);
const fearGreed=payload?.fear_greed||{};
const fearGreedValue=firstFiniteNumber(fearGreed?.value,payload?.onchain?.fear_greed_index?.value,researchState?.lastOnchain?.fear_greed_index?.value);
const fearGreedAvailable=(fearGreed?.available!==false||payload?.onchain?.fear_greed_index?.available===true||researchState?.lastOnchain?.fear_greed_index?.available===true)&&hasFiniteScore(fearGreedValue);
const globalBreadth=payload?.global_market_breadth||{};
const marketCapChangePct=firstFiniteNumber(globalBreadth?.market_cap_change_pct_24h,globalBreadth?.market_cap_change_percentage_24h_usd);
const volumeChangePct=firstFiniteNumber(globalBreadth?.volume_change_pct_24h,globalBreadth?.volume_change_percentage_24h_usd);
const globalBreadthAvailable=globalBreadth?.available!==false&&(hasFiniteScore(marketCapChangePct)||hasFiniteScore(volumeChangePct));
const whaleCount=Number(community?.whale_transfers?.count||0);
const annCount=Number((community?.announcements||[]).length||0);
const securityAlerts=community?.security_alerts||{};
const securityAlertCount=Number((securityAlerts?.events||[]).length||0);
const newsEvents=Number(news?.events_count||0);
const newsFeedCount=Number(news?.feed_count||0);
const newsRawCount=Number(news?.raw_count||0);
const newsAvailable=(newsEvents+newsFeedCount+newsRawCount)>0;
const pos=Number(news?.sentiment?.positive||0),neg=Number(news?.sentiment?.negative||0),neu=Number(news?.sentiment?.neutral||0),newsN=pos+neg+neu;
const newsBalance=newsN>0?((pos-neg)/newsN):0;
const spreadScore=spreadAvailable?clamp11((2.5-spreadBps)/2.5):null;
const imbalanceScore=flowAvailable?clamp11(imbalance):null;
const fundingScore=fundingAvailable?clamp11((-funding)/0.0015):null;
const basisScore=basisAvailable?clamp11((-basisPct)/0.35):null;
const fearGreedScore=fearGreedAvailable?clamp11((50-fearGreedValue)/25):null;
const breadthParts=[
  hasFiniteScore(marketCapChangePct)?clamp11(Number(marketCapChangePct)/6):null,
  hasFiniteScore(volumeChangePct)?clamp11(Number(volumeChangePct)/12):null,
].filter(hasFiniteScore);
const globalBreadthScore=breadthParts.length?breadthParts.reduce((sum,value)=>sum+Number(value||0),0)/breadthParts.length:null;
const newsScore=newsAvailable&&newsN>0?clamp11(newsBalance):null;
const riskCrowding=clamp11(((whaleCount>=10?0.35:0)+((spreadAvailable&&spreadBps>5)?0.35:0)+((fundingAvailable&&funding>0.001)?0.3:0))*-1);
const metrics=[
{name:'主动买卖失衡',score:imbalanceScore,raw:imbalance,fmt:flowAvailable?imbalance.toFixed(4):'--',hint:flowAvailable?'>0 偏主动买盘':'暂无主动流数据',available:flowAvailable},
{name:'新闻情绪',score:newsScore,raw:newsBalance,fmt:newsN>0?newsBalance.toFixed(4):'--',hint:`结构化${newsEvents} / 当前流${newsFeedCount} / 原始${newsRawCount}`,available:newsAvailable},
{name:'资金费率(反向拥挤)',score:fundingScore,raw:funding,fmt:fundingAvailable?(funding*100).toFixed(4)+'%':'--',hint:fundingAvailable?'费率越高越拥挤':'暂无资金费率数据',available:fundingAvailable},
{name:'期现基差(反向拥挤)',score:basisScore,raw:basisPct,fmt:basisAvailable?basisPct.toFixed(4)+'%':'--',hint:basisAvailable?'正基差高=多头拥挤风险':'暂无期现基差数据',available:basisAvailable},
{name:'Fear & Greed(逆向)',score:fearGreedScore,raw:fearGreedValue,fmt:fearGreedAvailable?String(Math.round(fearGreedValue)):'--',hint:fearGreedAvailable?(typeof window.formatFearGreedClassification==='function'?window.formatFearGreedClassification(fearGreed?.classification||payload?.onchain?.fear_greed_index?.classification||'')||'市场情绪':String(fearGreed?.classification||payload?.onchain?.fear_greed_index?.classification||'市场情绪')):'暂无 Fear & Greed 数据',available:fearGreedAvailable},
{name:'全市场 Breadth',score:globalBreadthScore,raw:marketCapChangePct,fmt:globalBreadthAvailable?`${Number.isFinite(Number(marketCapChangePct))?Number(marketCapChangePct).toFixed(2)+'%':'--'} / ${Number.isFinite(Number(volumeChangePct))?Number(volumeChangePct).toFixed(2)+'%':'--'}`:'--',hint:globalBreadthAvailable?'市值24h / 成交量24h':'暂无全市场 breadth 数据',available:globalBreadthAvailable},
{name:'点差健康度',score:spreadScore,raw:spreadBps,fmt:spreadAvailable?spreadBps.toFixed(3)+' bps':'--',hint:spreadAvailable?'点差越小流动性越好':'暂无盘口点差数据',available:spreadAvailable},
{name:'拥挤风险',score:riskCrowding,raw:riskCrowding,fmt:riskCrowding.toFixed(3),hint:`巨鲸=${whaleCount}，公告=${annCount}`},
];
const validMetrics=metrics.filter(m=>hasFiniteScore(m.score));
const composite=validMetrics.length?validMetrics.reduce((s,m)=>s+Number(m.score||0),0)/validMetrics.length:0;
const confidence=clamp01(validMetrics.length/metrics.length);
const stance=validMetrics.length===0?'数据不足':composite>0.18?'偏多':composite<-0.18?'偏空':'中性';
const caution=[spreadAvailable&&spreadBps>5?'点差偏大':null,fundingAvailable&&Math.abs(funding)>0.0015?'资金费率极端':null,whaleCount>=12?'巨鲸转账活跃':null,securityAlertCount>0?`近期安全事件 ${securityAlertCount} 条`:null,fearGreedAvailable&&fearGreedValue>=75?'Fear & Greed 偏贪婪':null,fearGreedAvailable&&fearGreedValue<=25?'Fear & Greed 偏恐慌':null,globalBreadthAvailable&&Number.isFinite(Number(marketCapChangePct))&&Number(marketCapChangePct)<=-3?'全市场市值 24h 明显走弱':null,!newsAvailable?'新闻样本不足':null,newsAvailable&&newsN===0&&newsFeedCount>0?'结构化事件仍在补齐':null,!flowAvailable||!spreadAvailable||!fundingAvailable||!basisAvailable?'部分微观结构数据缺失':null,String(news?.scope||'')==='global_fallback'?'新闻已回退到全市场样本':null,micro?.source_error?`交易所微观结构不可用: ${micro.source_error}`:null].filter(Boolean);
researchState.lastSentiment={raw:payload,composite_score:composite,confidence,stance,metrics,spread_bps:spreadBps,imbalance,funding_rate:funding,basis_pct:basisPct,fear_greed_value:fearGreedValue,market_cap_change_pct_24h:marketCapChangePct,whale_count:whaleCount,security_alert_count:securityAlertCount,news_events:newsEvents,news_feed_count:newsFeedCount,news_raw_count:newsRawCount};
if(summary){
summary.innerHTML=`<div class="list-item"><span>综合情绪 / 置信度</span><span>${stance} (${composite.toFixed(3)}) / ${confidence.toFixed(2)}</span></div><div class="list-item"><span>新闻事件(24h)</span><span>结构化 ${newsEvents} | 当前流 ${newsFeedCount} | 原始 ${newsRawCount}</span></div><div class="list-item"><span>资金费率 / 基差</span><span>${fundingAvailable?(funding*100).toFixed(4)+'%':'--'} / ${basisAvailable?basisPct.toFixed(4)+'%':'--'}</span></div><div class="list-item"><span>Fear & Greed / Breadth</span><span>${fearGreedAvailable?Math.round(fearGreedValue):'--'} / ${globalBreadthAvailable&&Number.isFinite(Number(marketCapChangePct))?Number(marketCapChangePct).toFixed(2)+'%':'--'}</span></div><div class="list-item"><span>点差 / 主动流</span><span>${spreadAvailable?spreadBps.toFixed(3)+' bps':'--'} / ${flowAvailable?imbalance.toFixed(4):'--'}</span></div><div class="list-item"><span>巨鲸 / 公告 / 安全</span><span>${whaleCount} / ${annCount} / ${securityAlertCount}</span></div><div class="list-item"><span>风控提示</span><span>${esc(caution.join('；')||(validMetrics.length?'无明显异常':'数据不足，建议稍后重试'))}</span></div>`;
}
if(grid){
grid.innerHTML=metrics.map(m=>{const hasScore=hasFiniteScore(m.score);const positive=hasScore&&Number(m.score)>=0;const badgeText=!hasScore?'缺失':positive?'正向':'负向';const badgeClass=!hasScore?'warning':positive?'connected':'';return `<div class="strategy-card"><div class="list-item" style="padding:0 0 6px 0;border-bottom:none;"><h4>${esc(m.name)}</h4><span class="status-badge ${badgeClass}">${badgeText}</span></div><p>标准化分数：${hasScore?Number(m.score).toFixed(3):'--'}</p><p>原始值：${esc(String(m.fmt))}</p><p style="font-size:11px;color:var(--text-sub);">${esc(m.hint||'')}</p></div>`;}).join('');
}
renderMarketSentimentChart(validMetrics);
renderResearchConclusionCard();
}
async function loadMarketSentimentDashboard(){
const out=getResearchOutputEl();
const reqId=Number(researchState.lastSentimentReqId||0)+1;
researchState.lastSentimentReqId=reqId;
try{
const ex=getResearchExchange(),sym=getResearchSymbol(),newsSym=symbolToNewsKey(sym);
const [micro,community,newsScoped,newsGlobal,onchain]=await Promise.allSettled([
api(`/trading/analytics/microstructure?exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(sym)}&depth_limit=20`,{timeoutMs:12000}),
api(`/trading/analytics/community/overview?exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(sym)}`,{timeoutMs:12000}),
api(`/news/summary?symbol=${encodeURIComponent(newsSym)}&hours=24`,{timeoutMs:15000}),
api(`/news/summary?hours=24`,{timeoutMs:15000}),
api(`/data/onchain/overview?exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(sym)}&refresh=false`,{timeoutMs:12000}),
]);
let newsPayload=newsScoped.status==='fulfilled'?newsScoped.value:{error:newsScoped.reason?.message||'加载失败',sentiment:{positive:0,neutral:0,negative:0}};
const scopedTotal=Number(newsPayload?.events_count||0)+Number(newsPayload?.feed_count||0)+Number(newsPayload?.raw_count||0);
if((!scopedTotal||newsScoped.status!=='fulfilled')&&newsGlobal.status==='fulfilled'){
newsPayload={...newsGlobal.value,scope:'global_fallback'};
}
const payload={
exchange:ex,
symbol:sym,
timestamp:new Date().toISOString(),
microstructure:micro.status==='fulfilled'?micro.value:{available:false,error:micro.reason?.message||'加载失败'},
community:community.status==='fulfilled'?community.value:{error:community.reason?.message||'加载失败'},
news:newsPayload,
onchain:onchain.status==='fulfilled'?onchain.value:{},
};
if(reqId!==researchState.lastSentimentReqId)return;
renderMarketSentimentPanel(payload);
if(typeof window.syncWorkbenchMarketSentiment==='function'){
window.syncWorkbenchMarketSentiment(payload).catch(()=>{});
}
renderResearchQuickSummary([{label:'情绪模块',value:'市场情绪仪表盘'},{label:'交易所',value:ex},{label:'标的',value:sym},{label:'新闻样本',value:`结构化 ${Number(payload.news?.events_count||0)} / 当前流 ${Number(payload.news?.feed_count||0)}`}]);
if(out)out.textContent=JSON.stringify(payload,null,2);
}catch(e){
if(reqId!==researchState.lastSentimentReqId)return;
renderMarketSentimentPanel({error:e.message});
if(out)out.textContent=`市场情绪加载失败: ${e.message}`;
notify(`市场情绪加载失败: ${e.message}`,true);
}
}
function applyResearchPreset(kind){
const tfEl=document.getElementById('research-timeframe'),lookbackEl=document.getElementById('research-lookback'),symbolsEl=document.getElementById('research-symbols'),symbolEl=document.getElementById('research-symbol');
const default30=['BTC/USDT','ETH/USDT','BNB/USDT','SOL/USDT','XRP/USDT','ADA/USDT','DOGE/USDT','TRX/USDT','LINK/USDT','AVAX/USDT','DOT/USDT','POL/USDT','LTC/USDT','BCH/USDT','ETC/USDT','ATOM/USDT','NEAR/USDT','APT/USDT','ARB/USDT','OP/USDT','SUI/USDT','INJ/USDT','RUNE/USDT','AAVE/USDT','MKR/USDT','UNI/USDT','FIL/USDT','HBAR/USDT','ICP/USDT','TON/USDT'];
if(kind==='hf30'){if(tfEl)tfEl.value='5m';if(lookbackEl)lookbackEl.value='1800';setSelectValues('research-symbols',default30);if(symbolEl&&!symbolEl.value.trim())symbolEl.value='BTC/USDT';renderResearchStatusCards();notify('已应用预设: 高频30币 (5m / 1800)');return;}
if(kind==='intraday'){if(tfEl)tfEl.value='1m';if(lookbackEl)lookbackEl.value='1200';setSelectValues('research-symbols',default30.slice(0,15));if(symbolEl)symbolEl.value='BTC/USDT';renderResearchStatusCards();notify('已应用预设: 盘中研究 (1m / 1200)');return;}
if(kind==='swing'){if(tfEl)tfEl.value='1h';if(lookbackEl)lookbackEl.value='1000';setSelectValues('research-symbols',default30);if(symbolEl)symbolEl.value='BTC/USDT';renderResearchStatusCards();notify('已应用预设: 波段研究 (1h / 1000)');return;}
renderResearchStatusCards();
}
function bindResearchPresets(){
const b1=document.getElementById('btn-research-preset-hf'),b2=document.getElementById('btn-research-preset-intraday'),b3=document.getElementById('btn-research-preset-swing');
if(b1)b1.onclick=()=>applyResearchPreset('hf30');
if(b2)b2.onclick=()=>applyResearchPreset('intraday');
if(b3)b3.onclick=()=>applyResearchPreset('swing');
}
function bindResearchSentiment(){
const ids=['btn-load-market-sentiment','btn-refresh-market-sentiment-panel'];
ids.forEach(id=>{
  const btn=document.getElementById(id);
  if(!btn)return;
  btn.onclick=()=>loadMarketSentimentDashboard();
});
}
function renderResearchQuickSummary(rows){const box=getResearchSummaryEl();if(!box)return;if(!rows?.length){box.innerHTML='<div class="list-item"><span>暂无摘要</span><span>-</span></div>';renderResearchStatusCards();return;}box.innerHTML=rows.map(r=>`<div class="list-item"><span>${esc(r.label||'-')}</span><span>${esc(String(r.value??'-'))}</span></div>`).join('');renderResearchStatusCards();}
function getResearchConclusionSummaryEl(){return document.getElementById('research-conclusion-summary');}
function getResearchConclusionBulletsEl(){return document.getElementById('research-conclusion-bullets');}
function renderResearchConclusionCard(){
if(window.workbenchState?.initialized&&typeof window.renderResearchConclusionCard==='function'&&window.renderResearchConclusionCard!==renderResearchConclusionCard)return window.renderResearchConclusionCard();
const summaryEl=getResearchConclusionSummaryEl(),bulletsEl=getResearchConclusionBulletsEl();
if(!summaryEl||!bulletsEl)return;
const factorData=(researchState.lastFactorLibrary&&!researchState.lastFactorLibrary.error)?researchState.lastFactorLibrary:null;
const multiData=(researchState.lastMultiAsset&&!researchState.lastMultiAsset.error)?researchState.lastMultiAsset:null;
const sentiment=researchState.lastSentiment&& !researchState.lastSentiment.error ? researchState.lastSentiment : null;
const analytics=(researchState.lastAnalytics&&!researchState.lastAnalytics.error)?researchState.lastAnalytics:null;
const onchain=(researchState.lastOnchain&&!researchState.lastOnchain.error)?researchState.lastOnchain:null;
if(!factorData&&!multiData&&!sentiment&&!analytics){
summaryEl.innerHTML='<div class="list-item"><span>状态</span><span>等待研究结果</span></div>';
bulletsEl.innerHTML='<div class="research-conclusion-empty">暂无结论。建议先运行“研究总览”，或至少执行“刷新因子库 + 多币种概览 + 市场情绪仪表盘”。</div>';
return;
}
const latest=factorData?.latest||{};
const factorMom=Number(latest.MOM??latest.momentum_fast??0);
const factorMkt=Number(latest.MKT??0);
const factorTrend=(Number.isFinite(factorMom)?factorMom:0)*0.65+(Number.isFinite(factorMkt)?factorMkt:0)*0.35;
const factorPoints=Number(factorData?.points||0);
const factorCount=Array.isArray(factorData?.factors)?factorData.factors.length:0;
const factorQuality=String(factorData?.universe_quality||'-');
const retiredExcluded=(Array.isArray(factorData?.retired_filter?.excluded_symbols)?factorData.retired_filter.excluded_symbols:[]);
const assets=Array.isArray(multiData?.assets)?multiData.assets:[];
const posCount=assets.filter(a=>Number(a?.return_pct||0)>0).length;
const breadth=assets.length?(posCount/assets.length):0;
const avgRet=assets.length?assets.reduce((s,a)=>s+Number(a?.return_pct||0),0)/assets.length:0;
const avgVol=assets.length?assets.reduce((s,a)=>s+Number(a?.volatility_pct||0),0)/assets.length:0;
const corrMap=multiData?.correlation||{};
const corrNames=Object.keys(corrMap||{});
let corrSum=0,corrN=0;
for(let i=0;i<corrNames.length;i++){for(let j=i+1;j<corrNames.length;j++){const v=Math.abs(Number(corrMap?.[corrNames[i]]?.[corrNames[j]]??0));if(Number.isFinite(v)){corrSum+=v;corrN++;}}}
const avgAbsCorr=corrN?corrSum/corrN:0;
const sentimentComposite=Number(sentiment?.composite_score??0);
const sentimentConfidence=Number(sentiment?.confidence??0);
const riskLevel=(analytics?.risk_level||analytics?.risk_dashboard?.risk_level||analytics?.risk_dashboard?.data?.risk_level||'').toString();
const whaleCount=Number(onchain?.whale_activity?.count||0);
const timeframe=getResearchTimeframe();
const rows=[
{label:'推荐策略',value:'计算中'},
{label:'研究口径',value:`${getResearchExchange()} / ${timeframe}`},
{label:'因子覆盖',value:`${factorCount||0} 因子 / ${factorPoints||0} 点`},
{label:'停更过滤',value:`${getResearchExcludeRetired()?'开启':'关闭'}${retiredExcluded.length?`（排除${retiredExcluded.length}）`:''}`},
{label:'市场广度',value:assets.length?`${posCount}/${assets.length} 上涨 (${(breadth*100).toFixed(0)}%)`:'未加载'},
{label:'情绪面',value:sentiment?`${sentiment.stance||'中性'} (${sentimentComposite.toFixed(3)} / ${sentimentConfidence.toFixed(2)})`:'未加载'},
];
let strategy='观望/轻仓';
let strategyTag='谨慎';
let horizon=(timeframe==='1m')?'5m-15m':(timeframe==='5m'?'15m-1h':timeframe);
let positionAdvice='基础仓位 20%-35%，等待更清晰信号';
const reasons=[];
if(factorData){reasons.push(`因子趋势偏向 ${(factorTrend>=0?'正':'负')}（MOM=${factorMom.toFixed(6)}, MKT=${factorMkt.toFixed(6)}）`);}
if(multiData){reasons.push(`多币种广度 ${(breadth*100).toFixed(0)}%，平均收益 ${avgRet.toFixed(2)}%，平均波动 ${avgVol.toFixed(2)}%`);}
if(corrN){reasons.push(`平均绝对相关性 ${avgAbsCorr.toFixed(3)}（越高越要控制总仓位）`);}
if(sentiment){reasons.push(`情绪面 ${sentiment.stance||'中性'}，置信度 ${sentimentConfidence.toFixed(2)}`);}
if(whaleCount>0){reasons.push(`链上巨鲸笔数 ${whaleCount}（短时冲击风险需留意）`);}

const highVol=avgVol>6;
const highCorr=avgAbsCorr>0.72;
const strongBull=(factorTrend>0.0005||breadth>=0.6||avgRet>0.8) && sentimentComposite>-0.2;
const strongBear=(factorTrend<-0.0005||breadth<=0.4||avgRet<-0.8) && sentimentComposite<0.2;
const noisyMinute=(timeframe==='1m'||timeframe.endsWith('s'));
if(strongBull && !highVol){
strategy=noisyMinute?'多因子顺势轮动（建议放大到5m/15m执行）':'多因子顺势轮动（偏多）';
strategyTag='进攻';
positionAdvice=highCorr?'基础仓位 25%-40%，分散仓位但降低总杠杆':'基础仓位 35%-60%，按得分分层建仓';
}else if(strongBear && !highVol){
strategy='多因子防守/合约空头（仅在可做空账户）';
strategyTag='防守';
positionAdvice=highCorr?'总风险预算收紧到 20%-30%，优先主流币空头或对冲':'可用 25%-45% 风险预算，优先强弱分化明显标的';
}else if(highVol || (Math.abs(factorTrend)<0.0002 && avgAbsCorr<0.55 && assets.length>=8)){
strategy='均值回归 / 区间交易（轻仓）';
strategyTag='震荡';
positionAdvice='基础仓位 15%-30%，严格止损，避免追涨杀跌';
}else{
strategy='观望或低频确认后再入场';
strategyTag='等待';
positionAdvice='先刷新情绪/微观结构确认，再决定是否切换到顺势或回归';
}
if(String(riskLevel).toLowerCase()==='high' || String(riskLevel).toLowerCase()==='critical'){
strategy='风控优先：降低仓位/停止新开仓';
strategyTag='风控';
positionAdvice='仅允许减仓和风险回收，暂停新增风险敞口';
}
rows[0].value=strategy;
rows.push({label:'建议执行周期',value:horizon});
rows.push({label:'仓位建议',value:positionAdvice});
summaryEl.innerHTML=rows.map(r=>`<div class="list-item"><span>${esc(r.label||'-')}</span><span>${esc(String(r.value??'-'))}</span></div>`).join('');
const bullets=[
{title:'结论',badge:strategyTag,body:strategy},
{title:'依据',badge:'规则汇总',body:reasons.filter(Boolean).join('；')||'暂无足够样本。'},
{title:'执行建议',badge:'风险预算',body:positionAdvice},
];
if(factorData?.warnings?.length){
bullets.push({title:'数据提醒',badge:'注意',body:String(factorData.warnings[0])});
}
if(retiredExcluded.length){
bullets.push({title:'样本过滤',badge:'已排除',body:`已按本地覆盖审计结果排除停更/退市币种：${retiredExcluded.join(', ')}`});
}
bulletsEl.innerHTML=bullets.map(item=>`<div class="research-conclusion-item"><div class="title"><span>${esc(item.title)}</span><span class="status-badge">${esc(item.badge)}</span></div><div class="body">${esc(item.body)}</div></div>`).join('');
renderResearchStatusCards();
}
function downloadTextFile(filename,text,type='text/plain;charset=utf-8'){try{const blob=new Blob([text],{type});const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=filename;document.body.appendChild(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove();},0);}catch(e){notify(`导出失败: ${e.message}`,true);}}
function getFactorTableSearch(){return (document.getElementById('factor-score-search')?.value||'').trim().toUpperCase();}
function getFactorTableSort(){return document.getElementById('factor-score-sort')?.value||'score_desc';}
function getFactorTopN(){return Math.max(10,Math.min(200,Number(document.getElementById('factor-score-topn')?.value||80)));}
function _factorSortValue(row,key){const v=Number(row?.[key]??0);return Number.isFinite(v)?v:0;}
function getFilteredSortedFactorRows(data){
const rows=[...(data?.asset_scores||[])];
const terms=getFactorTableSearch().split(/[\s,，、;；]+/).filter(Boolean);
let out=rows.filter(r=>!terms.length||terms.some(term=>String(r?.symbol||'').toUpperCase().includes(term)));
const sortKey=(getFactorTableSort()||'score_desc');
const field=sortKey.slice(0,sortKey.lastIndexOf('_')),dirRaw=sortKey.split('_').at(-1);
const dir=(dirRaw||'desc')==='asc'?1:-1;
out.sort((a,b)=>{
const missing=r=>r[field]==null||!Number.isFinite(Number(r[field]));
if(missing(a)!==missing(b))return missing(a)?1:-1;
const av=_factorSortValue(a,field||'score'),bv=_factorSortValue(b,field||'score');
if(av===bv)return String(a?.symbol||'').localeCompare(String(b?.symbol||''));
return (av-bv)*dir;
});
return out.slice(0,getFactorTopN());
}
function hasFactorLibraryContent(data){
if(!data||typeof data!=='object')return false;
return Boolean((Array.isArray(data?.factors)&&data.factors.length)||Object.keys(data?.latest||{}).length||(Array.isArray(data?.asset_scores)&&data.asset_scores.length)||(Array.isArray(data?.series)&&data.series.length)||Number(data?.points||0)>0);
}
function hasFamaContent(data){
if(!data||typeof data!=='object')return false;
return Boolean((Array.isArray(data?.series)&&data.series.length)||Number(data?.points||0)>0||Object.values(data?.latest||{}).some(v=>Math.abs(Number(v||0))>0));
}
function hasOnchainContent(data){
if(!data||typeof data!=='object')return false;
return Boolean((Array.isArray(data?.defi_tvl?.series)&&data.defi_tvl.series.length)||(Array.isArray(data?.whale_activity?.transactions)&&data.whale_activity.transactions.length)||Math.abs(Number(data?.defi_tvl?.latest_tvl||0))>0||Number(data?.whale_activity?.count||0)>0||Number(data?.premium_external?.summary?.cached_sources||0)>0);
}
function isResearchAsyncPending(data,kind='generic'){
if(!data||typeof data!=='object')return false;
const mode=String(data?.served_mode||'').toLowerCase();
const msg=[String(data?.error||''),...(Array.isArray(data?.warnings)?data.warnings:[])].join(' ');
const modePending=['fallback','bootstrap','loading','background','cache_refresh'].includes(mode)||data?.refreshing===true;
const textPending=/后台|预热|加载中|refresh|warming/i.test(msg);
if(kind==='factor_library')return !hasFactorLibraryContent(data)&&(modePending||textPending);
if(kind==='fama')return !hasFamaContent(data)&&(modePending||textPending);
if(kind==='onchain')return !hasOnchainContent(data)&&(modePending||textPending);
return modePending||textPending;
}
function clearResearchPendingTimer(kind){
const timer=researchState.pendingTimers?.[kind];
if(timer){clearTimeout(timer);delete researchState.pendingTimers[kind];}
}
function queueResearchPendingRefresh(kind,loader,delayMs=3000){
if(typeof loader!=='function')return;
clearResearchPendingTimer(kind);
researchState.pendingTimers[kind]=setTimeout(()=>{Promise.resolve().then(loader).catch(()=>{});},Math.max(1200,Number(delayMs||3000)));
}
function pendingResearchNote(data,fallback='后台计算中'){
if(!data||typeof data!=='object')return fallback;
return String(data?.error||((Array.isArray(data?.warnings)&&data.warnings[0])||fallback));
}
function renderFactorCorrelationHeatmap(data){renderResearchCorrelation('factor-corr-chart',data,data?.factors);}
function renderMultiAssetCorrelationHeatmap(data){renderResearchCorrelation('multi-asset-corr-chart',data);}
function renderResearchCorrelation(id,data,order){
  const el=document.getElementById(id);if(!el)return;
  const corr=data?.correlation||{};
  const keys=(Array.isArray(order)&&order.length?order:Object.keys(corr)).filter(k=>corr[k]&&typeof corr[k]==='object');
  clearPlotlyHost(el);
  if(!keys.length||typeof Plotly==='undefined'){
    el.textContent=keys.length?'图表库未加载':'暂无相关性数据';return;
  }
  preparePlotlyHost(el);
  const z=keys.map(r=>keys.map(c=>hasFiniteScore(corr[r][c])?Number(corr[r][c]):null));
  const axis={type:'category',tickmode:'array',tickvals:keys,ticktext:keys.map(k=>String(k).replace(/\/USDT$/,'')),
    tickfont:{size:10},automargin:true,showgrid:false};
  const gap=keys.length>32?0:1;
  Plotly.react(el,[{type:'heatmap',x:keys,y:keys,z,zmin:-1,zmax:1,xgap:gap,ygap:gap,hoverongaps:false,
    colorscale:[[0,MarketDisplay.color('negative-deep')],[.5,MarketDisplay.color('surface-raised')],[1,MarketDisplay.color('positive-deep')]],
    colorbar:{thickness:9,xpad:4,ypad:0,tickvals:[-1,0,1]},
    hovertemplate:'%{y} × %{x}<br>相关系数 %{z:.3f}<extra></extra>'}],MarketDisplay.chartLayout({
    margin:{l:50,r:12,t:10,b:46},xaxis:{...axis,tickangle:keys.length>12?-65:-35},yaxis:{...axis,autorange:'reversed'},
  }),{responsive:true,displaylogo:false});
  schedulePlotlyResize(document.getElementById('research')||document);
}
function renderMultiAssetPanel(data){
researchState.lastMultiAsset=data&&typeof data==='object'?data:null;
const summary=document.getElementById('multi-asset-summary');
const tbody=document.getElementById('multi-asset-tbody');
if(summary)summary.innerHTML='<div class="list-item"><span>加载中...</span><span>-</span></div>';
if(tbody)tbody.innerHTML='<tr><td colspan="6">加载中...</td></tr>';
if(!data||data.error){
const msg=data?.error||'多币种概览加载失败';
if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
if(tbody)tbody.innerHTML=`<tr><td colspan="6">${esc(msg)}</td></tr>`;
const corrEl=document.getElementById('multi-asset-corr-chart');if(corrEl){clearPlotlyHost(corrEl);corrEl.innerHTML='<div class="list-item">暂无多币种收益相关性矩阵</div>';}
renderResearchConclusionCard();
return;
}
const rows=Array.isArray(data?.assets)?data.assets:[];
const ranked=rows.filter(r=>hasFiniteScore(r.return_pct)).sort((a,b)=>Number(b.return_pct)-Number(a.return_pct));
const performanceLabel=r=>r?`${esc(r.symbol)} ${Number(r.return_pct).toFixed(2)}%`:'--';
const averageLabel=field=>{
  const values=rows.map(r=>r[field]).filter(hasFiniteScore);
  return values.length?`${(values.reduce((total,v)=>total+Number(v),0)/values.length).toFixed(2)}%`:'--';
};
const corrMap=data?.correlation||{},corrNames=Object.keys(corrMap||{});
let avgAbsCorr=0,corrPairs=0;
for(let i=0;i<corrNames.length;i++){for(let j=i+1;j<corrNames.length;j++){
  const value=corrMap[corrNames[i]]?.[corrNames[j]];
  if(hasFiniteScore(value)){avgAbsCorr+=Math.abs(Number(value));corrPairs++;}
}}
if(summary){
summary.innerHTML=`<div class="list-item"><span>币种数量 / 周期</span><span>${Number(data?.count||rows.length)} / ${esc(data?.timeframe||'-')}</span></div>
  <div class="list-item"><span>平均收益 / 平均波动</span><span>${averageLabel('return_pct')} / ${averageLabel('volatility_pct')}</span></div>
  <div class="list-item"><span>最佳 / 最差</span><span>${performanceLabel(ranked[0])} / ${performanceLabel(ranked.at(-1))}</span></div>
  <div class="list-item"><span>平均绝对相关性</span><span>${corrPairs?(avgAbsCorr/corrPairs).toFixed(3):'--'}</span></div>`;
}
renderAssetRows(rows);
renderMultiAssetCorrelationHeatmap(data);
renderResearchConclusionCard();
}
function researchNumber(value,digits=2,tone=false){
  if(value==null||value===''||!Number.isFinite(Number(value)))return '—';
  const n=Number(value),label=n.toLocaleString('en-US',{maximumFractionDigits:digits,minimumFractionDigits:digits});
  return `<span class="${tone&&n!==0?(n>0?'positive':'negative'):''}" title="${n}">${label}</span>`;
}
function renderAssetRows(rows){
  const body=document.getElementById('multi-asset-tbody');if(!body)return;
  const key=document.getElementById('rw-asset-sort')?.value||'return_pct';
  const rank=r=>r[key]==null||!Number.isFinite(Number(r[key]))?-Infinity:key==='max_drawdown_pct'?Math.abs(r[key]):Number(r[key]);
  body.innerHTML=rows.length?[...rows].sort((a,b)=>rank(b)-rank(a)).map(r=>`<tr><td>${esc(r.symbol||'-')}</td><td>${researchNumber(r.return_pct,2,true)}</td><td>${researchNumber(r.volatility_pct)}</td><td>${researchNumber(r.max_drawdown_pct)}</td><td>${researchNumber(r.avg_volume)}</td><td>${MarketDisplay.priceMarkup(r.last)}</td></tr>`).join(''):'<tr><td colspan="6">暂无多币种数据</td></tr>';
}
function renderFamaChart(data){
const el=document.getElementById('fama-factor-chart');
if(!el||typeof Plotly==='undefined')return;
const rows=Array.isArray(data?.series)?data.series:[];
if(!rows.length){el.innerHTML='<div class="list-item">暂无 Fama 因子图</div>';return;}
clearPlotlyHost(el);
preparePlotlyHost(el);
const x=rows.map(r=>r.timestamp);
const traces=[
  {key:'MKT',name:'MKT',color:'#4da3ff'},
  {key:'MOM',name:'MOM',color:'#20bf78'},
  {key:'SMB',name:'SMB',color:'#ffd166'},
  {key:'HML',name:'HML',color:'#f87171'},
].map(item=>({
  type:'scatter',
  mode:'lines',
  x,
  y:rows.map(r=>{const v=r?.[item.key]??r?.[item.key.toLowerCase()];return hasFiniteScore(v)?Number(v):null;}),
  name:item.name,
  line:{width:2,color:item.color},
}));
Plotly.react(el,traces,MarketDisplay.curveLayout({
  margin:{l:48,r:20,t:35,b:32},xaxis:plotlyTimeAxis(),yaxis:{zeroline:true},
  legend:{orientation:'h',y:1.04,yanchor:'bottom'}
},el),{responsive:true,displaylogo:false});
schedulePlotlyResize(document.getElementById('research')||document);
}
function renderFamaPanel(data){
const prevGood=hasFamaContent(researchState.lastFama)?researchState.lastFama:null;
const pending=isResearchAsyncPending(data,'fama');
const renderData=pending&&prevGood?prevGood:data;
if(hasFamaContent(data)||(!pending&&data&&typeof data==='object'&&!data.error))researchState.lastFama=data;
const summary=document.getElementById('fama-factor-summary');
const tbody=document.getElementById('fama-factor-tbody');
if(summary)summary.innerHTML='<div class="list-item"><span>加载中...</span><span>-</span></div>';
if(tbody)tbody.innerHTML='<tr><td colspan="5">加载中...</td></tr>';
if(pending&&!hasFamaContent(renderData)){
  const msg=pendingResearchNote(data,'Fama 因子正在后台计算');
  if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>预热中</span></div>`;
  if(tbody)tbody.innerHTML='<tr><td colspan="5">后台计算中，稍后自动补齐</td></tr>';
  const chart=document.getElementById('fama-factor-chart');if(chart){clearPlotlyHost(chart);chart.innerHTML='<div class="list-item">Fama 因子正在后台计算</div>';}
  renderResearchStatusCards();
  return;
}
if(!renderData||renderData.error){
  const msg=data?.error||'Fama 因子加载失败';
  if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
  if(tbody)tbody.innerHTML=`<tr><td colspan="5">${esc(msg)}</td></tr>`;
  const chart=document.getElementById('fama-factor-chart');if(chart){clearPlotlyHost(chart);chart.innerHTML='<div class="list-item">暂无 Fama 因子图</div>';}
  renderResearchStatusCards();
  return;
}
const latest=renderData?.latest||{};
const universe=Number(renderData?.universe_size||0);
const points=Number(renderData?.points||0);
const quality=String(renderData?.universe_quality||'-');
if(summary){
  summary.innerHTML=`
  <div class="list-item"><span>样本点 / 币种数</span><span>${points} / ${universe}</span></div>
  <div class="list-item"><span>MKT / MOM</span><span>${Number(latest?.MKT||0).toFixed(6)} / ${Number(latest?.MOM||0).toFixed(6)}</span></div>
  <div class="list-item"><span>SMB / HML</span><span>${Number(latest?.SMB||0).toFixed(6)} / ${Number(latest?.HML||0).toFixed(6)}</span></div>
  <div class="list-item"><span>质量</span><span>${esc(quality)}${pending?` | ${esc(pendingResearchNote(data,'后台刷新中'))}`:(renderData?.warnings?.length?` | ${esc(String(renderData.warnings[0]))}`:'')}</span></div>`;
}
const rows=(Array.isArray(renderData?.series)?renderData.series:[]).slice(-12).reverse();
if(tbody){
  tbody.innerHTML=rows.length?rows.map(r=>`<tr><td>${esc(fmtAxisDateTime(r.timestamp))}</td><td>${Number(r?.MKT||0).toFixed(6)}</td><td>${Number(r?.SMB||0).toFixed(6)}</td><td>${Number(r?.HML||0).toFixed(6)}</td><td>${Number(r?.MOM||0).toFixed(6)}</td></tr>`).join(''):'<tr><td colspan="5">暂无数据</td></tr>';
}
renderFamaChart(renderData);
renderResearchStatusCards();
}
function renderOnchainChart(data){
const el=document.getElementById('onchain-overview-chart');
if(!el||typeof Plotly==='undefined')return;
const series=Array.isArray(data?.defi_tvl?.series)?data.defi_tvl.series:[];
const whales=Array.isArray(data?.whale_activity?.transactions)?data.whale_activity.transactions:[];
const split=series.length>0&&whales.length>0;
el.classList.toggle('has-whales',split);
if(!series.length && !whales.length){clearPlotlyHost(el);el.innerHTML='<div class="list-item">暂无链上图表数据</div>';return;}
clearPlotlyHost(el);
preparePlotlyHost(el);
const traces=[];
if(series.length){
  traces.push({
    type:'scatter',
    mode:'lines',
    x:series.map(r=>r.timestamp),
    y:series.map(r=>hasFiniteScore(r?.tvl)?Number(r.tvl):null),
    name:'TVL',
    line:{width:2,color:'#4da3ff'},
    hovertemplate:'%{x|%m-%d %H:%M}<br>TVL $%{y:,.0f}<extra></extra>',
  });
}
if(whales.length){
  const top=whales.slice(0,8).reverse();
  traces.push({
    type:'bar',
    orientation:'h',
    x:top.map(r=>Number(r?.btc||0)),
    y:top.map((r,i)=>`${top.length-i} · ${String(r?.hash||'').slice(0,9)}`),
    hovertemplate:'%{y}<br>%{x:,.3f} BTC<extra></extra>',
    name:'巨鲸BTC',
    marker:{color:'#20bf78',opacity:0.72},
    xaxis:split?'x2':'x',
    yaxis:split?'y2':'y',
  });
}
const amounts={rangemode:'tozero',ticksuffix:' BTC',nticks:4,automargin:true};
const transfers={type:'category',automargin:true,showgrid:false,tickfont:{size:10}};
Plotly.react(el,traces,MarketDisplay.chartLayout({
  margin:{l:44,r:24,t:34,b:28},showlegend:true,
  xaxis:series.length?plotlyTimeAxis({nticks:4,showgrid:false,automargin:true}):amounts,
  yaxis:series.length?{domain:split?[.59,1]:[0,1],tickprefix:'$',automargin:true}:transfers,
  ...(split?{xaxis2:{...amounts,anchor:'y2'},yaxis2:{...transfers,anchor:'x2',domain:[0,.42]}}:{}),
  legend:{orientation:'h',y:1.04,yanchor:'bottom'}
}),{responsive:true,displaylogo:false});
schedulePlotlyResize(document.getElementById('research')||document);
}
function getOnchainStatusLine(data){
const status=data?.component_status||{};
const labels=[
  ['exchange_flow_proxy','流向'],
  ['defi_tvl','TVL'],
  ['whale_activity','巨鲸'],
  ['funding_rate_multi_source','Funding'],
  ['fear_greed_index','情绪'],
  ['premium_external','高级源'],
];
const parts=[];
for(const [key,label] of labels){
  const item=status?.[key];
  if(!item)continue;
  parts.push(`${label}:${item?.status==='ok'?'正常':'降级'}`);
}
return parts.join(' | ')||'组件状态未知';
}
async function loadOnchainOverviewPanel({refresh=false,quiet=false,showLoading=true,timeoutMs=12000}={}){
const revision=window.workbenchState?.revision;
const out=getResearchOutputEl();
if(showLoading)setResearchMiniPanelLoading('onchain');
try{
  const d=await api(`/data/onchain/overview?exchange=${encodeURIComponent(getResearchExchange())}&symbol=${encodeURIComponent(getResearchSymbol())}&whale_threshold_btc=10&chain=auto&refresh=${refresh?'true':'false'}`,{timeoutMs});
  if(revision!==window.workbenchState?.revision)return;
  renderOnchainPanel(d);
  if(out&&!quiet)out.textContent=JSON.stringify(d,null,2);
  if(isResearchAsyncPending(d,'onchain')||d?.refreshing&&(!d?.cached||d?.served_mode==='bootstrap')){
    queueResearchPendingRefresh('onchain',()=>loadOnchainOverviewPanel({refresh:false,quiet:true,showLoading:false,timeoutMs}),3000);
  }
  if(!quiet)notify(d?.served_mode==='bootstrap'?'链上概览正在后台预热，面板会自动补全':d?.cached&&d?.refreshing?'链上概览已显示缓存并在后台刷新':'链上概览已更新');
  return d;
}catch(e){
  if(revision!==window.workbenchState?.revision)return;
  renderOnchainPanel({error:e.message});
  if(out&&!quiet)out.textContent=`链上概览失败: ${e.message}`;
  if(!quiet)notify(`链上概览失败: ${e.message}`,true);
  return {error:e.message};
}
}
function renderOnchainPanel(data){
const prevGood=hasOnchainContent(researchState.lastOnchain)?researchState.lastOnchain:null;
const pending=isResearchAsyncPending(data,'onchain');
const renderData=pending&&prevGood?prevGood:data;
if(hasOnchainContent(data)||(!pending&&data&&typeof data==='object'&&!data.error))researchState.lastOnchain=data;
const summary=document.getElementById('onchain-overview-summary');
const externalSummary=document.getElementById('external-info-summary');
const tbody=document.getElementById('onchain-whale-tbody');
if(summary)summary.innerHTML='<div class="list-item"><span>加载中...</span><span>-</span></div>';
if(externalSummary)externalSummary.innerHTML='<div class="list-item"><span>加载中...</span><span>-</span></div>';
if(tbody)tbody.innerHTML='<tr><td colspan="4">加载中...</td></tr>';
if(pending&&!hasOnchainContent(renderData)){
  const msg=pendingResearchNote(data,'链上面板正在后台预热');
  if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>预热中</span></div>`;
  if(externalSummary)externalSummary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>预热中</span></div>`;
  if(tbody)tbody.innerHTML='<tr><td colspan="4">后台补拉链上数据中，稍后自动更新</td></tr>';
  const chart=document.getElementById('onchain-overview-chart');if(chart){clearPlotlyHost(chart);chart.innerHTML='<div class="list-item">链上图表正在后台加载</div>';}
  renderResearchConclusionCard();
  return;
}
if(!renderData||renderData.error){
  const msg=data?.error||'链上概览加载失败';
  if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
  if(externalSummary)externalSummary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
  if(tbody)tbody.innerHTML=`<tr><td colspan="4">${esc(msg)}</td></tr>`;
  const chart=document.getElementById('onchain-overview-chart');if(chart){clearPlotlyHost(chart);chart.innerHTML='<div class="list-item">暂无链上图表数据</div>';}
  renderResearchConclusionCard();
  return;
}
const flow=Number(renderData?.exchange_flow_proxy?.imbalance ?? 0);
const tvl=renderData?.defi_tvl||{};
const whales=renderData?.whale_activity||{};
const fundingMulti=renderData?.funding_rate_multi_source||{};
const fundingCount=Number(fundingMulti?.count||0);
const fundingMeanPct=Number(fundingMulti?.mean_rate_pct);
const fundingSpreadPct=Number(fundingMulti?.spread_rate_pct);
const fearGreed=renderData?.fear_greed_index||{};
const fearGreedValue=Number(fearGreed?.value);
const fearGreedOk=!!fearGreed?.available&&Number.isFinite(fearGreedValue);
const premiumExternal=renderData?.premium_external||{};
const premiumSummary=premiumExternal?.summary||{};
const premiumSources=premiumExternal?.sources||{};
const premiumTotal=Number(premiumSummary?.total_sources||Object.keys(premiumSources||{}).length||0);
const premiumCached=Number(premiumSummary?.cached_sources||0);
const premiumConfigured=Number(premiumSummary?.configured_keys||0);
const premiumActive=Array.isArray(premiumSummary?.active_sources)?premiumSummary.active_sources:Object.keys(premiumSources||{}).filter(k=>premiumSources?.[k]?.has_cached_data);
const premiumLine1=premiumTotal>0?`高级源 ${premiumCached}/${premiumTotal} 已缓存 | Key ${premiumConfigured}`:'高级源未配置';
const premiumLine2=premiumActive.length?`活跃 ${premiumActive.slice(0,4).join(' / ')}`:(premiumConfigured>0?'等待首轮采集':'未配置付费源');
const servedMode=renderData?.served_mode==='cache_refresh'?'缓存+后台刷新':renderData?.served_mode==='cache'?'缓存':'实时';
const generatedAt=renderData?.generated_at?fmtDateTime(renderData.generated_at):'--';
const cacheAgeSec=Number(renderData?.cache_age_sec||0);
const statusLine=getOnchainStatusLine(renderData);
const statusParts=String(statusLine||'').split('|').map(x=>x.trim()).filter(Boolean);
const statusLine1=statusParts.slice(0,2).join(' | ');
const statusLine2=statusParts.slice(2,4).join(' | ');
const statusLine3=[statusParts.slice(4).join(' | '),renderData?.cached?`${cacheAgeSec.toFixed(1)}s`:null,pending?pendingResearchNote(data,'后台刷新中'):null].filter(Boolean).join(' | ');
const fundingLine1=fundingCount>0?`${fundingCount}源 | 均值 ${Number.isFinite(fundingMeanPct)?fundingMeanPct.toFixed(4)+'%':'--'}`:'暂无可用数据';
const fundingLine2=fundingCount>0?`分歧 ${Number.isFinite(fundingSpreadPct)?fundingSpreadPct.toFixed(4)+'%':'--'}`:'';
if(summary){
  summary.innerHTML=`
  <div class="list-item"><span>链 / 观察窗口</span>${formatMetricLines([`${tvl?.chain||renderData?.chain_context?.display_name||'Auto'} / ${Number(renderData?.window_hours||0)}h`])}</div>
  <div class="list-item"><span>最新 TVL</span>${formatMetricLines([`${fmtCompactUsd(tvl?.latest_tvl)} | 1d ${Number(tvl?.change_1d_pct||0).toFixed(2)}%`])}</div>
  <div class="list-item"><span>7d 变化 / 交易所流向</span>${formatMetricLines([`${Number(tvl?.change_7d_pct||0).toFixed(2)}% / ${flow.toFixed(4)}`])}</div>
  <div class="list-item"><span>巨鲸数量</span>${formatMetricLines([`${Number(whales?.count||0)} 笔`,`阈值 ${Number(whales?.threshold_btc||0)} BTC`])}</div>
  <div class="list-item"><span>多所 Funding</span>${formatMetricLines([fundingLine1,fundingLine2])}</div>
  <div class="list-item"><span>恐慌贪婪指数</span>${formatMetricLines([fearGreedOk?`${fearGreedValue} (${(typeof window.formatFearGreedClassification==='function'?window.formatFearGreedClassification(fearGreed?.classification):fearGreed?.classification)||'-'})`:'暂无可用数据',fearGreedOk?`信号 ${(typeof window.formatFearGreedSignal==='function'?window.formatFearGreedSignal(fearGreed?.signal):fearGreed?.signal)||'观望'}`:''])}</div>
  <div class="list-item"><span>高级源快照</span>${formatMetricLines([premiumLine1,premiumLine2])}</div>
  <div class="list-item"><span>返回方式 / 生成时间</span>${formatMetricLines([servedMode,generatedAt])}</div>
  <div class="list-item"><span>组件状态</span>${formatMetricLines([statusLine1,statusLine2,statusLine3])}</div>`;
}
if(externalSummary){
  externalSummary.innerHTML=`
  <div class="list-item"><span>外生资金</span>${formatMetricLines([fundingLine1,fundingLine2])}</div>
  <div class="list-item"><span>风险情绪</span>${formatMetricLines([fearGreedOk?`${fearGreedValue} (${(typeof window.formatFearGreedClassification==='function'?window.formatFearGreedClassification(fearGreed?.classification):fearGreed?.classification)||'-'})`:'暂无可用数据',fearGreedOk?`信号 ${(typeof window.formatFearGreedSignal==='function'?window.formatFearGreedSignal(fearGreed?.signal):fearGreed?.signal)||'观望'}`:''])}</div>
  <div class="list-item"><span>高级源快照</span>${formatMetricLines([premiumLine1,premiumLine2])}</div>
  <div class="list-item"><span>返回模式</span>${formatMetricLines([servedMode,generatedAt])}</div>
  <div class="list-item"><span>组件健康</span>${formatMetricLines([statusLine1,statusLine2,statusLine3])}</div>`;
}
const txRows=(Array.isArray(whales?.transactions)?whales.transactions:[]).slice(0,24);
if(tbody){
  tbody.innerHTML=txRows.length?txRows.map(r=>`<tr><td>${esc(fmtDateTime(r?.timestamp))}</td><td>${Number(r?.btc||0).toFixed(3)}</td><td>${fmtCompactUsd(r?.usd_estimate)}</td><td title="${esc(r?.hash||'')}">${esc(String(r?.hash||'').slice(0,14) || '--')}</td></tr>`).join(''):'<tr><td colspan="4">暂无巨鲸转账</td></tr>';
}
renderOnchainChart(renderData);
renderResearchConclusionCard();
}
function setResearchMiniPanelLoading(kind='fama'){
const map={
  fama:{summary:'fama-factor-summary',tbody:'fama-factor-tbody',colspan:5,chart:'fama-factor-chart'},
  onchain:{summary:'onchain-overview-summary',tbody:'onchain-whale-tbody',colspan:4,chart:'onchain-overview-chart'},
};
const cfg=map[kind];
if(!cfg)return;
const summary=document.getElementById(cfg.summary);
const tbody=document.getElementById(cfg.tbody);
const chart=document.getElementById(cfg.chart);
if(summary)summary.innerHTML='<div class="list-item"><span>加载中...</span><span>请稍候</span></div>';
if(tbody)tbody.innerHTML=`<tr><td colspan="${cfg.colspan}">加载中...</td></tr>`;
if(chart)chart.innerHTML='<div class="list-item">加载中...</div>';
}
async function loadFamaPanelWithAutoRefresh({quiet=false,attempt=0,timeoutMs=30000}={}){
const syms=getResearchSymbols();
if(!syms.includes('ADA/USDT'))syms.push('ADA/USDT');
const d=await api(`/data/factors/fama?exchange=${encodeURIComponent(getResearchExchange())}&symbols=${encodeURIComponent(syms.join(','))}&timeframe=${encodeURIComponent(getResearchTimeframe())}&lookback=${Math.min(2400,getResearchLookback())}&exclude_retired=${getResearchExcludeRetired()?'true':'false'}`,{timeoutMs});
renderFamaPanel(d);
if(isResearchAsyncPending(d,'fama')&&attempt<4){
  queueResearchPendingRefresh('fama',()=>loadFamaPanelWithAutoRefresh({quiet:true,attempt:attempt+1,timeoutMs:Math.max(timeoutMs,20000)}),2800+(attempt*1200));
}else{
  clearResearchPendingTimer('fama');
}
if(!quiet){
  renderResearchQuickSummary([{label:'Fama样本点',value:Number(d?.points||0)},{label:'MKT',value:Number(d?.latest?.MKT||0).toFixed(6)},{label:'MOM',value:Number(d?.latest?.MOM||0).toFixed(6)}]);
}
return d;
}
async function loadFactorLibraryWithAutoRefresh({quiet=false,attempt=0}={}){
const syms=getResearchSymbols();
['ADA/USDT','TRX/USDT','LINK/USDT'].forEach(x=>{if(!syms.includes(x))syms.push(x);});
const tf=getResearchTimeframe();
const factorLookback=getFactorLookbackForTimeframe(tf,getResearchLookback());
const factorTimeoutMs=getFactorApiTimeoutMs(tf,syms.length);
const d=await api(`/data/factors/library?exchange=${encodeURIComponent(getResearchExchange())}&symbols=${encodeURIComponent(syms.join(','))}&timeframe=${encodeURIComponent(tf)}&lookback=${factorLookback}&quantile=0.3&series_limit=500&exclude_retired=${getResearchExcludeRetired()?'true':'false'}`,{timeoutMs:factorTimeoutMs});
renderFactorLibraryPanel(d);
if(isResearchAsyncPending(d,'factor_library')&&attempt<4){
  queueResearchPendingRefresh('factor_library',()=>loadFactorLibraryWithAutoRefresh({quiet:true,attempt:attempt+1}),3200+(attempt*1400));
}else{
  clearResearchPendingTimer('factor_library');
}
if(!quiet){
  renderResearchQuickSummary([{label:'因子数量',value:(d?.factors||[]).length},{label:'覆盖币种',value:(d?.symbols_used||[]).length},{label:'已排除',value:Number(d?.retired_filter?.excluded_symbols?.length||0)},{label:'有效时间点',value:Number(d?.points||0)},{label:'质量',value:d?.universe_quality||'-'}]);
}
return d;
}
function exportFactorLibrary(kind='json'){
const data=researchState.lastFactorLibrary;
if(!data||data.error){notify('请先加载因子库',true);return;}
const stamp=new Date().toISOString().replace(/[:.]/g,'-');
if(kind==='json'){downloadTextFile(`factor_library_${stamp}.json`,JSON.stringify(data,null,2),'application/json;charset=utf-8');return;}
if(kind==='csv'){
const rows=getFilteredSortedFactorRows(data);
const cols=['symbol','score','momentum','value','quality','low_vol','liquidity','low_beta','size'];
const head=cols.join(',');
const body=rows.map(r=>cols.map(c=>{const v=r?.[c]??'';const s=String(v);return /[",\n]/.test(s)?`"${s.replace(/"/g,'""')}"`:s;}).join(',')).join('\n');
downloadTextFile(`factor_scores_${stamp}.csv`,`${head}\n${body}`,'text/csv;charset=utf-8');
return;
}
const corrKeys=(data?.factors||[]);const topRows=getFilteredSortedFactorRows(data).slice(0,20);
const lines=[
`# 因子库报告`,
`生成时间: ${fmtDateTime(new Date())}`,
`交易所/周期: ${data.exchange||'-'} / ${data.timeframe||'-'}`,
`覆盖币种: ${(data.symbols_used||[]).length}`,
`样本点: ${Number(data.points||0)}`,
`因子: ${(data.factors||[]).join(', ')}`,
``,
`## 因子最新值`,
...Object.keys(data.latest||{}).map(k=>`- ${k}: latest=${Number(data.latest[k]||0).toFixed(6)} mean24=${Number((data.mean_24||{})[k]||0).toFixed(6)} std24=${Number((data.std_24||{})[k]||0).toFixed(6)}`),
``,
`## 资产打分 Top20（当前筛选）`,
`| symbol | score | momentum | value | quality | low_vol | liquidity | low_beta | size |`,
`|---|---:|---:|---:|---:|---:|---:|---:|---:|`,
...topRows.map(r=>`| ${r.symbol||'-'} | ${Number(r.score||0).toFixed(6)} | ${Number(r.momentum||0).toFixed(6)} | ${Number(r.value||0).toFixed(6)} | ${Number(r.quality||0).toFixed(6)} | ${Number(r.low_vol||0).toFixed(6)} | ${Number(r.liquidity||0).toFixed(6)} | ${Number(r.low_beta||0).toFixed(6)} | ${Number(r.size||0).toFixed(6)} |`),
``,
`## 因子相关性（摘要）`,
...corrKeys.slice(0,12).map(k=>{const row=data?.correlation?.[k]||{};const peers=corrKeys.filter(x=>x!==k).map(x=>({k:x,v:Number(row?.[x]??0)})).sort((a,b)=>Math.abs(b.v)-Math.abs(a.v)).slice(0,3);return `- ${k}: ${peers.map(p=>`${p.k}=${p.v.toFixed(3)}`).join(', ')}`;})
];
downloadTextFile(`factor_report_${stamp}.md`,lines.join('\n'),'text/markdown;charset=utf-8');
}
function renderFactorScoreRows(data){
  const body=document.getElementById('factor-scores-tbody');if(!body)return;
  const rows=getFilteredSortedFactorRows(data);
  const fields=['score','momentum','value','quality','low_vol','liquidity','low_beta','size'];
  const count=document.getElementById('rw-factor-count');
  if(count)count.textContent=`${rows.length} / ${data.asset_scores?.length||0} 个币种`;
  body.innerHTML=rows.length?rows.map(r=>`<tr><td>${esc(r.symbol||'-')}</td>${fields.map(key=>`<td>${researchNumber(r[key],3,key==='score')}</td>`).join('')}</tr>`).join(''):
    `<tr><td colspan="9">${getFactorTableSearch()?'没有匹配的币种':'暂无币种打分'}</td></tr>`;
}
function rerenderFactorLibraryFromCache(){if(researchState.lastFactorLibrary&&!researchState.lastFactorLibrary.error)renderFactorScoreRows(researchState.lastFactorLibrary);}
function renderFactorLibraryPanel(data){
const summary=document.getElementById('factor-library-summary'),grid=document.getElementById('factor-library-grid'),tbody=document.getElementById('factor-scores-tbody');
if(summary)summary.innerHTML='<div class="list-item"><span>加载中...</span><span>-</span></div>';
if(grid)grid.innerHTML='';
if(tbody)tbody.innerHTML='<tr><td colspan="9">加载中...</td></tr>';
const prevGood=hasFactorLibraryContent(researchState.lastFactorLibrary)?researchState.lastFactorLibrary:null;
const pending=isResearchAsyncPending(data,'factor_library');
const renderData=pending&&prevGood?prevGood:data;
if(hasFactorLibraryContent(data)||(!pending&&data&&typeof data==='object'&&!data.error))researchState.lastFactorLibrary=data;
if(pending&&!hasFactorLibraryContent(renderData)){
const msg=pendingResearchNote(data,'因子库正在后台计算');
if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>预热中</span></div>`;
if(grid)grid.innerHTML='<div class="list-item">因子卡片正在后台生成</div>';
if(tbody)tbody.innerHTML='<tr><td colspan="9">后台计算中，稍后自动补齐打分表</td></tr>';
const corr=document.getElementById('factor-corr-chart');if(corr){clearPlotlyHost(corr);corr.innerHTML='<div class="list-item">因子相关性矩阵正在后台生成</div>';}
renderResearchConclusionCard();
return;
}
if(!renderData||renderData.error){
const msg=data?.error||'因子库加载失败';
if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
if(tbody)tbody.innerHTML=`<tr><td colspan="9">${esc(msg)}</td></tr>`;
const corr=document.getElementById('factor-corr-chart');if(corr){clearPlotlyHost(corr);corr.innerHTML='<div class="list-item">暂无因子相关性矩阵</div>';}
renderResearchConclusionCard();
return;
}
const latest=renderData.latest||{},mean=renderData.mean_24||{},std=renderData.std_24||{};
const windowConfig=renderData.window_config||renderData.diagnostics?.window_config||{};
const momWindow=Number(windowConfig.mom_mid_effective||windowConfig.mom_mid||0);
const momWindowText=momWindow>0?`${momWindow} 根`:'-';
if(summary){
summary.innerHTML=`
<div class="list-item"><span>交易所 / 周期</span><span>${esc(renderData.exchange||'-')} / ${esc(renderData.timeframe||'-')}</span></div>
<div class="list-item"><span>因子数量 / 有效时间点</span><span>${(renderData.factors||[]).length} / ${Number(renderData.points||0)}</span></div>
<div class="list-item"><span>币种覆盖</span><span>${renderData.symbols_used?.length??renderData.universe_size??renderData.asset_scores?.length??0} 个</span></div>
<div class="list-item"><span>MOM窗口</span><span>${esc(momWindowText)}</span></div>
<div class="list-item"><span>相关性矩阵</span><span>${Object.keys(renderData.correlation||{}).length?'已加载':'无'}</span></div>
${pending||renderData.warnings?.length?`<div class="list-item"><span>风险提示</span><span>${esc(pending?pendingResearchNote(data,'后台刷新中'):renderData.warnings[0])}</span></div>`:''}`;
}
const factorKeys=Object.keys(latest||{});
if(grid){
grid.innerHTML=factorKeys.length?factorKeys.map(k=>{
const v=Number(latest[k]||0),m=Number(mean[k]||0),s=Number(std[k]||0);
return `<div class="strategy-card"><div class="list-item" style="padding:0 0 6px 0;border-bottom:none;"><h4>${esc(k)}</h4><span class="status-badge ${v>=0?'connected':'negative'}">${v>=0?'偏多':'偏空'}</span></div><p>最新值: ${v.toFixed(6)}</p><p>24h均值: ${m.toFixed(6)}</p><p>24h波动: ${s.toFixed(6)}</p></div>`;
}).join(''):'<div class="list-item">暂无因子指标</div>';
}
renderFactorScoreRows(renderData);
renderFactorCorrelationHeatmap(renderData);
renderResearchConclusionCard();
}
function normalizeAnalyticsModules(data){
if(!data||typeof data!=='object')return {};
if(data.modules&&typeof data.modules==='object')return data.modules;
return {
performance:{ok:true,data:data.performance||{}},
risk_dashboard:{ok:true,data:data.risk_dashboard||{}},
calendar:{ok:true,data:data.calendar||{}},
microstructure:{ok:true,data:data.microstructure||{}},
equity_rebalance:{ok:true,data:data.equity_rebalance||{}},
community:{ok:true,data:data.community||{}},
behavior_report:{ok:true,data:data.behavior_report||{}},
stoploss_policy:{ok:true,data:data.stoploss_policy||{}},
};
}
function analyticsModuleNameZh(name){
const map={
performance:'绩效分析',
risk_dashboard:'风险仪表盘',
calendar:'交易日历',
microstructure:'微观结构',
equity_rebalance:'资金曲线/再平衡',
community:'信息聚合',
behavior_report:'行为报告',
stoploss_policy:'止损策略'
};
return map[name]||String(name||'未知模块');
}
function moduleBrief(name,payload){
const d=payload?.data||payload||{};
if(name==='performance'){const wr=d?.win_rate_breakdown?.overall??d?.win_rate??0,sh=d?.risk_adjusted?.sharpe??d?.sharpe_ratio??0;return `胜率 ${Number(wr).toFixed(2)}% | Sharpe ${Number(sh).toFixed(2)}`;}
if(name==='risk_dashboard'){return `风险 ${esc((typeof window.formatRiskLevel==='function'?window.formatRiskLevel(d?.risk_level):d?.risk_level)||'未知')} | VaR95 ${Number(d?.var?.var95_pct??0).toFixed(2)}%`;}
if(name==='calendar'){return `事件 ${Number((d?.count??((d?.events||[]).length||0)))} 条`;}
if(name==='microstructure'){return `点差 ${Number(d?.orderbook?.spread_bps??0).toFixed(2)} bps`;}
if(name==='equity_rebalance'){return `建议 ${Number((d?.rebalance?.suggestions||[]).length)} 条`;}
if(name==='community'){return `巨鲸 ${Number(d?.whale_transfers?.count??0)} | 公告 ${Number((d?.announcements||[]).length)}`;}
if(name==='behavior_report'){return `冲动占比 ${Number((d?.impulsive_ratio||0)*100).toFixed(2)}%`;}
if(name==='stoploss_policy'){return `建议仓位 ${Number((d?.position_suggestions||[]).length)}`;}
return `数据项 ${Object.keys(d||{}).length}`;
}
function countWorkbenchNewsSamples(news){
const events=Number(news?.events_count||0);
const feed=Number(news?.feed_count||0);
const raw=Number(news?.raw_count||0);
return {events,feed,raw,total:events+feed+raw};
}
function fmtWorkbenchMetric(value,formatter='raw'){
if(value===null||value===undefined||value==='')return '--';
const num=Number(value);
if(!Number.isFinite(num))return String(value);
if(formatter==='pct4')return `${(num*100).toFixed(4)}%`;
if(formatter==='pct2')return `${num.toFixed(2)}%`;
if(formatter==='fixed4')return num.toFixed(4);
if(formatter==='bps')return `${num.toFixed(3)} bps`;
return String(value);
}
function firstFiniteNumber(...values){
for(const val of values){
  if(val==null||val==='')continue;
  const num=Number(val);
  if(Number.isFinite(num))return num;
}
return null;
}
function formatMetricLines(lines){
const arr=(Array.isArray(lines)?lines:[lines]).map(v=>String(v??'').trim()).filter(Boolean);
if(!arr.length)return '<span class="metric-lines">--</span>';
return `<span class="metric-lines">${arr.map(item=>esc(item)).join('<br>')}</span>`;
}
function renderWorkbenchMarketStatePanel(module){
const out=getResearchOutputEl(),summary=document.getElementById('analytics-overview-summary'),grid=document.getElementById('analytics-module-grid');
if(!summary||!grid)return;
const payload=module?.payload||module||{};
if(!module||module?.error||payload?.error){
const msg=payload?.error||module?.error||'市场状态加载失败';
researchState.lastAnalytics={error:msg};
summary.innerHTML=`<div class="list-item"><span>${esc(msg)}</span><span>错误</span></div>`;
grid.innerHTML='<div class="list-item">暂无市场状态卡片</div>';
if(out)out.textContent=`市场状态加载失败: ${msg}`;
renderResearchConclusionCard();
return;
}
const regime=payload.regime||{};
const sentiment=payload.sentiment_dashboard||{};
const micro=sentiment.microstructure||{};
const community=sentiment.community||{};
const news=sentiment.news||{};
const macroSnapshot=payload.macro_snapshot||sentiment.macro||{};
const macroSummary=payload.macro_summary||{};
const macroSourceSummary=payload.macro_source_summary||sentiment.macro_source_summary||{};
const derivativesSummary=payload.derivatives_summary||sentiment.derivatives||{};
const derivativesSourceSummary=payload.derivatives_source_summary||sentiment.derivatives_source_summary||{};
const calendarRows=Array.isArray(payload.calendar_watchlist)?payload.calendar_watchlist:[];
const calendarSummary=payload.calendar_source_summary||sentiment.calendar_source_summary||{};
const calendarSourceLabel=analyticsSourceLabel(calendarSummary?.source||calendarRows.map(item=>item?.source).filter(Boolean).join('+'));
const calendarOfficialCount=Number(calendarSummary?.official_count||calendarRows.filter(item=>item?.official_source).length||0);
const calendarEstimatedCount=Number(calendarSummary?.estimated_count||calendarRows.filter(item=>item?.estimated_source).length||0);
const calendarOfficialSources=Array.isArray(calendarSummary?.official_sources)?calendarSummary.official_sources:[];
const calendarOfficialSourceLabel=calendarOfficialSources.length?analyticsSourceLabel(calendarOfficialSources.join('+')):'--';
const calendarStale=Boolean(calendarSummary?.stale);
const calendarPrimary=calendarRows[0]||{};
const calendarFocus=calendarRows.find(item=>String(item?.category||'').toLowerCase()==='economic'&&item?.official_source)||calendarRows.find(item=>item?.official_source)||calendarPrimary;
const calendarStatus=!calendarRows.length?'warning':(calendarStale?'warning':(calendarOfficialCount>0?'connected':'warning'));
const calendarBadge=!calendarRows.length?'暂无':(calendarStale?'缓存回退':(calendarOfficialCount>0?`${calendarRows.length}条`:'估算'));
const macroSourceLabel=analyticsSourceLabel(macroSourceSummary?.source||macroSnapshot?.source||'');
const macroAvailableSeries=Number(macroSourceSummary?.available_series||macroSummary?.available_count||0);
const macroSourceStatus=String(macroSourceSummary?.source_status||'missing').trim()||'missing';
const macroStale=Boolean(macroSourceSummary?.stale);
const macroCacheAgeSec=firstFiniteNumber(macroSourceSummary?.cache_age_sec);
const macroGroups=macroSourceSummary?.groups&&typeof macroSourceSummary.groups==='object'?macroSourceSummary.groups:{};
const macroGroupLine=[['market','跨市场'],['us','美国'],['china','中国']].map(([key,label])=>{
  const row=macroGroups?.[key]||{};
  const count=Number(row?.available_count||0);
  const total=Number(row?.total_series||0);
  if(count<=0&&total<=0)return'';
  const tag=Boolean(row?.stale)?' 偏旧':(String(row?.source_status||'')==='partial'?' 部分':'');
  return `${label} ${count}/${total}${tag}`;
}).filter(Boolean).join(' | ') || (macroAvailableSeries>0?`可用 ${macroAvailableSeries} 项`:'暂无有效宏观项');
const macroHeadline=String(macroSummary?.cross_market_headline||macroSummary?.headline||'暂无宏观摘要').trim()||'暂无宏观摘要';
const macroAgeText=macroCacheAgeSec!==null?fmtDurationSec(macroCacheAgeSec):'--';
const macroStatus=(macroAvailableSeries<=0||macroStale||macroSourceStatus==='partial')?'warning':'connected';
const macroBadge=macroAvailableSeries<=0?'缺失':(macroStale?'缓存偏旧':(macroSourceStatus==='partial'?'部分':'已缓存'));
const derivativesSourceLabel=analyticsSourceLabel(derivativesSourceSummary?.source||derivativesSummary?.provider||'coinglass');
const derivativesAvailable=Boolean(derivativesSourceSummary?.available??derivativesSummary?.available);
const derivativesSourceStatus=String(derivativesSourceSummary?.source_status||derivativesSummary?.status||'missing').trim()||'missing';
const derivativesStale=Boolean(derivativesSourceSummary?.stale);
const derivativesFreshnessSec=firstFiniteNumber(derivativesSourceSummary?.cache_age_sec,derivativesSummary?.freshness_sec);
const derivativesDatasetCount=Number(derivativesSourceSummary?.dataset_count||derivativesSummary?.dataset_count||0);
const derivativesHistoryReady=Boolean(derivativesSourceSummary?.history_ready??derivativesSummary?.history_ready);
const derivativesQuotaRemaining=firstFiniteNumber(derivativesSourceSummary?.quota_headroom?.daily_remaining,derivativesSummary?.quota_headroom?.daily_remaining);
const derivativesAgeText=derivativesFreshnessSec!==null?fmtDurationSec(derivativesFreshnessSec):'--';
const derivativesStatus=(!derivativesAvailable||derivativesStale||derivativesSourceStatus==='degraded')?'warning':'connected';
const derivativesBadge=!derivativesAvailable?'缺失':(derivativesStale?'缓存偏旧':(derivativesSourceStatus==='degraded'?'降级':'实时'));
const newsCount=countWorkbenchNewsSamples(news);
const spreadBps=Number.isFinite(Number(micro?.orderbook?.spread_bps))&&Number(micro?.orderbook?.spread_bps)>0?Number(micro.orderbook.spread_bps):null;
const imbalance=Number.isFinite(Number(micro?.aggressor_flow?.imbalance))?Number(micro.aggressor_flow.imbalance):null;
const funding=firstFiniteNumber(micro?.funding_rate?.funding_rate,micro?.funding_rate?.rate,researchState?.lastSentiment?.funding_rate);
const basisPct=firstFiniteNumber(micro?.spot_futures_basis?.basis_pct,micro?.spot_futures_basis?.basis,researchState?.lastSentiment?.basis_pct);
const longShortRatio=firstFiniteNumber(micro?.long_short_ratio?.long_short_ratio,micro?.long_short_ratio?.ratio,payload?.microstructure_summary?.long_short_ratio);
const longShortAvailable=Boolean(micro?.long_short_ratio?.available)||longShortRatio!==null;
const largeOrders=Array.isArray(micro?.large_orders)?micro.large_orders:[];
const icebergCandidates=Number(micro?.iceberg_detection?.candidate_count??payload?.microstructure_summary?.iceberg_candidates??0);
let bidWallNotional=0;
let askWallNotional=0;
largeOrders.slice(0,20).forEach((item)=>{const side=String(item?.side||'').toLowerCase();const notional=Number(item?.notional||0);if(!Number.isFinite(notional)||notional<=0)return;if(side==='bid')bidWallNotional+=notional;else if(side==='ask')askWallNotional+=notional;});
const wallTotal=bidWallNotional+askWallNotional;
const wallBias=firstFiniteNumber(payload?.microstructure_summary?.wall_bias,wallTotal>0?(bidWallNotional-askWallNotional)/wallTotal:null);
const sourceError=String(micro?.source_error||'').trim();
const microReady=!sourceError&&(spreadBps!==null||imbalance!==null||longShortAvailable||largeOrders.length>0||icebergCandidates>0);
const announcements=Array.isArray(community?.announcements)?community.announcements:[];
const whaleCount=Number(community?.whale_transfers?.count||0);
const warnings=(Array.isArray(module?.warnings)?module.warnings:[]).filter(Boolean);
const cards=[
{title:'市场状态',badge:(typeof window.formatRegimeLabel==='function'?window.formatRegimeLabel(regime?.regime):regime?.regime)||'待判定',status:'connected',lines:[`方向 ${(typeof window.formatRecommendationBias==='function'?window.formatRecommendationBias(regime?.bias):regime?.bias)||'中性'}`,`置信 ${Number(regime?.confidence||0).toFixed(2)} | 风险 ${(typeof window.formatRiskLevel==='function'?window.formatRiskLevel(regime?.risk_level):regime?.risk_level)||'未知'}`]},
{title:'交易日历',badge:calendarBadge,status:calendarStatus,lines:[calendarRows.length?`事件 ${calendarRows.length} 条 | 官方 ${calendarOfficialCount} | 估算 ${calendarEstimatedCount}`:'当前窗口内暂无重点事件',calendarRows.length?`来源 ${calendarSourceLabel}${calendarStale?' | 缓存回退':''}`:'等待下一次刷新',calendarFocus?.title||calendarFocus?.event||'等待下一次刷新']},
{title:'宏观快照',badge:macroBadge,status:macroStatus,lines:[macroGroupLine,`来源 ${macroSourceLabel} | 状态 ${macroSourceStatus}`,`缓存 ${macroAgeText} | ${String(macroSourceSummary?.note||macroHeadline).slice(0,48)}`]},
{title:'衍生品上下文',badge:derivativesBadge,status:derivativesStatus,lines:[`来源 ${derivativesSourceLabel} | 状态 ${derivativesSourceStatus}`,`新鲜度 ${derivativesAgeText} | 数据集 ${derivativesDatasetCount}`,`${derivativesHistoryReady?'历史序列已就绪':'历史序列部分缺失'} | 日余量 ${derivativesQuotaRemaining!==null?derivativesQuotaRemaining:'--'}`]},
{title:'情绪与新闻',badge:newsCount.total?`${newsCount.total}样本`:'样本不足',status:newsCount.total?'connected':'warning',lines:[`结构化 ${newsCount.events} | 当前流 ${newsCount.feed}`,`原始新闻 ${newsCount.raw}`]},
{title:'社区与公告',badge:(announcements.length||whaleCount)?'正常':'稀疏',status:(announcements.length||whaleCount)?'connected':'warning',lines:[`公告 ${announcements.length} | 巨鲸 ${whaleCount}`,announcements[0]?.title||announcements[0]?.headline||'暂无公告样本']},
{title:'微观结构',badge:sourceError?'降级':(microReady?'正常':'样本不足'),status:sourceError?'warning':'connected',lines:[`点差 ${fmtWorkbenchMetric(spreadBps,'bps')} | 主动流 ${fmtWorkbenchMetric(imbalance,'fixed4')}`,`多空比 ${fmtWorkbenchMetric(longShortRatio,'fixed4')} | 墙偏置 ${fmtWorkbenchMetric(wallBias,'fixed4')}`,sourceError?`来源 ${sourceError}`:`冰山候选 ${Number.isFinite(icebergCandidates)?icebergCandidates:0} | 大额挂单 ${largeOrders.length}`]},
{title:'数据提醒',badge:warnings.length?`${warnings.length}条`:'正常',status:warnings.length?'warning':'connected',lines:warnings.length?[String(warnings[0]||'').slice(0,40),String(warnings[1]||'无额外警告').slice(0,40)]:['当前模块已返回有效摘要','可继续查看因子与链上模块']},
];
researchState.lastAnalytics={workbench:true,risk_level:regime?.risk_level||'unknown',market_regime:regime?.regime||'未知',direction_bias:regime?.bias||'neutral',confidence:Number(regime?.confidence||0),calendar_count:calendarRows.length,calendar_source:calendarSummary?.source||null,calendar_official_count:calendarOfficialCount,calendar_estimated_count:calendarEstimatedCount,calendar_stale:calendarStale,macro_source:macroSourceSummary?.source||macroSnapshot?.source||null,macro_source_status:macroSourceStatus,macro_available_series:macroAvailableSeries,macro_stale:macroStale,derivatives_source:derivativesSourceSummary?.source||derivativesSummary?.provider||null,derivatives_source_status:derivativesSourceStatus,derivatives_dataset_count:derivativesDatasetCount,derivatives_stale:derivativesStale,news_samples:newsCount.total,whale_count:whaleCount,microstructure_available:microReady,long_short_ratio:longShortRatio,wall_bias:wallBias,iceberg_candidates:Number.isFinite(icebergCandidates)?icebergCandidates:0,large_order_count:largeOrders.length};
summary.innerHTML=[
`<div class="list-item"><span>市场状态 / 方向</span><span>${esc((typeof window.formatRegimeLabel==='function'?window.formatRegimeLabel(regime?.regime):regime?.regime)||'未知')} / ${esc((typeof window.formatRecommendationBias==='function'?window.formatRecommendationBias(regime?.bias):regime?.bias)||'中性')}</span></div>`,
`<div class="list-item"><span>置信度 / 风险等级</span><span>${Number(regime?.confidence||0).toFixed(2)} / ${esc((typeof window.formatRiskLevel==='function'?window.formatRiskLevel(regime?.risk_level):regime?.risk_level)||'未知')}</span></div>`,
`<div class="list-item"><span>交易日历 / 新闻样本</span><span>${calendarRows.length} / ${newsCount.total}</span></div>`,
`<div class="list-item"><span>日历来源 / 官方占比</span><span>${esc(calendarSourceLabel)}${calendarStale?' / 缓存回退':''} / ${calendarOfficialCount}-${calendarEstimatedCount}</span></div>`,
`<div class="list-item"><span>宏观来源 / 缓存状态</span><span>${esc(macroSourceLabel)} / ${esc(macroSourceStatus)}${macroStale?' / 偏旧':''}</span></div>`,
`<div class="list-item"><span>衍生品来源 / 新鲜度</span><span>${esc(derivativesSourceLabel)} / ${esc(derivativesAgeText)}</span></div>`,
`<div class="list-item"><span>公告 / 巨鲸</span><span>${announcements.length} / ${whaleCount}</span></div>`,
`<div class="list-item"><span>微观结构</span><span>${sourceError?esc(sourceError):(microReady?`${fmtWorkbenchMetric(spreadBps,'bps')} / ${fmtWorkbenchMetric(imbalance,'fixed4')}`:'样本不足')}</span></div>`,
`<div class="list-item"><span>多空比 / 冰山</span><span>${fmtWorkbenchMetric(longShortRatio,'fixed4')} / ${Number.isFinite(icebergCandidates)?icebergCandidates:0}</span></div>`,
].join('');
grid.innerHTML=cards.map(card=>`<div class="strategy-card"><div class="list-item" style="padding:0 0 6px 0;border-bottom:none;"><h4>${esc(card.title)}</h4><span class="status-badge ${esc(card.status)}">${esc(card.badge)}</span></div>${card.lines.map(line=>`<p>${esc(String(line||'--'))}</p>`).join('')}</div>`).join('');
if(out){
  out.textContent=JSON.stringify({market_state:regime,calendar_watchlist:calendarRows.slice(0,8),calendar_source_summary:{source:calendarSummary?.source||null,source_label:calendarSourceLabel,official_sources:calendarOfficialSources,official_source_label:calendarOfficialSourceLabel,official_count:calendarOfficialCount,estimated_count:calendarEstimatedCount,stale:calendarStale,cache_age_sec:calendarSummary?.cache_age_sec??null,note:calendarSummary?.note||null},macro_source_summary:{source:macroSourceSummary?.source||macroSnapshot?.source||null,source_label:macroSourceLabel,source_status:macroSourceStatus,available_series:macroAvailableSeries,stale:macroStale,cache_age_sec:macroSourceSummary?.cache_age_sec??null,groups:macroGroups,note:macroSourceSummary?.note||null},derivatives_source_summary:{source:derivativesSourceSummary?.source||derivativesSummary?.provider||null,source_label:derivativesSourceLabel,source_status:derivativesSourceStatus,stale:derivativesStale,cache_age_sec:derivativesFreshnessSec,dataset_count:derivativesDatasetCount,history_ready:derivativesHistoryReady,note:derivativesSourceSummary?.note||null},community:{announcements:announcements.length,whale_count:whaleCount},microstructure:{spread_bps:spreadBps,imbalance,funding_rate:funding,basis_pct:basisPct,long_short_ratio:longShortRatio,wall_bias:wallBias,large_order_count:largeOrders.length,iceberg_candidates:Number.isFinite(icebergCandidates)?icebergCandidates:0,source_error:sourceError||null},news:newsCount,warnings},null,2);
}
renderResearchConclusionCard();
}
function renderAnalyticsOverviewPanel(data){
const out=getResearchOutputEl(),summary=document.getElementById('analytics-overview-summary'),grid=document.getElementById('analytics-module-grid');
if(!out)return;
researchState.lastAnalytics=data&&typeof data==='object'?data:null;
if(!data||data.error){if(summary)summary.innerHTML=`<div class="list-item"><span>${esc(data?.error||'分析总览加载失败')}</span><span>错误</span></div>`;if(grid)grid.innerHTML='<div class="list-item">暂无分析模块</div>';out.textContent=`分析总览加载失败: ${data?.error||'未知错误'}`;renderResearchConclusionCard();return;}
const modules=normalizeAnalyticsModules(data),entries=Object.entries(modules);
const okCount=entries.filter(([,v])=>v?.ok!==false).length,totalCount=entries.length;
if(summary){
summary.innerHTML=`
<div class="list-item"><span>模块状态</span><span>${okCount}/${totalCount} 正常</span></div>
<div class="list-item"><span>更新时间</span><span>${fmtDateTime(data.timestamp||Date.now())}</span></div>
<div class="list-item"><span>总览来源</span><span>${data.all_ok!==undefined?'系统聚合':'模块回落聚合'}</span></div>
<div class="list-item"><span>异常模块</span><span>${entries.filter(([,v])=>v?.ok===false).map(([k])=>analyticsModuleNameZh(k)).join('、')||'无'}</span></div>`;
}
if(grid){
grid.innerHTML=entries.length?entries.map(([name,payload])=>`<div class="strategy-card"><div class="list-item" style="padding:0 0 6px 0;border-bottom:none;"><h4>${esc(analyticsModuleNameZh(name))}</h4><span class="status-badge ${payload?.ok===false?'':'connected'}">${payload?.ok===false?'异常':'正常'}</span></div><p>${esc(moduleBrief(name,payload))}</p><p style="font-size:11px;color:var(--text-sub);">耗时 ${Number(payload?.latency_ms||0).toFixed(1)} ms</p></div>`).join(''):'<div class="list-item">暂无分析模块</div>';
}
const perf=(modules.performance||{}).data||{},risk=(modules.risk_dashboard||{}).data||{},calendar=(modules.calendar||{}).data||{},micro=(modules.microstructure||{}).data||{},equity=(modules.equity_rebalance||{}).data||{},community=(modules.community||{}).data||{};
out.textContent=JSON.stringify({
更新时间:new Date().toISOString(),
绩效摘要:{交易数:perf.trade_count||perf.total_trades,胜率:perf?.win_rate_breakdown?.overall||perf.win_rate,total_return_pct:perf.total_return_pct,sharpe:perf?.risk_adjusted?.sharpe||perf.sharpe_ratio,max_drawdown_pct:perf?.drawdown?.max_drawdown_pct||perf.max_drawdown_pct},
风险摘要:{risk_level:risk.risk_level||data.risk_level,var95:risk?.var?.var95_pct,总风险敞口:risk.exposure_pct_of_equity,隐含杠杆:risk?.leverage?.implicit},
日历事件数:calendar.count||0,
微观结构:{spread_bps:micro?.orderbook?.spread_bps,imbalance:micro?.aggressor_flow?.imbalance,large_orders:(micro?.large_orders||[]).length},
资金曲线:{points:(equity?.equity_curve||[]).length,再平衡建议:(equity?.rebalance?.suggestions||[]).length},
社区信息:{whale_count:community?.whale_transfers?.count,announcements:(community?.announcements||[]).length}
},null,2);
renderResearchConclusionCard();
}
function renderAnalyticsModuleDetail(endpoint,data){
const out=getResearchOutputEl();if(!out)return;
const rows=[];
if(endpoint.includes('/analytics/performance'))rows.push({label:'绩效摘要',value:`交易 ${Number(data?.trade_count||0)} | Sharpe ${Number(data?.risk_adjusted?.sharpe||0).toFixed(2)}`});
if(endpoint.includes('/analytics/risk-dashboard'))rows.push({label:'风险摘要',value:`等级 ${(typeof window.formatRiskLevel==='function'?window.formatRiskLevel(data?.risk_level):data?.risk_level)||'未知'} | VaR95 ${Number(data?.var?.var95_pct||0).toFixed(2)}%`});
if(endpoint.includes('/analytics/calendar'))rows.push({label:'交易日历',value:`事件 ${Number(data?.count||0)} 条`});
if(endpoint.includes('/analytics/microstructure'))rows.push({label:'微观结构',value:`点差 ${Number(data?.orderbook?.spread_bps||0).toFixed(2)} bps`});
if(endpoint.includes('/analytics/equity/rebalance'))rows.push({label:'再平衡',value:`建议 ${(data?.rebalance?.suggestions||[]).length} 条`});
if(endpoint.includes('/analytics/community/overview'))rows.push({label:'社区信息',value:`巨鲸 ${Number(data?.whale_transfers?.count||0)} | 公告 ${(data?.announcements||[]).length}`});
if(endpoint.includes('/analytics/behavior/report'))rows.push({label:'行为报告',value:`冲动占比 ${Number((data?.impulsive_ratio||0)*100).toFixed(2)}%`});
if(endpoint.includes('/analytics/stoploss/policy'))rows.push({label:'止损策略',value:`建议仓位 ${(data?.position_suggestions||[]).length}`});
if(rows.length)renderResearchQuickSummary(rows);
out.textContent=JSON.stringify(data,null,2);
}
async function loadAnalyticsPanel(endpoint){
const out=getResearchOutputEl();
if(!out)return;
try{
const timeoutMs=String(endpoint||'').includes('/trading/analytics/overview')?45000:32000;
const d=await api(endpoint,{timeoutMs});
if(String(endpoint||'').includes('/trading/analytics/overview')){renderAnalyticsOverviewPanel(d);}else{renderAnalyticsModuleDetail(endpoint,d);}
schedulePlotlyResize(document.getElementById('research')||document);
}catch(e){
if(!String(endpoint||'').includes('/trading/analytics/overview')){
try{
const ex=getResearchExchange(),s=getResearchSymbol();
const days=Math.max(7,Math.min(365,estimateResearchWindowDays()*2));
const lookback=Math.max(120,Math.min(2000,getResearchLookback()));
const calendarDays=Math.max(7,Math.min(90,estimateResearchWindowDays()));
const fb=await api(`/trading/analytics/overview?days=${days}&lookback=${lookback}&calendar_days=${calendarDays}&exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(s)}`,{timeoutMs:45000});
renderAnalyticsOverviewPanel(fb);
notify('目标模块加载失败，已自动降级到分析总览',true);
return;
}catch{}
}
out.textContent=`加载失败: ${e.message}`;
notify(`加载失败: ${e.message}`,true);
}
}
async function loadResearchOverview(){
const out=getResearchOutputEl();
if(!out)return;
try{
const ex=getResearchExchange(),symbol=getResearchSymbol(),timeframe=getResearchTimeframe(),lookback=getResearchLookback(),symbolsArr=getResearchSymbols(),symbols=symbolsArr.join(','),excludeRetired=getResearchExcludeRetired();
const factorLookback=getFactorLookbackForTimeframe(timeframe,lookback);
const factorTimeoutMs=getFactorApiTimeoutMs(timeframe,symbolsArr.length);
const overviewDays=Math.max(7,Math.min(365,estimateResearchWindowDays()*2));
const overviewCalendarDays=Math.max(7,Math.min(90,estimateResearchWindowDays()));
const [analytics,multi,factors]=await Promise.allSettled([
api(`/trading/analytics/overview?days=${overviewDays}&lookback=${Math.max(120,Math.min(2000,lookback))}&calendar_days=${overviewCalendarDays}&exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(symbol)}`,{timeoutMs:45000}),
api(`/data/multi-assets/overview?exchange=${encodeURIComponent(ex)}&symbols=${encodeURIComponent(symbols)}&timeframe=${encodeURIComponent(timeframe)}&lookback=${Math.min(2000,lookback)}&exclude_retired=${excludeRetired?'true':'false'}`,{timeoutMs:25000}),
api(`/data/factors/library?exchange=${encodeURIComponent(ex)}&symbols=${encodeURIComponent(symbols)}&timeframe=${encodeURIComponent(timeframe)}&lookback=${factorLookback}&quantile=0.3&series_limit=500&exclude_retired=${excludeRetired?'true':'false'}`,{timeoutMs:factorTimeoutMs}),
]);
const prevOnchain=(researchState.lastOnchain&&typeof researchState.lastOnchain==='object')?researchState.lastOnchain:{pending:true};
const summary={
timestamp:new Date().toISOString(),
config:{exchange:ex,symbol,timeframe,lookback,symbols:symbols.split(','),factor_lookback:factorLookback,exclude_retired:excludeRetired},
analytics:analytics.status==='fulfilled'?analytics.value:{error:analytics.reason?.message||'加载失败'},
multi_assets:multi.status==='fulfilled'?multi.value:{error:multi.reason?.message||'加载失败'},
factor_library:factors.status==='fulfilled'?factors.value:{error:factors.reason?.message||'加载失败'},
onchain:prevOnchain
};
researchState.lastOverview=summary;
renderAnalyticsOverviewPanel(summary.analytics);
renderFactorLibraryPanel(summary.factor_library);
renderMultiAssetPanel(summary.multi_assets);
if(isResearchAsyncPending(summary.factor_library,'factor_library')){
  queueResearchPendingRefresh('factor_library',()=>loadFactorLibraryWithAutoRefresh({quiet:true,attempt:1}),3200);
}
if(prevOnchain?.pending){
  setResearchMiniPanelLoading('onchain');
}else{
  renderOnchainPanel(summary.onchain);
}
renderResearchQuickSummary([
{label:'多币种覆盖',value:Number(summary.multi_assets?.count||0)},
{label:'过滤停更',value:summary.config.exclude_retired?'开启':'关闭'},
{label:'排除币种',value:Number(summary.factor_library?.retired_filter?.excluded_symbols?.length||summary.multi_assets?.retired_filter?.excluded_symbols?.length||0)},
{label:'链上巨鲸笔数',value:prevOnchain?.pending?'加载中':Number(summary.onchain?.whale_activity?.count||0)},
{label:'交易所',value:summary.config.exchange},
{label:'周期',value:summary.config.timeframe},
]);
const moduleStatus=[
`analytics:${summary.analytics?.error?'失败':'成功'}`,
`multi_assets:${summary.multi_assets?.error?'失败':'成功'}`,
`factor_library:${summary.factor_library?.error?'失败':'成功'}`,
`onchain:${prevOnchain?.pending?'后台加载中':summary.onchain?.error?'失败':'成功'}`
].join(' | ');
out.textContent=[
'研究总览说明：',
'- 用途：一次性刷新研究页核心模块（分析总览 / 因子库 / 多币种概览 / 链上概览）',
`- 参数：${summary.config.exchange} | ${summary.config.symbol} | ${summary.config.timeframe} | lookback=${summary.config.lookback} | 排除停更=${summary.config.exclude_retired?'是':'否'}`,
`- 模块状态：${moduleStatus}`,
'- 链上概览已改为异步懒加载，主总览会先返回，链上面板随后更新。',
'- 下方为完整原始结果（用于排查与导出）',
'',
JSON.stringify(summary,null,2)
].join('\n');
schedulePlotlyResize(document.getElementById('research')||document);
renderResearchConclusionCard();
notify('研究总览已更新');
loadOnchainOverviewPanel({refresh:false,quiet:true,showLoading:Boolean(prevOnchain?.pending)}).then(d=>{
  const merged={...(researchState.lastOverview||summary),onchain:d};
  researchState.lastOverview=merged;
  const currentOut=getResearchOutputEl();
  if(currentOut){
    const moduleStatus2=[
      `analytics:${merged.analytics?.error?'失败':'成功'}`,
      `multi_assets:${merged.multi_assets?.error?'失败':'成功'}`,
      `factor_library:${merged.factor_library?.error?'失败':'成功'}`,
      `onchain:${d?.error?'失败':d?.cached&&d?.refreshing?'缓存+刷新':'成功'}`
    ].join(' | ');
    currentOut.textContent=[
      '研究总览说明：',
      '- 用途：一次性刷新研究页核心模块（分析总览 / 因子库 / 多币种概览 / 链上概览）',
      `- 参数：${merged.config.exchange} | ${merged.config.symbol} | ${merged.config.timeframe} | lookback=${merged.config.lookback} | 排除停更=${merged.config.exclude_retired?'是':'否'}`,
      `- 模块状态：${moduleStatus2}`,
      '- 链上概览已完成异步更新。',
      '',
      JSON.stringify(merged,null,2)
    ].join('\n');
  }
  renderResearchQuickSummary([
    {label:'多币种覆盖',value:Number(merged.multi_assets?.count||0)},
    {label:'过滤停更',value:merged.config.exclude_retired?'开启':'关闭'},
    {label:'排除币种',value:Number(merged.factor_library?.retired_filter?.excluded_symbols?.length||merged.multi_assets?.retired_filter?.excluded_symbols?.length||0)},
    {label:'链上巨鲸笔数',value:Number(d?.whale_activity?.count||0)},
    {label:'交易所',value:merged.config.exchange},
    {label:'周期',value:merged.config.timeframe},
  ]);
  renderResearchConclusionCard();
}).catch(()=>{});
}catch(e){
out.textContent=`研究总览加载失败: ${e.message}`;
notify(`研究总览加载失败: ${e.message}`,true);
}
}
async function logBehaviorJournal(){const out=getResearchOutputEl();try{const payload={mood:document.getElementById('behavior-mood')?.value||'neutral',confidence:Number(document.getElementById('behavior-confidence')?.value||0.5),plan_adherence:Number(document.getElementById('behavior-plan')?.value||0.5),note:(document.getElementById('behavior-note')?.value||'').trim(),symbol:getResearchSymbol()};const d=await api('/trading/analytics/behavior/journal',{method:'POST',body:JSON.stringify(payload)});renderResearchQuickSummary([{label:'行为记录',value:'已保存'},{label:'情绪',value:payload.mood},{label:'自信度',value:payload.confidence.toFixed(2)}]);if(out)out.textContent=JSON.stringify(d,null,2);notify('行为记录已保存');}catch(e){if(out)out.textContent=`行为记录失败: ${e.message}`;notify(`行为记录失败: ${e.message}`,true);}}
function bindResearchPanel(){
const o0=document.getElementById('btn-load-research-overview');
const o=document.getElementById('btn-load-analytics-overview');
const b1=document.getElementById('btn-load-performance');
const b2=document.getElementById('btn-load-risk-dashboard');
const b3=document.getElementById('btn-load-calendar');
const b4=document.getElementById('btn-load-microstructure');
const b5=document.getElementById('btn-load-equity-rebalance');
const b6=document.getElementById('btn-load-community');
const b7=document.getElementById('btn-behavior-log');
const b8=document.getElementById('btn-load-behavior-report');
const b9=document.getElementById('btn-load-stoploss-policy');
const m1=document.getElementById('btn-multi-asset');
const m2=document.getElementById('btn-fama-factors');
const m3=document.getElementById('btn-onchain-overview');
const m4=document.getElementById('btn-factor-library');
const fxj=document.getElementById('btn-factor-export-json');
const fxc=document.getElementById('btn-factor-export-csv');
const fxr=document.getElementById('btn-factor-export-report');
const fs=document.getElementById('factor-score-search');
const fo=document.getElementById('factor-score-sort');
const fn=document.getElementById('factor-score-topn');
document.getElementById('rw-factor-reset')?.addEventListener('click',()=>{
  fs.value='';fo.value='score_desc';fn.value=fn.defaultValue;rerenderFactorLibraryFromCache();
});
document.getElementById('rw-asset-sort')?.addEventListener('change',()=>renderAssetRows(researchState.lastMultiAsset?.assets||[]));
const rex=document.getElementById('research-exchange');

if(rex){
rex.onchange=()=>{loadResearchSymbolOptions(rex.value);renderResearchStatusCards();};
}else{
renderResearchStatusCards();
}
renderResearchStatusCards();
['research-symbol','research-timeframe','research-lookback','research-exclude-retired'].forEach(id=>{
const el=document.getElementById(id);
if(!el)return;
el.addEventListener(el.tagName==='INPUT'?'input':'change',()=>renderResearchStatusCards());
});
const researchSymbolsEl=document.getElementById('research-symbols');
if(researchSymbolsEl)researchSymbolsEl.addEventListener('change',()=>renderResearchStatusCards());

if(o0)o0.onclick=loadResearchOverview;
if(o)o.onclick=()=>{
const ex=getResearchExchange(),s=getResearchSymbol();
const days=Math.max(7,Math.min(365,estimateResearchWindowDays()*2));
const lookback=Math.max(120,Math.min(2000,getResearchLookback()));
const calendarDays=Math.max(7,Math.min(90,estimateResearchWindowDays()));
loadAnalyticsPanel(`/trading/analytics/overview?days=${days}&lookback=${lookback}&calendar_days=${calendarDays}&exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(s)}`);
};
if(b1)b1.onclick=()=>{
const days=Math.max(7,Math.min(365,estimateResearchWindowDays()*2));
loadAnalyticsPanel(`/trading/analytics/performance?days=${days}`);
};
if(b2)b2.onclick=()=>{
const lookback=Math.max(120,Math.min(2000,getResearchLookback()));
loadAnalyticsPanel(`/trading/analytics/risk-dashboard?lookback=${lookback}`);
};
if(b3)b3.onclick=()=>{
const days=Math.max(7,Math.min(90,estimateResearchWindowDays()));
loadAnalyticsPanel(`/trading/analytics/calendar?days=${days}`);
};
if(b4)b4.onclick=()=>{
const ex=getResearchExchange(),s=getResearchSymbol();
loadAnalyticsPanel(`/trading/analytics/microstructure?exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(s)}&depth_limit=80`);
};
if(b5)b5.onclick=()=>{
const hours=Math.max(24,Math.min(24*30,estimateResearchWindowHours()));
const alloc=buildResearchTargetAllocations(3);
loadAnalyticsPanel(`/trading/analytics/equity/rebalance?hours=${hours}&target_alloc=${encodeURIComponent(alloc)}`);
};
if(b6)b6.onclick=()=>{
const ex=getResearchExchange(),s=getResearchSymbol();
loadAnalyticsPanel(`/trading/analytics/community/overview?exchange=${encodeURIComponent(ex)}&symbol=${encodeURIComponent(s)}`);
};
if(b7)b7.onclick=logBehaviorJournal;
if(b8)b8.onclick=()=>{
const days=Math.max(3,Math.min(30,estimateResearchWindowDays()));
loadAnalyticsPanel(`/trading/analytics/behavior/report?days=${days}`);
};
if(b9)b9.onclick=()=>loadAnalyticsPanel('/trading/analytics/stoploss/policy');

if(fxj)fxj.onclick=()=>exportFactorLibrary('json');
if(fxc)fxc.onclick=()=>exportFactorLibrary('csv');
if(fxr)fxr.onclick=()=>exportFactorLibrary('report');
// Debounce the free-text/number filters so typing a symbol or top-N value
// does not re-render the whole factor table + Plotly correlation heatmap on
// every keystroke; the sort <select> stays instant via its 'change' event.
let _factorFilterDebounce=null;
const _factorFilterRerenderDebounced=()=>{if(_factorFilterDebounce)clearTimeout(_factorFilterDebounce);_factorFilterDebounce=setTimeout(rerenderFactorLibraryFromCache,180);};
[fs,fo,fn].forEach(el=>{if(!el)return;const isInput=el.tagName==='INPUT';el.addEventListener(isInput?'input':'change',isInput?_factorFilterRerenderDebounced:rerenderFactorLibraryFromCache);});

if(m1)m1.onclick=async()=>{
const out=getResearchOutputEl();
try{
const d=await api(`/data/multi-assets/overview?exchange=${encodeURIComponent(getResearchExchange())}&symbols=${encodeURIComponent(getResearchSymbols().join(','))}&timeframe=${encodeURIComponent(getResearchTimeframe())}&lookback=${Math.min(2000,getResearchLookback())}&exclude_retired=${getResearchExcludeRetired()?'true':'false'}`);
renderMultiAssetPanel(d);
renderResearchQuickSummary([{label:'币种数量',value:Number(d?.count||0)},{label:'排除停更',value:getResearchExcludeRetired()?'开启':'关闭'},{label:'已排除',value:Number(d?.retired_filter?.excluded_symbols?.length||0)},{label:'周期',value:getResearchTimeframe()},{label:'最佳收益',value:`${Number((d?.assets||[])[0]?.return_pct||0).toFixed(2)}%`}]);
if(out)out.textContent=JSON.stringify(d,null,2);
}catch(e){
renderMultiAssetPanel({error:e.message});
if(out)out.textContent=`多币种概览失败: ${e.message}`;
}
};

if(m2)m2.onclick=async()=>{
const out=getResearchOutputEl();
try{
setResearchMiniPanelLoading('fama');
const d=await loadFamaPanelWithAutoRefresh({quiet:false,attempt:0,timeoutMs:30000});
if(out)out.textContent=JSON.stringify(d,null,2);
}catch(e){
renderFamaPanel({error:e.message});
if(out)out.textContent=`因子加载失败: ${e.message}`;
}
};

if(m4)m4.onclick=async()=>{
const out=getResearchOutputEl();
try{
const d=await loadFactorLibraryWithAutoRefresh({quiet:false,attempt:0});
if(out)out.textContent=JSON.stringify(d,null,2);
}catch(e){
if(out)out.textContent=`多因子加载失败: ${e.message}`;
}
};

if(m3)m3.onclick=()=>loadOnchainOverviewPanel({refresh:true,quiet:false,showLoading:true});

renderResearchConclusionCard();
}

function formatReplayText(d){if(!d)return'无回放数据';const now=fmtDateTime(new Date());const first=(d.data&&d.data.length)?fmtDateTime(d.data[0].timestamp):'-';const last=(d.data&&d.data.length)?fmtDateTime(d.data[d.data.length-1].timestamp):'-';return[`更新时间: ${now}`,`回放ID: ${d.replay_id||replaySessionId||'-'}`,`进度: ${Number(d.cursor||0)} / ${Number(d.total||0)} ${d.done?'(已结束)':'(进行中)'}`,`本次推进K线: ${(d.data||[]).length}`,`窗口范围: ${first} -> ${last}`].join('\n');}
function bindDataAdvanced(){const rout=document.getElementById('replay-output');const rs=document.getElementById('btn-replay-start'),rn=document.getElementById('btn-replay-next'),rp=document.getElementById('btn-replay-stop');if(rs)rs.onclick=async()=>{try{const ex=document.getElementById('data-exchange').value,s=document.getElementById('data-symbol').value,tf=document.getElementById('data-timeframe').value,st=document.getElementById('replay-start-time').value,et=document.getElementById('replay-end-time').value,w=Number(document.getElementById('replay-window').value||300);const payload={exchange:ex,symbol:s,timeframe:tf,start_time:st?new Date(st).toISOString():null,end_time:et?new Date(et).toISOString():null,window:w,speed:1};const d=await api('/data/replay/start',{method:'POST',body:JSON.stringify(payload)});replaySessionId=d.replay_id||'';if(rout)rout.textContent=formatReplayText({...d,data:d.data||[]});notify('回放会话已启动');}catch(e){if(rout)rout.textContent=`回放启动失败: ${e.message}`;}};if(rn)rn.onclick=async()=>{try{if(!replaySessionId){notify('请先启动回放',true);return;}const steps=Number(document.getElementById('replay-steps').value||60);const d=await api(`/data/replay/${encodeURIComponent(replaySessionId)}/next?steps=${steps}`,{method:'POST'});if(rout)rout.textContent=formatReplayText({...d,replay_id:replaySessionId});if(d.data?.length){marketDataState.bars=cropBars(mergeBars([],d.data));renderKlineChart(false);} }catch(e){if(rout)rout.textContent=`回放推进失败: ${e.message}`;}};if(rp)rp.onclick=async()=>{try{if(!replaySessionId)return;const d=await api(`/data/replay/${encodeURIComponent(replaySessionId)}`,{method:'DELETE'});if(rout)rout.textContent=`回放已停止\n会话: ${d.replay_id||replaySessionId}\n时间: ${fmtDateTime(new Date())}`;replaySessionId='';notify('回放已停止');}catch(e){if(rout)rout.textContent=`回放停止失败: ${e.message}`;}};}

function bindBacktest(){
initBacktestComparePicker();
ensureBacktestExitTemplateSelect();
bindBacktestProtectionControls();
bindBacktestSymbolControls();
bindBacktestMlCompareControls();
bindBacktestModeControls();
bindFactorBacktestControls();
const f=document.getElementById('backtest-form');
if(f)f.onsubmit=async e=>{
e.preventDefault();
try{
notify('回测运行中...');
const st=await ensureSelectedBacktestStrategy(),tf=document.getElementById('backtest-timeframe').value,c=document.getElementById('backtest-capital').value,sd=backtestFormBound('backtest-start-date'),ed=backtestFormBound('backtest-end-date'),cr=0.0004,sb=2,computeBackend=document.getElementById('backtest-compute-backend')?.value||'auto';
if(isBacktestMlStrategy(st))requireSelectedBacktestMlModel();
const ctx=buildBacktestRequestContext(st,{includeCustomParams:true});
let u=`/backtest/${ctx.useCustomRun?'run_custom':'run'}?strategy=${encodeURIComponent(st)}&symbol=${encodeURIComponent(ctx.symbol)}&timeframe=${encodeURIComponent(tf)}&initial_capital=${encodeURIComponent(c)}&commission_rate=${encodeURIComponent(cr)}&slippage_bps=${encodeURIComponent(sb)}&include_series=true`;
if(sd)u+=`&start_date=${encodeURIComponent(sd)}`;
if(ed)u+=`&end_date=${encodeURIComponent(ed)}`;
u+=`&compute_backend=${encodeURIComponent(computeBackend)}`;
if(ctx.useCustomRun&&ctx.params&&Object.keys(ctx.params).length)u+=`&params_json=${encodeURIComponent(JSON.stringify(ctx.params))}`;
u=appendBacktestProtectionParams(u);
const runTimeoutMs=estimateBacktestRunTimeoutMs(st, ctx.params);
const result=await api(u,{method:'POST',timeoutMs:runTimeoutMs});
if(isBacktestMlStrategy(st)&&ctx.params){
  result.model_id=String(ctx.params.model_id||'').trim();
  result.threshold=Number(ctx.params.threshold||0.55);
  result.feature_columns=Array.isArray(ctx.params.feature_columns)?ctx.params.feature_columns:[];
  const model=getMlModelById(String(ctx.params.model_id||'').trim());
  if(model){
    result.display_name=`${String(model?.symbol||'BTC/USDT')} / ${String(model?.timeframe||'1h')} / ${String(model?.model_id||'')}`;
    result.model_label=mlModelLabel(model);
  }
}
renderBacktest(result);
notify('回测完成');
}catch(err){
  const message=`回测失败: ${err.message}`;
  document.getElementById('backtest-results').textContent=message;
  const chart=document.getElementById('backtest-equity-chart');
  if(chart&&typeof Plotly!=='undefined')Plotly.purge(chart);
  notify(message,true);
}
};
const b1=document.getElementById('btn-backtest-compare');
if(b1)b1.onclick=async()=>{
const prevText=String(b1.textContent||'多策略对比');
try{
b1.disabled=true;
b1.textContent='对比中...';
await ensureBacktestStrategySelect().catch(err=>{
  console.warn('backtest compare preflight skipped:',err);
  return [];
});
const selectedStrategy=String(document.getElementById('backtest-strategy')?.value||'').trim();
if(isBacktestMlStrategy(selectedStrategy)){
  const d=await runMlModelBacktestCompare();
  backtestUIState.lastCompare=d||null;
  renderBacktestCompareOutput(d);
  notify('ML 模型对比完成');
  return;
}
const ctx=buildBacktestRequestContext(selectedStrategy,{includeCustomParams:false});
const tf=document.getElementById('backtest-timeframe').value,c=document.getElementById('backtest-capital').value,sd=backtestFormBound('backtest-start-date'),ed=backtestFormBound('backtest-end-date'),cr=0.0004,sb=2;
const chosenStrategies=getSelectedBacktestCompareStrategies();
if(!chosenStrategies.length){notify('请至少勾选一个策略',true);return;}
const objective=String(document.getElementById('backtest-opt-objective')?.value||'total_return');
const maxTrials=Math.max(8,Math.min(512,parseInt(document.getElementById('backtest-opt-trials')?.value||'48',10)||48));
const compareScope=resolveBacktestCompareExecutionScope({requestedStart:sd,requestedEnd:ed,timeframe:tf,strategyCount:chosenStrategies.length,maxTrials});
const compareTimeoutMs=estimateBacktestCompareTimeoutMs(chosenStrategies.length,maxTrials,tf,compareScope.windowDays);
const longCompareHint=(chosenStrategies.length>=24||Number(compareScope.windowDays||0)>=365)?'策略较多或区间较长，本次可能持续数分钟，请勿重复点击。':'';
renderBacktestExtraLoading('多策略对比运行中',`${compareScope.note||'按当前所选区间执行对比。'} ${longCompareHint} 预计超时保护 ${Math.round(compareTimeoutMs/1000)} 秒。`.trim());
let cu=`/backtest/compare?strategies=${encodeURIComponent(chosenStrategies.join(','))}&symbol=${encodeURIComponent(ctx.symbol)}&timeframe=${tf}&initial_capital=${c}&commission_rate=${cr}&slippage_bps=${sb}&pre_optimize=true&optimize_objective=${encodeURIComponent(objective)}&optimize_max_trials=${maxTrials}`;
if(ctx.pairSymbol)cu+=`&pair_symbol=${encodeURIComponent(ctx.pairSymbol)}`;
if(compareScope.startDate)cu+=`&start_date=${encodeURIComponent(compareScope.startDate)}`;
if(compareScope.endDate)cu+=`&end_date=${encodeURIComponent(compareScope.endDate)}`;
cu=appendBacktestProtectionParams(cu);
const d=await api(cu,{method:'POST',timeoutMs:compareTimeoutMs});
d._compare_request_meta={
  autoWindowApplied:!!compareScope.autoWindowApplied,
  note:String(compareScope.note||''),
  windowDays:Number(compareScope.windowDays||0),
  effectiveStartDate:String(compareScope.startDate||''),
  effectiveEndDate:String(compareScope.endDate||''),
};
backtestUIState.lastCompare=d||null;
renderBacktestCompareOutput(d);
notify('多策略对比完成');
}catch(err){renderBacktestExtraError(err);notify(`多策略对比失败: ${err.message}`,true);}
finally{
  b1.disabled=false;
  b1.textContent=prevText;
}
};
const b2=document.getElementById('btn-backtest-optimize');
if(b2)b2.onclick=async()=>{
if(b2.disabled)return;
const prevText=b2.textContent;
try{
b2.disabled=true;
b2.textContent='优化中...';
const selectedSt=await ensureSelectedBacktestStrategy();
const displayedSt=String(backtestUIState?.lastRenderedBacktest?.strategy||'').trim();
const st=displayedSt||selectedSt;
if(isBacktestMlStrategy(st))requireSelectedBacktestMlModel();
const tf=document.getElementById('backtest-timeframe').value,c=document.getElementById('backtest-capital').value,sd=backtestFormBound('backtest-start-date'),ed=backtestFormBound('backtest-end-date'),cr=0.0004,sb=2;
const objective=String(document.getElementById('backtest-opt-objective')?.value||'total_return');
const maxTrials=Math.max(8,Math.min(1024,parseInt(document.getElementById('backtest-opt-trials')?.value||'96',10)||96));
const ctx=buildBacktestRequestContext(st,{includeCustomParams:true});
const optimizeWindowDays=estimateBacktestWindowDays()||recommendDownloadDays(tf)||365;
const optimizeTimeoutMs=estimateBacktestOptimizeTimeoutMs(st,maxTrials,tf,optimizeWindowDays,ctx.params);
renderBacktestExtraLoading(
  `参数优化运行中（${st}${displayedSt&&displayedSt!==selectedSt?'，来自当前展示':'，来自下拉选择'}）`,
  `试验 ${maxTrials} 次，预计超时保护 ${Math.round(optimizeTimeoutMs/1000)} 秒。${ctx.useCustomRun?'已带入自定义参数 JSON。':''}`
);
let ou=`/backtest/optimize?strategy=${st}&symbol=${encodeURIComponent(ctx.symbol)}&timeframe=${tf}&initial_capital=${c}&commission_rate=${cr}&slippage_bps=${sb}&objective=${encodeURIComponent(objective)}&max_trials=${maxTrials}&include_all_trials=true`;
if(ctx.pairSymbol)ou+=`&pair_symbol=${encodeURIComponent(ctx.pairSymbol)}`;
if(sd)ou+=`&start_date=${encodeURIComponent(sd)}`;
if(ed)ou+=`&end_date=${encodeURIComponent(ed)}`;
if(ctx.useCustomRun&&ctx.params&&Object.keys(ctx.params).length)ou+=`&params_json=${encodeURIComponent(JSON.stringify(ctx.params))}`;
ou=appendBacktestProtectionParams(ou);
const d=await api(ou,{method:'POST',timeoutMs:optimizeTimeoutMs});
renderBacktestOptimizeOutput(d);
notify('参数优化完成');
}catch(err){renderBacktestExtraError(err);notify(`参数优化失败: ${err.message}`,true);}
finally{
  b2.disabled=false;
  b2.textContent=prevText;
}
};
const b3=document.getElementById('btn-backtest-export');
if(b3)b3.onclick=()=>{
const st=String(document.getElementById('backtest-strategy')?.value||'').trim(),ctx=buildBacktestRequestContext(st,{includeCustomParams:false}),tf=document.getElementById('backtest-timeframe').value,c=document.getElementById('backtest-capital').value,sd=backtestFormBound('backtest-start-date'),ed=backtestFormBound('backtest-end-date'),cr=0.0004,sb=2,fmt=document.getElementById('backtest-export-format')?.value||'xlsx';
if(!st){notify('回测策略目录尚未加载完成',true);return;}
if(isBacktestMlStrategy(st)){
  try{requireSelectedBacktestMlModel();}catch(err){notify(err.message,true);return;}
}
let eu=`${API_BASE}/backtest/export?strategy=${st}&symbol=${encodeURIComponent(ctx.symbol)}&timeframe=${tf}&initial_capital=${c}&commission_rate=${cr}&slippage_bps=${sb}&format=${fmt}`;
if(ctx.pairSymbol)eu+=`&pair_symbol=${encodeURIComponent(ctx.pairSymbol)}`;
if(sd)eu+=`&start_date=${encodeURIComponent(sd)}`;
if(ed)eu+=`&end_date=${encodeURIComponent(ed)}`;
if(ctx.useCustomRun&&ctx.params&&Object.keys(ctx.params).length)eu+=`&params_json=${encodeURIComponent(JSON.stringify(ctx.params))}`;
eu=appendBacktestProtectionParams(eu);
window.open(eu,'_blank');
};
}

function bindTrade(){
const b=document.getElementById('order-form');
const ot=document.getElementById('order-type');
const om=document.getElementById('order-mode');
const updateVisibility=()=>{
const isLimit=(ot?.value==='limit');
const isConditional=(om?.value==='conditional');
const isAlgo=['iceberg','twap','vwap'].includes(om?.value);
document.getElementById('price-group').style.display=isLimit?'block':'none';
document.getElementById('trigger-price-group').style.display=isConditional?'block':'none';
// A hidden required price or algorithm size would make the form look broken:
// unfold the advanced block when the chosen order needs it.
const advanced=document.getElementById('order-advanced');
if(advanced&&(isLimit||isConditional||isAlgo))advanced.open=true;
};
if(ot)ot.onchange=updateVisibility;
if(om)om.onchange=updateVisibility;
updateVisibility();
if(b)b.onsubmit=async e=>{
e.preventDefault();
const submitBtn=b.querySelector('button[type="submit"]');
try{
if(submitBtn){submitBtn.disabled=true;submitBtn.textContent='下单中...';}
const payload={exchange:document.getElementById('order-exchange').value,symbol:document.getElementById('order-symbol').value,side:document.getElementById('order-side').value,order_type:document.getElementById('order-type').value,amount:parseFloat(document.getElementById('order-amount').value),leverage:parseFloat(document.getElementById('order-leverage').value||'1'),price:document.getElementById('order-price').value?parseFloat(document.getElementById('order-price').value):null,stop_loss:document.getElementById('order-stop-loss').value?parseFloat(document.getElementById('order-stop-loss').value):null,take_profit:document.getElementById('order-take-profit').value?parseFloat(document.getElementById('order-take-profit').value):null,trailing_stop_pct:document.getElementById('order-trailing-pct').value?parseFloat(document.getElementById('order-trailing-pct').value):null,trailing_stop_distance:document.getElementById('order-trailing-dist').value?parseFloat(document.getElementById('order-trailing-dist').value):null,trigger_price:document.getElementById('order-trigger-price').value?parseFloat(document.getElementById('order-trigger-price').value):null,order_mode:document.getElementById('order-mode').value,iceberg_parts:parseInt(document.getElementById('order-iceberg-parts').value||'1',10),algo_slices:parseInt(document.getElementById('order-algo-slices').value||'1',10),algo_interval_sec:parseInt(document.getElementById('order-algo-interval').value||'0',10),account_id:document.getElementById('order-account').value||'main',reduce_only:!!document.getElementById('order-reduce-only').checked};
if(!confirm(`确认提交订单？\n${payload.exchange} ${payload.symbol} ${payload.side.toUpperCase()} ${payload.amount}\n账户: ${payload.account_id}`))return;
const r=await api('/trading/order',{method:'POST',timeoutMs:60000,body:JSON.stringify(payload)});
notify(r.status==='queued'?'条件单已创建':'下单成功');
await Promise.all([loadOrders(),loadOpenOrders(),loadPositions(),loadSummary(),loadRisk(),loadConditionalOrders(),loadAccounts()]);
}catch(err){notify(`下单失败: ${err.message}`,true);}
finally{if(submitBtn){submitBtn.disabled=false;submitBtn.textContent='提交订单';}}
};
document.querySelectorAll('[data-quick]').forEach(btn=>btn.onclick=()=>runBusyButton(btn,'提交中...',async()=>{
const payload={exchange:'gate',symbol:document.getElementById('quick-symbol').value||'BTC/USDT',side:btn.dataset.quick,order_type:'market',amount:.01,leverage:1,price:null,account_id:'main',order_mode:'normal'};
if(!confirm(`确认快捷${payload.side==='buy'?'买入':'卖出'}？\n${payload.exchange} ${payload.symbol} ${payload.amount}`))return;
try{
await api('/trading/order',{method:'POST',timeoutMs:30000,body:JSON.stringify(payload)});
notify(`快捷${btn.dataset.quick==='buy'?'买入':'卖出'}成功`);
await Promise.all([loadOrders(),loadOpenOrders(),loadPositions(),loadSummary(),loadRisk(),loadAccounts()]);
}catch(err){notify(`快捷交易失败: ${err.message}`,true);}
}));
const rb=document.getElementById('risk-reset-btn');
if(rb)rb.onclick=async()=>{
try{
await api('/trading/risk/reset',{method:'POST'});
notify('风控熔断已解除');
await loadRisk();
}catch(err){notify(`解除熔断失败: ${err.message}`,true);}
};
const pb=document.getElementById('btn-paper-reset');
if(pb)pb.onclick=async()=>{
if(!confirm('确认清空模拟盘历史订单、持仓、信号与统计吗？'))return;
try{
const r=await api('/trading/paper/reset?clear_snapshots=true',{method:'POST',timeoutMs:30000});
notify('模拟盘历史已清零');
const out=document.getElementById('accounts-output');
if(out)out.textContent=JSON.stringify(r,null,2);
await Promise.all([loadOrders(),loadPositions(),loadSummary(),loadRisk(),loadConditionalOrders(),loadAccounts(),loadStrategySummary({force:true}),loadPnlHeatmap()]);
}catch(err){notify(`模拟盘清零失败: ${err.message}`,true);}
};
}

async function init(){initTabs();initClock();initEquity();bindTrade();bindOrderView();bindLiveTradeReview();bindData();bindDataAdvanced();bindBacktest();bindArbitragePage();if(typeof window.bindAltcoinRadarPage==='function')window.bindAltcoinRadarPage();bindNotificationCenter();bindAudit();bindStrategyOps();bindStrategyAdvanced();bindResearchPanel();bindResearchPresets();bindResearchSentiment();bindModeControls();bindAccountControls();initWebSocket();document.addEventListener('visibilitychange',()=>{if(document.hidden){releaseAllSharedPollGroups();closeWebSocketClient();}else{canRunSharedPolling('status');const group=sharedPollGroupForTab(getActiveTabName());if(group)canRunSharedPolling(group);initWebSocket();if(getActiveTabName()==='strategies')refreshStrategiesCore();else if(!state.wsWasOpen)refreshAccountPanels();}});renderStrategyConsolePanel();renderResearchStatusCards();state.bootCompleted=true;state.bootFailed=false;await loadSystemStatus().catch(err=>console.warn('initial loadSystemStatus failed:',err?.message||err));setTimeout(()=>{ensureTabLoaded(getActiveTabName(),{force:true}).catch(err=>console.error('initial tab load failed:',err));},0);
setInterval(()=>{
  if(document.hidden)return;
  if(PositionMarks.expire())scheduleMarks();
  if(getActiveTabName()==='dashboard')updateSnapshotAge();
  if(getActiveTabName()==='strategies')scheduleMarks();
},1000);
// Status polling is lightweight but user-visible; keep it independent from heavier dashboard batches
setInterval(()=>{if(document.hidden)return;if(!canRunSharedPolling('status'))return;loadSystemStatus();},20000);
setInterval(()=>{
  if(document.hidden)return;
  const tab=getActiveTabName();
  if(state.wsConnected){
    if(!isTabBootstrapping(tab,5000))refreshAccountPanels();
    return;
  }
  const group=sharedPollGroupForTab(tab);
  if(group&&!canRunSharedPolling(group))return;
  if(isTabBootstrapping(tab))return;
  if(tab==='dashboard')refreshDashboardCore();
  else if(tab==='trading')refreshTradingCore();
  else if(tab==='strategies')refreshStrategiesCore();
  else if(tab==='ai-research')refreshAiResearchModules();
  else if(tab==='ai-agent')refreshAiResearchModules();
},CORE_TAB_POLL_INTERVAL_MS);
setInterval(()=>{
  if(document.hidden)return;
  const tab=getActiveTabName();
  if(tab!=='dashboard'&&tab!=='trading'&&tab!=='strategies')return;
  const group=sharedPollGroupForTab(tab);
  if(group&&!canRunSharedPolling(group))return;
  if(!state.wsConnected||isTabBootstrapping(tab,tab==='strategies'?5000:18000))return;
  const now=Date.now();
  const lastByTab=state.lastWsBackfillAtByTab||(state.lastWsBackfillAtByTab={});
  const last=Number(lastByTab[tab]||0);
  const minBackfillMs=tab==='strategies'?9000:30000;
  if(now-last<minBackfillMs)return;
  lastByTab[tab]=now;
  if(tab==='dashboard')refreshDashboardCore();
  else if(tab==='trading')refreshTradingCore();
  else if(tab==='strategies')refreshStrategiesCore();
},WS_BACKFILL_INTERVAL_MS);
setInterval(()=>{
  if(document.hidden)return;
  const tab=getActiveTabName();
  const group=sharedPollGroupForTab(tab);
  if(group&&!canRunSharedPolling(group))return;
  if(isTabBootstrapping(tab,18000))return;
  if(tab==='dashboard')scheduleDashboardSecondaryLoads(0);
  else if(tab==='trading')scheduleTradingSecondaryLoads(0);
  else if(tab==='strategies')refreshStrategiesSecondary();
},SECONDARY_TAB_POLL_INTERVAL_MS);}

window.cancelOrder=cancelOrder;window.cancelConditional=cancelConditional;window.registerStrategy=registerStrategy;window.toggleStrategy=toggleStrategy;window.saveAllocation=saveAllocation;window.openEditor=openEditor;window.compareLive=compareLive;window.openStrategyEditor=openEditor;window.compareStrategyLive=compareLive;window.previewCompareStrategyByRank=previewCompareStrategyByRank;window.registerCompareStrategyByRank=registerCompareStrategyByRank;window.registerOptimizeBestAsNewStrategyInstance=registerOptimizeBestAsNewStrategyInstance;window.registerOptimizeTrialByRank=registerOptimizeTrialByRank;window.editNotifyRule=editNotifyRule;window.toggleNotifyRule=toggleNotifyRule;window.deleteNotifyRule=deleteNotifyRule;window.openBacktestWithSpec=openBacktestWithSpec;window.registerArbitrageStrategy=registerArbitrageStrategy;window.jumpToBacktestFromArbitrage=jumpToBacktestFromArbitrage;window.scanArbitragePairsRanking=scanArbitragePairsRanking;window.applyArbitragePairCandidate=applyArbitragePairCandidate;
window.addEventListener('error',e=>{
const runtimeErr=e?.error;
if(!runtimeErr){
  const src=String(e?.target?.src||e?.target?.href||e?.filename||'').trim();
  if(src && !src.endsWith('/favicon.ico')) console.warn(`resource load failed: ${src}`);
  return;
}
markBootFailure(runtimeErr);
});
window.addEventListener('unhandledrejection',e=>{markBootFailure(e?.reason||new Error('未处理的Promise异常'));});
init().catch(markBootFailure);

// ── 策略实时监控面板 ──────────────────────────────────────────────────────────

let _monitorTimer=null,_monitorCurrentName='',_monitorEpoch=0,_monitorSnapshot=null;
let _monitorConsecutiveFailures=0;
const _MONITOR_MAX_FAILURES=5;

async function openStrategyMonitor(name){
  const panel=document.getElementById('strategy-monitor-panel');
  if(!panel)return;
  closeStrategyMonitor();
  _monitorCurrentName=String(name||'');
  _monitorConsecutiveFailures=0;
  panel.style.display='block';
  setMetric(document.getElementById('monitor-panel-title'),`策略监控 — ${name}`);
  for(const id of ['monitor-metrics-row','monitor-signal-note','monitor-positions-row','monitor-orders-row']){
    document.getElementById(id)?.replaceChildren();
  }
  clearPlotlyHost(document.getElementById('strategy-monitor-chart'));
  setTimeout(()=>panel.scrollIntoView({behavior:'smooth',block:'nearest'}),80);
  _monitorTimer=setInterval(()=>{
    if(!document.hidden&&getActiveTabName()==='strategies'&&document.getElementById('strategy-engine-pool')?.open)
      void refreshStrategyMonitor();
  },12000);
  await refreshStrategyMonitor();
}
function closeStrategyMonitor(){
  const panel=document.getElementById('strategy-monitor-panel');
  if(panel)panel.style.display='none';
  if(_monitorTimer)clearInterval(_monitorTimer);
  _monitorTimer=null;_monitorCurrentName='';_monitorSnapshot=null;_monitorEpoch++;
}
function refreshStrategyMonitor(){
  if(!_monitorCurrentName||!_monitorTimer)return;
  const name=_monitorCurrentName,epoch=_monitorEpoch;
  return runRequestSingleFlight(`strategy-monitor:${epoch}`,()=>_loadMonitorData(name,epoch));
}
async function _loadMonitorData(name,epoch){
    const badge=document.getElementById('monitor-status-badge');
    const title=document.getElementById('monitor-panel-title');
    if(epoch!==_monitorEpoch)return;
    if(badge&&!_monitorSnapshot)badge.textContent='加载中...';
    let data;
    try{
        data=await api(`/strategies/${encodeURIComponent(name)}/monitor-data?bars=200`);
    }catch(e){
        if(epoch!==_monitorEpoch)return;
        _monitorConsecutiveFailures++;
        if(_monitorConsecutiveFailures>=_MONITOR_MAX_FAILURES){clearInterval(_monitorTimer);_monitorTimer=null;}
        if(badge){
            badge.textContent=_monitorTimer?'更新失败，等待重试':'已停止轮询（连续失败）';
            badge.style.background='#7f1d1d';badge.style.color='#fca5a5';
        }
        if(_monitorSnapshot)_monitorSnapshot.stale=true;
        scheduleMarks();return;
    }
    if(epoch!==_monitorEpoch||name!==_monitorCurrentName)return;
    _monitorConsecutiveFailures=0;
    _monitorSnapshot={data,received:Date.now()};
    if(title)title.textContent=`策略监控 — ${name}`;
    if(badge){
        badge.textContent=data.is_running?'运行中':'未运行';
        badge.style.background=data.is_running?'#14532d':'var(--bg-3)';
        badge.style.color=data.is_running?'#86efac':'var(--text-muted)';
    }
    const fmtMonitorNum = (value, digits = 6) => {
        const num = Number(value);
        if (!Number.isFinite(num)) return '--';
        const abs = Math.abs(num);
        if (abs >= 1000) return num.toFixed(2);
        if (abs >= 1) return num.toFixed(Math.min(4, digits));
        return num.toFixed(digits);
    };

    const metricsEl = document.getElementById('monitor-metrics-row');
    if (metricsEl) {
        const m = data.metrics || {};
        const pairMetrics = (data && typeof data.pair_metrics === 'object' && data.pair_metrics) ? data.pair_metrics : null;
        const pnlColor = c => (c || 0) >= 0 ? '#4ade80' : '#f87171';
        const pct = v => v != null ? (v > 0 ? '+' : '') + v.toFixed(2) + '%' : 'N/A';
        const monitorCards = [
            ['资本基数',   m.equity_base    != null ? m.equity_base.toFixed(2) + ' U' : '--'],
            ['已实现盈亏', m.realized_pnl   != null ? `<span style="color:${pnlColor(m.realized_pnl)}">${m.realized_pnl.toFixed(2)} U</span>` : '--'],
            ['持仓盈亏',   m.unrealized_pnl != null ? `<span style="color:${pnlColor(m.unrealized_pnl)}">${m.unrealized_pnl.toFixed(2)} U</span>` : '--'],
            ['总收益',     m.total_pnl      != null ? `<span style="color:${pnlColor(m.total_pnl)}">${m.total_pnl.toFixed(2)} U (${pct(m.return_pct)})</span>` : '--'],
            ['交易次数',   m.trade_count    != null ? m.trade_count : '--'],
            ['胜率',       m.win_rate       != null ? m.win_rate.toFixed(1) + '%' : '--'],
        ];
        if (String(data?.portfolio_mode || '').trim() === 'pairs_spread_dual_leg' && pairMetrics) {
            const fmtMaybe = (value, digits = 4) => Number.isFinite(Number(value)) ? Number(value).toFixed(digits) : '--';
            monitorCards.push(
                ['副腿', esc(String(data?.pair_symbol || '--'))],
                ['对冲比', fmtMaybe(pairMetrics.hedge_ratio_last, 4)],
                ['Z-Score / 偏置', `${fmtMaybe(pairMetrics.z_score_last, 2)} / ${esc(String(pairMetrics.signal_bias || '--'))}`],
                ['价差 / 相关', `${fmtMaybe(pairMetrics.spread_last, 4)} / ${esc(String(pairMetrics.pair_regime || '--'))}`],
            );
        }
        metricsEl.innerHTML = monitorCards.map(([label, val]) =>
            `<div class="monitor-metric"><div class="monitor-metric-label">${label}</div><div class="monitor-metric-val">${val}</div></div>`
        ).join('');
    }

    const signalNoteEl = document.getElementById('monitor-signal-note');
    if (signalNoteEl) {
        const summary = (data && typeof data.signal_summary === 'object' && data.signal_summary) ? data.signal_summary : {};
        const signalMode = String(data?.signal_mode || summary?.mode || '').trim().toLowerCase();
        const executedCount = Number(summary?.executed_count || 0);
        const strategySignalCount = Number(summary?.strategy_signal_count || 0);
        const openOrderCount = Number(summary?.open_order_count || 0);
        const sources = (data && typeof data.performance_sources === 'object' && data.performance_sources) ? data.performance_sources : {};
        const freshness = (data && typeof data.performance_freshness === 'object' && data.performance_freshness) ? data.performance_freshness : {};
        const denominator = (data && typeof data.return_denominator === 'object' && data.return_denominator) ? data.return_denominator : {};
        const entryStatus = (data && typeof data.entry_status === 'object' && data.entry_status) ? data.entry_status : {};
        const ohlcvFreshness = (data && typeof data.ohlcv_freshness === 'object' && data.ohlcv_freshness) ? data.ohlcv_freshness : {};
        const sourceText = `收益口径：已实现=${sources.realized || '--'}，浮盈=${sources.unrealized || '--'}，分母=${denominator.source || sources.capital_base || '--'}；刷新 ${freshness.refresh_interval_sec || 12}s`;
        const extraNotes = [];
        const entryReason = String(entryStatus.reason || '').trim();
        const runtimeMode = String(entryStatus.runtime_mode || data?.runtime_mode || '').trim().toLowerCase();
        if (runtimeMode === 'paper') {
            extraNotes.push('当前实例是 paper runtime，不会向实盘账户开单。');
        } else if (entryStatus.blocked) {
            extraNotes.push(`当前实盘入场被阻断：${entryReason || entryStatus.status || '风险限制'}`);
        }
        if (ohlcvFreshness.is_stale) {
            const ageSec = Number(ohlcvFreshness.age_seconds);
            const ageText = Number.isFinite(ageSec) ? `${Math.round(ageSec / 60)} 分钟` : '未知时长';
            extraNotes.push(`监控K线已陈旧（最新 ${ohlcvFreshness.latest_bar_at || '--'}，约 ${ageText} 前）。`);
        }
        const extraText = extraNotes.length ? ` ${extraNotes.join(' ')}` : '';
        if (signalMode === 'strategy_signal') {
            signalNoteEl.style.display = '';
            signalNoteEl.className = 'monitor-note monitor-note-warning';
            signalNoteEl.textContent = `当前图上标记仅来自策略信号（${strategySignalCount} 条），尚未匹配到真实成交；这些标记不会直接带来已实现盈亏或资产变化。${extraText} ${sourceText}`;
        } else if (signalMode === 'executed_trade') {
            signalNoteEl.style.display = '';
            signalNoteEl.className = extraNotes.length ? 'monitor-note monitor-note-warning' : 'monitor-note monitor-note-positive';
            signalNoteEl.textContent = `当前图上标记来自真实成交（${executedCount} 笔），该策略当前未成交挂单 ${openOrderCount} 笔。${extraText} ${sourceText}`;
        } else {
            signalNoteEl.style.display = '';
            signalNoteEl.className = extraNotes.length ? 'monitor-note monitor-note-warning' : 'monitor-note';
            signalNoteEl.textContent = `当前没有可用于监控的真实成交或策略信号。${extraText} ${sourceText}`;
        }
    }

    _renderMonitorChart(data);

    const posEl = document.getElementById('monitor-positions-row');
    if (posEl) {
        if (!data.positions || !data.positions.length) {
            posEl.innerHTML = '<div style="font-size:11px;color:var(--text-muted);padding:4px 0">当前无持仓</div>';
        } else {
            posEl.innerHTML =
                '<div style="font-size:11px;color:var(--text-muted);margin-bottom:4px">当前持仓</div>' +
                data.positions.map(p => {
                    const c = p.unrealized_pnl >= 0 ? '#4ade80' : '#f87171';
                    return `<div class="monitor-position-row"><span class="monitor-pos-side ${p.side === 'long' ? 'pos-long' : 'pos-short'}">${p.side === 'long' ? '多' : '空'}</span><span>${esc(p.symbol)}</span><span>入场 ${MarketDisplay.priceMarkup(p.entry_price)}</span><span>现价 ${MarketDisplay.priceMarkup(p.current_price)}</span><span>数量 ${p.quantity.toFixed(6)}</span><span style="color:${c}">持仓盈亏 ${p.unrealized_pnl.toFixed(2)} U (${(p.unrealized_pnl_pct*100).toFixed(2)}%)</span><small class="u-hint">${esc(PositionFunding.settled(p))}</small><small class="u-hint" data-forecast>${esc(PositionFunding.next(p))}</small></div>`;
                }).join('');
        }
    }

    const ordersEl = document.getElementById('monitor-orders-row');
    if (ordersEl) {
        const openOrders = Array.isArray(data?.open_orders) ? data.open_orders : [];
        if (!openOrders.length) {
            ordersEl.innerHTML = '<div style="font-size:11px;color:var(--text-muted);padding:4px 0">当前无未成交挂单</div>';
        } else {
            ordersEl.innerHTML =
                '<div style="font-size:11px;color:var(--text-muted);margin-bottom:4px">当前未成交挂单</div>' +
                openOrders.map((o) => {
                    const side = String(o?.side || '').toLowerCase();
                    const type = String(o?.type || 'order').toUpperCase();
                    const reduceOnly = Boolean(o?.reduce_only);
                    const orderMode = String(o?.order_mode || 'normal');
                    const status = mapOrderStatus(o?.status);
                    const ts = formatMonitorSignalTime(o?.timestamp);
                    const trigger = o?.trigger_price != null ? `触发 ${MarketDisplay.priceMarkup(o.trigger_price)}` : '';
                    const protections = [
                        o?.stop_loss != null ? `SL ${MarketDisplay.priceMarkup(o.stop_loss)}` : '',
                        o?.take_profit != null ? `TP ${MarketDisplay.priceMarkup(o.take_profit)}` : '',
                        trigger,
                    ].filter(Boolean).join(' · ');
                    return `<div class="monitor-order-row"><span class="monitor-pos-side ${side === 'buy' ? 'pos-long' : 'pos-short'}">${side === 'buy' ? '买' : '卖'}</span><span class="monitor-order-type">${esc(type)}</span><span>${esc(o?.symbol || '--')}</span><span>价格 ${MarketDisplay.priceMarkup(o?.price)}</span><span>数量 ${fmtMonitorNum(o?.amount, 6)}</span><span>已成交 ${fmtMonitorNum(o?.filled, 6)}</span><span>${esc(status)}</span><span>${esc(orderMode)}</span>${reduceOnly ? '<span>仅减仓</span>' : ''}${protections ? `<span>${protections}</span>` : ''}<span>${esc(ts)}</span></div>`;
                }).join('');
        }
    }
    scheduleMarks();
}

function renderMonitorMarks(now){
  if(!_monitorSnapshot)return;
  const {data,received,stale}=_monitorSnapshot;
  const rows=data.positions||[],m=data.metrics||{};
  if(!rows.length)return;
  const marks=state.wsConnected&&!stale&&data.is_running&&now-received<=StrategyRealtime.snapshotTTL
    ?rows.map(p=>['spot','margin'].includes(p.market_type)?null:PositionMarks.project(p,data.runtime_mode,now)):[];
  const delta=marks.length&&marks.every(Boolean)?marks.reduce((sum,q)=>sum+q.delta,0):null;
  const metrics=document.querySelectorAll('#monitor-metrics-row .monitor-metric-val');
  for(const [index,base] of [[2,m.unrealized_pnl],[3,m.total_pnl]]){
    if(!metrics[index]||!Number.isFinite(base))continue;
    const value=base+(delta??0);
    const ret=delta!=null&&m.capital_base>0?value/m.capital_base*100:m.return_pct;
    const target=metrics[index].querySelector('span')||metrics[index];
    setMetric(target,`${delta!=null?'≈ ':''}${value.toFixed(2)} U${index===3?` (${ret!=null?ret.toFixed(2)+'%':'N/A'})`:''}`);
    target.style.color=value>=0?'#4ade80':'#f87171';
  }
  document.querySelectorAll('#monitor-positions-row .monitor-position-row').forEach((el,i)=>{
    const p=rows[i],q=marks[i];if(!p)return;
    const price=q?.price??p.current_price,amount=q?.pnl??p.unrealized_pnl;
    const pct=q?PositionFunding.pct(p,price,amount):p.unrealized_pnl_pct;
    if(el.children[3].dataset.price!==`${!!q}:${price}`){
      el.children[3].dataset.price=`${!!q}:${price}`;
      el.children[3].innerHTML=`${q&&data.runtime_mode==='live'?'标记价':'现价'} ${MarketDisplay.priceMarkup(price)}`;
    }
    setMetric(el.children[5],`持仓盈亏 ${q?'≈ ':''}${amount.toFixed(2)} U (${(pct*100).toFixed(2)}%)`);
    setMetric(el.querySelector('[data-forecast]'),PositionFunding.next(p,Date.now(),amount));
    el.children[5].style.color=amount>=0?'#4ade80':'#f87171';
  });
}
function monitorChartToMs(value) {
    if (value instanceof Date) return Number.isFinite(value.getTime()) ? value.getTime() : NaN;
    if (typeof value === 'number') {
        const d = new Date(value > 1e12 ? value : value * 1000);
        return Number.isFinite(d.getTime()) ? d.getTime() : NaN;
    }
    const raw = String(value ?? '').trim();
    if (!raw) return NaN;
    const text = raw.replace(' ', 'T');
    const normalized = /(?:[zZ]|[+\-]\d{2}:\d{2})$/.test(text) ? text : `${text}Z`;
    const d = new Date(normalized);
    return Number.isFinite(d.getTime()) ? d.getTime() : NaN;
}

function monitorChartLocalIso(value) {
    const ms = monitorChartToMs(value);
    return Number.isFinite(ms) ? klineShanghaiAxisIso(ms) : '';
}

function normalizeMonitorOhlcvBar(bar) {
    if (!bar || typeof bar !== 'object') return null;
    const ms = monitorChartToMs(bar.t);
    const t = Number.isFinite(ms) ? klineShanghaiAxisIso(ms) : '';
    const o = Number(bar.o);
    const h = Number(bar.h);
    const l = Number(bar.l);
    const c = Number(bar.c);
    if (!t || ![o, h, l, c].every(Number.isFinite)) return null;
    const next = { ...bar, t, ms, o, h, l, c };
    if (bar.v != null && Number.isFinite(Number(bar.v))) next.v = Number(bar.v);
    ['pair_close', 'spread', 'z_score', 'hedge_ratio'].forEach((key) => {
        if (bar[key] != null && Number.isFinite(Number(bar[key]))) next[key] = Number(bar[key]);
    });
    return next;
}

function normalizeMonitorEquityPoint(point) {
    if (!point || typeof point !== 'object') return null;
    const ms = monitorChartToMs(point.t);
    const t = Number.isFinite(ms) ? klineShanghaiAxisIso(ms) : '';
    const v = Number(point.v);
    if (!t || !Number.isFinite(v)) return null;
    return { ...point, t, ms, v };
}

function findMonitorBarForSignal(bars, signalMs, signalPrice, timeframeMs) {
    if (!Array.isArray(bars) || !bars.length || !Number.isFinite(signalMs)) return null;
    const idx = bars.findIndex((bar) => signalMs <= Number(bar?.ms));
    const nearby = [];
    const pushBar = (bar) => {
        if (!bar || nearby.includes(bar)) return;
        nearby.push(bar);
    };
    if (idx === -1) {
        pushBar(bars[bars.length - 2]);
        pushBar(bars[bars.length - 1]);
    } else {
        pushBar(bars[idx - 1]);
        pushBar(bars[idx]);
        pushBar(bars[idx + 1]);
    }
    const priceNum = Number(signalPrice);
    if (Number.isFinite(priceNum)) {
        const rangeMatches = nearby
            .filter((bar) => priceNum >= Math.min(bar.l, bar.h) && priceNum <= Math.max(bar.l, bar.h))
            .sort((a, b) => Math.abs(signalMs - a.ms) - Math.abs(signalMs - b.ms));
        if (rangeMatches.length) return rangeMatches[0];
    }
    for (let i = 0; i < bars.length; i += 1) {
        const bar = bars[i];
        const startMs = Number(bar?.ms);
        const endMs = i < bars.length - 1 ? Number(bars[i + 1]?.ms) : startMs + timeframeMs;
        if (Number.isFinite(startMs) && Number.isFinite(endMs) && signalMs >= startMs && signalMs < endMs) return bar;
    }
    return nearby
        .filter(Boolean)
        .sort((a, b) => Math.abs(signalMs - a.ms) - Math.abs(signalMs - b.ms))[0] || bars[0];
}

function getMonitorSignalPlotPrice(signalType, bar, rawPrice) {
    const priceNum = Number(rawPrice);
    if (!bar) return Number.isFinite(priceNum) ? priceNum : null;
    const low = Math.min(Number(bar.l), Number(bar.h));
    const high = Math.max(Number(bar.l), Number(bar.h));
    if (!Number.isFinite(low) || !Number.isFinite(high)) return Number.isFinite(priceNum) ? priceNum : null;
    const fallback = Number.isFinite(Number(bar.c)) ? Number(bar.c) : (low + high) / 2;
    const bounded = Number.isFinite(priceNum) ? Math.min(high, Math.max(low, priceNum)) : fallback;
    let bodyLow = Math.min(Number(bar.o), Number(bar.c));
    let bodyHigh = Math.max(Number(bar.o), Number(bar.c));
    if (!(bodyHigh > bodyLow)) {
        const totalSpan = Math.max(high - low, Math.abs(fallback) * 0.0008, 0.01);
        const half = totalSpan * 0.18;
        bodyLow = Math.max(low, fallback - half);
        bodyHigh = Math.min(high, fallback + half);
    }
    if (bounded >= bodyLow && bounded <= bodyHigh) return bounded;
    const kind = String(signalType || '').trim().toLowerCase();
    const frac = ['buy', 'close_short'].includes(kind) ? 0.34 : 0.66;
    return bodyLow + (bodyHigh - bodyLow) * frac;
}

function formatMonitorSignalTime(value) {
    const text = String(value || '').trim();
    return text ? text.replace('T', ' ') : '--';
}

function _renderMonitorChart(data) {
    const chartEl = document.getElementById('strategy-monitor-chart');
    if (!chartEl || typeof Plotly === 'undefined') return;
    const showChartMessage = (msg) => {
        clearPlotlyHost(chartEl);
        chartEl.dataset.monitorPlotMode = 'message';
        chartEl.innerHTML = `<div style="color:var(--text-muted);padding:20px;text-align:center">${esc(msg)}</div>`;
    };

    const ohlcvRaw = Array.isArray(data?.ohlcv) ? data.ohlcv : [];
    const signals  = Array.isArray(data?.signals) ? data.signals : [];
    const equityRaw = Array.isArray(data?.equity) ? data.equity : [];
    const pairMetrics = (data && typeof data.pair_metrics === 'object' && data.pair_metrics) ? data.pair_metrics : {};
    const timeframeMs = Math.max(60, timeframeSeconds(data?.timeframe || '1h')) * 1000;
    const ohlcv = ohlcvRaw.map(normalizeMonitorOhlcvBar).filter(Boolean);
    const equityPts = equityRaw
        .map(normalizeMonitorEquityPoint)
        .filter(Boolean);
    const equityBaseRaw = Number(data?.metrics?.equity_base);
    const equityBase = Number.isFinite(equityBaseRaw)
        ? equityBaseRaw
        : (equityPts.length ? Number(equityPts[0].v) : 0);
    const equitySeries = equityPts.map((point) => {
        const equity = Number(point.v);
        const pnl = equity - equityBase;
        const returnPct = equityBase > 0 ? (pnl / equityBase) * 100 : 0;
        return {
            ...point,
            equity,
            pnl,
            returnPct,
        };
    });
    const latestNetPnl = equitySeries.length ? Number(equitySeries[equitySeries.length - 1].pnl || 0) : 0;
    const equityLineColor = MarketDisplay.color(latestNetPnl >= 0 ? 'positive' : 'negative');
    const plottedSignals = signals
        .map((sig) => {
            const signalMs = monitorChartToMs(sig?.t);
            const signalTime = Number.isFinite(signalMs) ? klineShanghaiAxisIso(signalMs) : '';
            const rawPrice = sig?.price == null ? NaN : Number(sig.price);
            const bar = findMonitorBarForSignal(ohlcv, signalMs, rawPrice, timeframeMs);
            const plotTime = bar?.t || signalTime;
            const plotPrice = getMonitorSignalPlotPrice(sig?.type, bar, rawPrice);
            return {
                ...sig,
                t: signalTime,
                raw_t: signalTime,
                plot_t: plotTime,
                raw_price: Number.isFinite(rawPrice) ? rawPrice : null,
                plot_price: plotPrice,
                aligned_bar_time: bar?.t || '',
                aligned: !!bar && !!signalTime && plotTime !== signalTime,
            };
        })
        .filter((sig) => sig.plot_t && Number.isFinite(Number(sig.plot_price)));
    const hasPrice = ohlcv.length > 0;
    const hasEquity = equitySeries.length > 0;
    const isPairsMonitor =
        String(data?.portfolio_mode || '').trim() === 'pairs_spread_dual_leg' ||
        ohlcv.some((b) => Number.isFinite(Number(b?.pair_close)) || Number.isFinite(Number(b?.spread)) || Number.isFinite(Number(b?.z_score)));

    if (!hasPrice && !hasEquity) {
        showChartMessage('暂无可绘制的监控数据');
        return;
    }
    const nextMode = !hasPrice
        ? 'equity-only'
        : (isPairsMonitor ? (hasEquity ? 'pairs-price-equity' : 'pairs-price-only') : (hasEquity ? 'price-equity' : 'price-only'));
    const prevMode = chartEl.dataset.monitorPlotMode || '';
    if (prevMode && prevMode !== nextMode) clearPlotlyHost(chartEl);
    preparePlotlyHost(chartEl);
    chartEl.style.height = isPairsMonitor ? '640px' : '520px';

    // Equity-only fallback: avoid constructing multi-axis candlestick layout when price bars are absent.
    if (!hasPrice && hasEquity) {
        try {
            Plotly.react(chartEl, [{
                type: 'scatter',
                mode: 'lines',
                name: '净收益曲线',
                x: equitySeries.map((e) => e.t),
                y: equitySeries.map((e) => e.pnl),
                customdata: equitySeries.map((e) => [e.equity, e.returnPct]),
                line: { color: equityLineColor, width: 1.8 },
                fill: 'tozeroy',
                fillgradient: MarketDisplay.curveFill(equityLineColor),
                hovertemplate: '净收益: %{y:.2f} U<br>收益率: %{customdata[1]:.2f}%<br>绝对权益: %{customdata[0]:.2f} U<br>时间: %{x}<extra></extra>',
            }], MarketDisplay.chartLayout({
                paper_bgcolor: 'transparent',
                plot_bgcolor: 'transparent',
                font: { color: '#dfe9f7', size: 11 },
                margin: { t: 16, b: 40, l: 60, r: 40 },
                xaxis: { ...plotlyTimeAxis(), domain: [0, 1], rangeslider: { visible: false } },
                yaxis: {
                    gridcolor: '#283242',
                    zeroline: true,
                    zerolinecolor: '#4b5563',
                    zerolinewidth: 1,
                    title: { text: '净收益(U)', font: { size: 10 } },
                },
                showlegend: true,
                legend: { orientation: 'h', y: 1.04, x: 0, font: { size: 10 } },
            }), {
                responsive: true, displayModeBar: true,
                modeBarButtonsToRemove: ['select2d', 'lasso2d'], displaylogo: false,
            });
            chartEl.dataset.monitorPlotMode = nextMode;
        } catch (e) {
            showChartMessage(`图表渲染失败: ${e.message}`);
        }
        return;
    }

    const candleTrace = {
        type: 'candlestick',
        name: data.symbol || '',
        x:     ohlcv.map(b => b.t),
        open:  ohlcv.map(b => b.o),
        high:  ohlcv.map(b => b.h),
        low:   ohlcv.map(b => b.l),
        close: ohlcv.map(b => b.c),
        increasing: { line: { color: '#4ade80', width: 1 }, fillcolor: '#4ade80' },
        decreasing: { line: { color: '#f87171', width: 1 }, fillcolor: '#f87171' },
        xaxis: 'x', yaxis: 'y',
    };

    const buySigs  = plottedSignals.filter(s => ['buy',  'close_short'].includes(String(s.type || '').toLowerCase()));
    const sellSigs = plottedSignals.filter(s => ['sell', 'close_long' ].includes(String(s.type || '').toLowerCase()));
    const buildSignalHover = (sig) => {
        const parts = [
            `${sig.type} | 强度 ${(Number(sig.strength || 0)).toFixed(2)}`,
            sig.raw_price != null ? `成交价 ${MarketDisplay.price(sig.raw_price)}` : null,
            sig.stop_loss != null ? `SL ${MarketDisplay.price(sig.stop_loss)}` : null,
            sig.take_profit != null ? `TP ${MarketDisplay.price(sig.take_profit)}` : null,
        ];
        if (sig.aligned) {
            parts.push(`信号时间 ${formatMonitorSignalTime(sig.raw_t)}`);
            parts.push(`对齐K线 ${formatMonitorSignalTime(sig.plot_t)}`);
        }
        return parts.filter(Boolean).join('<br>');
    };

    const buyMarker = {
        type: 'scatter', mode: 'markers', name: '买入/平空',
        x: buySigs.map(s => s.plot_t),
        y: buySigs.map(s => s.plot_price),
        marker: { symbol: 'triangle-up', size: buySigs.map(s => 8 + (s.strength || 0.5) * 8), color: '#4ade80', line: { color: '#fff', width: 1 } },
        text: buySigs.map(buildSignalHover),
        hovertemplate: '%{text}<extra></extra>',
        xaxis: 'x', yaxis: 'y',
    };

    const sellMarker = {
        type: 'scatter', mode: 'markers', name: '卖出/平多',
        x: sellSigs.map(s => s.plot_t),
        y: sellSigs.map(s => s.plot_price),
        marker: { symbol: 'triangle-down', size: sellSigs.map(s => 8 + (s.strength || 0.5) * 8), color: '#f87171', line: { color: '#fff', width: 1 } },
        text: sellSigs.map(buildSignalHover),
        hovertemplate: '%{text}<extra></extra>',
        xaxis: 'x', yaxis: 'y',
    };

    const equityTrace = {
        type: 'scatter', mode: 'lines', name: '净收益曲线',
        x: equitySeries.map(e => e.t),
        y: equitySeries.map(e => e.pnl),
        customdata: equitySeries.map((e) => [e.equity, e.returnPct]),
        line: { color: equityLineColor, width: 1.6 },
        fill: 'tozeroy', fillgradient: MarketDisplay.curveFill(equityLineColor),
        hovertemplate: '净收益: %{y:.2f} U<br>收益率: %{customdata[1]:.2f}%<br>绝对权益: %{customdata[0]:.2f} U<br>时间: %{x}<extra></extra>',
        xaxis: 'x', yaxis: 'y2',
    };

    if (isPairsMonitor) {
        const pairPoints = ohlcv
            .map((b) => ({ t: b.t, v: Number(b.pair_close) }))
            .filter((p) => Number.isFinite(p.v));
        const spreadPoints = ohlcv
            .map((b) => ({ t: b.t, v: Number(b.spread) }))
            .filter((p) => Number.isFinite(p.v));
        const zScorePoints = ohlcv
            .map((b) => ({ t: b.t, v: Number(b.z_score) }))
            .filter((p) => Number.isFinite(p.v));
        const hedgeRatioPoints = ohlcv
            .map((b) => ({ t: b.t, v: Number(b.hedge_ratio) }))
            .filter((p) => Number.isFinite(p.v));
        const hasPairPrice = pairPoints.length > 0;
        const hasSpread = spreadPoints.length > 0;
        const hasZScore = zScorePoints.length > 0;
        const hasHedgeRatio = hedgeRatioPoints.length > 0;
        const entryZ = Math.abs(Number(pairMetrics?.entry_z_score));
        const exitZ = Math.abs(Number(pairMetrics?.exit_z_score));

        const traces = [candleTrace, buyMarker, sellMarker];
        if (hasPairPrice) {
            traces.push({
                type: 'scatter',
                mode: 'lines',
                name: `副腿价格${data?.pair_symbol ? ` (${data.pair_symbol})` : ''}`,
                x: pairPoints.map((p) => p.t),
                y: pairPoints.map((p) => p.v),
                line: { color: '#ffb15f', width: 1.35, dash: 'dash' },
                xaxis: 'x',
                yaxis: 'y4',
                text: pairPoints.map(p => MarketDisplay.price(p.v)),
                hovertemplate: '副腿: %{text}<br>时间: %{x}<extra></extra>',
            });
        }
        if (hasSpread) {
            traces.push({
                type: 'scatter',
                mode: 'lines',
                name: '价差',
                x: spreadPoints.map((p) => p.t),
                y: spreadPoints.map((p) => p.v),
                line: { color: '#34d399', width: 1.5 },
                xaxis: 'x',
                yaxis: 'y2',
                hovertemplate: '价差: %{y:.6f}<br>时间: %{x}<extra></extra>',
            });
        }
        if (hasZScore) {
            traces.push({
                type: 'scatter',
                mode: 'lines',
                name: 'Z-Score',
                x: zScorePoints.map((p) => p.t),
                y: zScorePoints.map((p) => p.v),
                line: { color: '#a78bfa', width: 1.5 },
                xaxis: 'x',
                yaxis: 'y3',
                hovertemplate: 'Z-Score: %{y:.4f}<br>时间: %{x}<extra></extra>',
            });
            if (Number.isFinite(entryZ) && entryZ > 0) {
                const zX = zScorePoints.map((p) => p.t);
                traces.push({
                    type: 'scatter',
                    mode: 'lines',
                    name: '+入场阈值',
                    x: zX,
                    y: zX.map(() => entryZ),
                    line: { color: '#f59e0b', width: 1, dash: 'dot' },
                    xaxis: 'x',
                    yaxis: 'y3',
                    hoverinfo: 'skip',
                });
                traces.push({
                    type: 'scatter',
                    mode: 'lines',
                    name: '-入场阈值',
                    x: zX,
                    y: zX.map(() => -entryZ),
                    line: { color: '#f59e0b', width: 1, dash: 'dot' },
                    xaxis: 'x',
                    yaxis: 'y3',
                    hoverinfo: 'skip',
                });
            }
            if (Number.isFinite(exitZ) && exitZ >= 0) {
                const zX = zScorePoints.map((p) => p.t);
                traces.push({
                    type: 'scatter',
                    mode: 'lines',
                    name: '+离场阈值',
                    x: zX,
                    y: zX.map(() => exitZ),
                    line: { color: '#94a3b8', width: 1, dash: 'dash' },
                    xaxis: 'x',
                    yaxis: 'y3',
                    hoverinfo: 'skip',
                });
                traces.push({
                    type: 'scatter',
                    mode: 'lines',
                    name: '-离场阈值',
                    x: zX,
                    y: zX.map(() => -exitZ),
                    line: { color: '#94a3b8', width: 1, dash: 'dash' },
                    xaxis: 'x',
                    yaxis: 'y3',
                    hoverinfo: 'skip',
                });
            }
        }
        if (hasEquity) {
            traces.push({
                ...equityTrace,
                yaxis: 'y5',
            });
        }
        if (hasHedgeRatio) {
            traces.push({
                type: 'scatter',
                mode: 'lines',
                name: '对冲比',
                x: hedgeRatioPoints.map((p) => p.t),
                y: hedgeRatioPoints.map((p) => p.v),
                line: { color: '#f97316', width: 1.4 },
                xaxis: 'x',
                yaxis: hasEquity ? 'y6' : 'y5',
                hovertemplate: '对冲比: %{y:.6f}<br>时间: %{x}<extra></extra>',
            });
        }

        const layout = {
            paper_bgcolor: 'transparent',
            plot_bgcolor: 'transparent',
            font: { color: '#dfe9f7', size: 11 },
            margin: { t: 16, b: 40, l: 60, r: 68 },
            xaxis: { ...plotlyTimeAxis(), domain: [0, 1], rangeslider: { visible: false } },
            yaxis: { ...MarketDisplay.priceAxis(ohlcv.at(-1)?.c), domain: [0.56, 1], gridcolor: '#283242', title: { text: '主腿价格', font: { size: 10 } } },
            yaxis2: { domain: [0.28, 0.50], anchor: 'x', gridcolor: '#283242', title: { text: '价差', font: { size: 10 } } },
            yaxis3: { overlaying: 'y2', side: 'right', position: 0.98, showgrid: false, title: { text: 'Z-Score', font: { size: 10 } } },
            yaxis4: { ...MarketDisplay.priceAxis(pairPoints.at(-1)?.v), overlaying: 'y', side: 'right', position: 0.92, showgrid: false, title: { text: '副腿价格', font: { size: 10 } } },
            yaxis5: {
                domain: [0, 0.22],
                anchor: 'x',
                gridcolor: '#283242',
                zeroline: hasEquity,
                zerolinecolor: '#4b5563',
                zerolinewidth: 1,
                title: { text: hasEquity ? '净收益(U)' : '对冲比', font: { size: 10 } },
            },
            showlegend: true,
            legend: { orientation: 'h', y: 1.06, x: 0, font: { size: 10 } },
        };
        if (hasEquity && hasHedgeRatio) {
            layout.yaxis6 = {
                overlaying: 'y5',
                side: 'right',
                position: 0.98,
                showgrid: false,
                title: { text: '对冲比', font: { size: 10 } },
            };
        }

        try {
            Plotly.react(chartEl, traces, MarketDisplay.chartLayout(layout), {
                responsive: true,
                displayModeBar: true,
                modeBarButtonsToRemove: ['select2d', 'lasso2d'],
                displaylogo: false,
            });
            chartEl.dataset.monitorPlotMode = nextMode;
        } catch (e) {
            showChartMessage(`图表渲染失败: ${e.message}`);
        }
        return;
    }

    const layout = {
        paper_bgcolor: 'transparent', plot_bgcolor: 'transparent',
        font: { color: '#dfe9f7', size: 11 },
        margin: { t: 16, b: 40, l: 60, r: 40 },
        xaxis:  { ...plotlyTimeAxis(), domain: [0, 1], rangeslider: { visible: false } },
        yaxis:  { ...MarketDisplay.priceAxis(ohlcv.at(-1)?.c), domain: hasEquity ? [0.32, 1] : [0, 1], gridcolor: '#283242', title: { text: '价格', font: { size: 10 } } },
        ...(hasEquity ? {
            yaxis2: {
                domain: [0, 0.28],
                anchor: 'x',
                gridcolor: '#283242',
                zeroline: true,
                zerolinecolor: '#4b5563',
                zerolinewidth: 1,
                title: { text: '净收益(U)', font: { size: 10 } },
            },
        } : {}),
        showlegend: true,
        legend: { orientation: 'h', y: 1.04, x: 0, font: { size: 10 } },
    };

    const traces = [candleTrace, buyMarker, sellMarker];
    if (hasEquity) traces.push(equityTrace);

    try {
        Plotly.react(chartEl, traces, MarketDisplay.chartLayout(layout), {
            responsive: true, displayModeBar: true,
            modeBarButtonsToRemove: ['select2d', 'lasso2d'], displaylogo: false,
        });
        chartEl.dataset.monitorPlotMode = nextMode;
    } catch (e) {
        showChartMessage(`图表渲染失败: ${e.message}`);
    }
}

// ── Phase 4.2 — Circuit breaker banner polling ──
let _cbBannerTimer = null;
let _cbBannerState = null;

async function loadCircuitBreakerState() {
    try {
        const snap = await api('/risk/circuit-breaker', { timeoutMs: 6000 });
        _cbBannerState = snap;
        renderCircuitBreakerBanner(snap);
    } catch (e) {
        // silent — banner stays as last known state
    }
}

function renderCircuitBreakerBanner(snap) {
    const banner = document.getElementById('circuit-breaker-banner');
    const titleEl = document.getElementById('cb-banner-title');
    const detailEl = document.getElementById('cb-banner-detail');
    const resetBtn = document.getElementById('cb-banner-reset');
    if (!banner || !titleEl || !detailEl || !resetBtn) return;
    if (!snap || !snap.enabled) {
        banner.style.display = 'none';
        return;
    }
    const portfolio = snap.portfolio || {};
    const strategies = snap.strategies || {};
    const trippedStrategies = Object.entries(strategies).filter(([_, st]) => st && st.tripped);
    const portfolioTripped = !!portfolio.tripped;

    if (!portfolioTripped && trippedStrategies.length === 0) {
        banner.style.display = 'none';
        return;
    }
    banner.style.display = 'block';
    if (portfolioTripped) {
        banner.classList.remove('cb-banner-strategy');
        const pct = (v) => `${(Number(v || 0) * 100).toFixed(2)}%`;
        titleEl.textContent = '⛔ 组合熔断已触发';
        detailEl.innerHTML = `原因: ${esc(portfolio.reason || '')} ` +
            `<span style="opacity:0.85">| 24h回撤 ${pct(portfolio.daily_dd)} ` +
            `· 7d回撤 ${pct(portfolio.weekly_dd)} · 触发于 ${esc(portfolio.tripped_at || '')}</span>`;
        resetBtn.dataset.scope = 'portfolio';
        resetBtn.dataset.target = '';
        resetBtn.style.display = '';
    } else {
        banner.classList.add('cb-banner-strategy');
        titleEl.textContent = `⚠ ${trippedStrategies.length} 个策略熔断`;
        const list = trippedStrategies.slice(0, 6).map(([name, st]) => {
            const pct = (Number(st.daily_dd || 0) * 100).toFixed(1);
            return `<li>${esc(name)} (24h −${pct}%)</li>`;
        }).join('');
        detailEl.innerHTML = `<ul class="cb-banner-strategy-list">${list}</ul>`;
        // For multi-strategy case, leave the inline reset to ops API; show single shortcut only when one
        if (trippedStrategies.length === 1) {
            resetBtn.dataset.scope = 'strategy';
            resetBtn.dataset.target = trippedStrategies[0][0];
            resetBtn.style.display = '';
        } else {
            resetBtn.style.display = 'none';
        }
    }
}

async function handleCircuitBreakerReset() {
    const btn = document.getElementById('cb-banner-reset');
    if (!btn) return;
    const scope = btn.dataset.scope || 'portfolio';
    const target = btn.dataset.target || '';
    const confirmText = scope === 'portfolio'
        ? '确定要解除【组合熔断】吗？此操作会立即放行新订单（已有持仓不受影响）。\n请再次确认你已查清回撤来源。'
        : `确定要解除策略【${target}】的熔断吗？该策略将被允许重新建仓。`;
    if (!window.confirm(confirmText)) return;
    const note = window.prompt('（可选）记录解除原因，写入审计日志：', '') || '';
    try {
        const body = JSON.stringify({
            scope,
            strategy_name: scope === 'strategy' ? target : null,
            confirm: true,
            note,
        });
        const r = await api('/risk/circuit-breaker/reset', { method: 'POST', body, timeoutMs: 8000 });
        renderCircuitBreakerBanner(r && r.state ? r.state : null);
        try { notify(scope === 'portfolio' ? '组合熔断已解除' : `策略 ${target} 熔断已解除`); } catch {}
    } catch (e) {
        try { notify(`熔断解除失败: ${e.message || e}`, true); } catch {}
    }
}

(function bindCircuitBreakerBanner() {
    const start = () => {
        const btn = document.getElementById('cb-banner-reset');
        if (btn && !btn.dataset.cbBound) {
            btn.dataset.cbBound = '1';
            btn.addEventListener('click', handleCircuitBreakerReset);
        }
        loadCircuitBreakerState();
        if (_cbBannerTimer) return;
        _cbBannerTimer = setInterval(() => {
            if (document.hidden) return;
            loadCircuitBreakerState();
        }, 15000);
    };
    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', start, { once: true });
    } else {
        start();
    }
})();
// An open dashboard keeps running the scripts it loaded. When the server has a newer build, say so and offer a
// reload instead of leaving an old page that silently lacks new features (checked every 2 minutes and on return).
(function watchUiBuild(){
  const loaded=document.querySelector('meta[name="ui-build"]')?.content;
  if(!loaded)return;
  let shown=false;
  const check=async()=>{
    if(shown)return;
    try{
      const r=await fetch('/ui-build',{cache:'no-store'});
      if(!r.ok)return;
      const d=await r.json();
      if(!d.build||d.build===loaded)return;
      shown=true;
      const bar=document.createElement('div');
      bar.className='ui-update-banner';
      bar.setAttribute('role','status');
      bar.innerHTML='<span>页面已更新（有新功能或修复），你现在看到的是旧版本。</span><button type="button" class="btn btn-sm">刷新页面</button>';
      bar.querySelector('button').addEventListener('click',()=>location.reload());
      document.body.appendChild(bar);
    }catch(_){/* server restarting or offline: try again later */}
  };
  setInterval(check,120000);
  document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible')check();});
})();
