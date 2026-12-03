'use strict';
const fs = require('node:fs'), vm = require('node:vm'), assert = require('node:assert/strict');
let requests = 0;
const context = vm.createContext({Date, fetch:() => { requests++; throw Error('hover must be local'); }});
vm.runInContext(fs.readFileSync('src/web/static/js/pnl_breakdown.js', 'utf8'), context);
const tooltip = context.positionPnlTooltip;
const base = {status:'closed', variational_venue:'lighter', lighter_venue:'arcus',
    entry_size_variational:1, entry_size_lighter:1, gross_price_pnl_usdc:1.2,
    known_fees_usdc:.1, known_funding_usdc:-.05, realized_pnl_usdc:1.05,
    accounting_legs:{variational:{funding_usdc:-.08}, lighter:{funding_usdc:.03}},
    funding_settlements:{variational:{complete:true,funding_usdc:999}, lighter:{complete:true,funding_usdc:999}}};
const original = JSON.stringify(base);
const text = tooltip(base);
assert.match(text, /Lighter 已结算资金费：净支付 -0.080000 USDC/);
assert.match(text, /Arcus 已结算资金费：净收到 \+0.030000 USDC/);
assert.match(text, /已结算资金费净额：-0.050000 USDC/);
assert.match(text, /净盈亏：\+1.050000 USDC/);
assert.doesNotMatch(text, /999|预计下次/);
assert.equal(JSON.stringify(base), original, 'presentation cannot change accounting');

const pending = tooltip({...base, accounting_legs:{variational:{funding_usdc:-.08}, lighter:{funding_usdc:null}},
    known_funding_usdc:-.08, realized_pnl_usdc:null, accounting_subtotal_usdc:1.02});
assert.match(pending, /Arcus 已结算资金费：待获取/);
assert.match(pending, /-0.080000 USDC（已知部分，明细待补）/);
assert.match(pending, /暂计净盈亏：\+1.020000/);
assert.match(tooltip({...base, pending_fee_venues:['arcus'], known_fees_usdc:0}),
    /已知手续费（尚未完整）：0.000000/);
const zero = tooltip({...base, accounting_legs:{variational:{funding_usdc:0}, lighter:{funding_usdc:0}}});
assert.match(zero, /Arcus 已结算资金费：已核验 0.000000 USDC/);
for (const value of [null, undefined, true, '0', NaN, Infinity]) {
    assert.match(tooltip({...base, accounting_legs:{variational:{funding_usdc:value}, lighter:{funding_usdc:value}},
        known_funding_usdc:null}), /已结算资金费净额：待获取/);
}
assert.match(tooltip({...base, realized_pnl_usdc:null, provisional_pnl_usdc:1.04,
    provisional_fees_usdc:.11}, '手续费暂计说明'), /手续费合计：\+0.110000 USDC（含暂计）[\s\S]*暂计净盈亏：\+1.040000[\s\S]*手续费暂计说明/);

const open = {status:'open', variational_venue:'lighter_rh', lighter_venue:'arcus',
    entry_size_variational:2, entry_size_lighter:2, entry_fees_usdc:.01,
    unrealized_pnl_usdc:1.1, estimated_exit_fee_usdc:.02,
    position_monitor:{exit_estimate_at:new Date().toISOString(), exit_net_pnl_usdc:1,
        exit_funding_by_leg:{variational:-.03, lighter:.02}}};
assert.match(tooltip(open), /中间价价差盈亏：\+1.110000/);
assert.match(tooltip(open), /Lighter RH 已结算资金费：净支付 -0.030000/);
assert.match(tooltip(open), /已结算资金费净额：-0.010000/);
assert.match(tooltip(open), /预计下次资金费：待获取/);
assert.match(tooltip(open), /未计资金费及未来平仓费/);
assert.match(tooltip({...open, position_monitor:{...open.position_monitor, heartbeat_stale:true}}),
    /Lighter RH 已结算资金费：待获取/);
assert.match(tooltip({...open, position_monitor:{...open.position_monitor, exit_estimate_at:'2000-01-01T00:00:00Z'}}),
    /已过期，等待更新/);
assert.match(tooltip({...open, partially_closed:true}), /部分已平：已知已实现损益/);
assert.doesNotMatch(tooltip({...open, partially_closed:true}), /中间价价差盈亏/);

// Never copy whole-account settlements into each grid layer.
const grid = {...open, grid_cycle_id:'cycle', position_monitor:null,
    funding_settlements:{variational:{complete:true,funding_usdc:10},
        lighter:{complete:true,allocation:'layer_quantity_at_settlement',funding_usdc:.2}}};
assert.match(tooltip(grid), /Lighter RH 已结算资金费：待获取/);
assert.match(tooltip(grid), /Arcus 已结算资金费：净收到 \+0.200000/);
assert.match(tooltip({...grid, funding_settlements:{...grid.funding_settlements,
    variational:{complete:true,allocation:'order_receipt',funding_usdc:-.1}}}), /资金费净额：\+0.100000/);
assert.match(tooltip({...base, entry_size_lighter:0, accounting_legs:{variational:{funding_usdc:0}}}),
    /Arcus 已结算资金费：未成交[\s\S]*资金费净额：0.000000/);
assert.equal(requests, 0);
const split=tooltip({...base,pnl_by_venue:[{venue:'arcus',gross_price_pnl_usdc:2,fees_usdc:.1,
    funding_usdc:-.05,net_pnl_usdc:1.85}]});
assert.match(split,/Arcus：成交盈亏 \+2\.000000.*手续费 \+0\.100000.*资金费 -0\.050000.*净盈亏 \+1\.850000/);
assert.match(tooltip({...base,pnl_by_venue:[{venue:'arcus'}],pnl_by_venue_reconciled:false}),/平台拆分尚未与本单总额对齐/);
const openSplit=tooltip({...open,variational_side:'short',lighter_side:'buy',
    mark_status:'live',
    variational_size:2,lighter_size:2,entry_price_variational:100,entry_price_lighter:99,
    mark_price_variational:101,mark_price_lighter:101,entry_accounting:{variational:{fees_usdc:0},lighter:{fees_usdc:.01}}});
assert.match(openSplit,/Lighter RH：浮动价差盈亏 -2\.000000.*浮动盈亏 -2\.000000/);
assert.match(openSplit,/Arcus：浮动价差盈亏 \+4\.000000.*浮动盈亏 \+3\.990000/);
assert.match(tooltip({...open,mark_status:'stale',variational_size:1,variational_side:'short',
    entry_price_variational:100,mark_price_variational:101}),/Lighter RH：浮动价差盈亏 待获取/);
assert.doesNotMatch(tooltip({...open,partially_closed:true,entry_price_variational:100,mark_price_variational:101}),/：浮动价差盈亏/);
const total=context.historyPeriodPnlTooltip({total_profit_usdc:2,total_loss_usdc:-3,pending_count:1,
    provisional_count:2,unallocated_count:1,unallocated_net_pnl_usdc:-.1,by_venue:[]},
    {start_date:'2026-11-01',end_date:'2026-11-23'});
assert.match(total,/2026-11-01 至 2026-11-23.*北京时间/);
assert.match(total,/未按平台拆分：-0\.100000/);
assert.match(total,/1 笔账务未齐，未计入已知合计/);
assert.equal(requests, 0,'all hover breakdowns reuse local evidence');
console.log('P&L funding tooltip tests passed');
