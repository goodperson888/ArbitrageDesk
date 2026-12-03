(() => {
    const legs = ['variational', 'lighter'];
    const names = {lighter:'Lighter', lighter_rh:'Lighter RH', arcus:'Arcus', variational:'Variational'};
    const finite = Number.isFinite;
    const amount = value => finite(value)
        ? (value > 0 ? '+' : '') + value.toFixed(6) + ' USDC' : '待获取';
    const cashflow = value => !finite(value) ? '待获取'
        : value > 0 ? '净收到 ' + amount(value)
        : value < 0 ? '净支付 ' + amount(value) : '已核验 0.000000 USDC';
    function fundingLines(position) {
        const monitor = position.position_monitor || {};
        const monitorAt = Date.parse(monitor.exit_estimate_at || '');
        const age = Date.now() - monitorAt;
        const current = !monitor.heartbeat_stale && finite(age) && age >= -2000 && age <= 2000;
        let total = 0, count = 0, expected = 0;
        const lines = [];
        for (const leg of legs) {
            const venue = position[leg + '_venue'] || leg;
            const name = names[venue] || venue;
            const size = position['entry_size_' + leg] ?? position[leg + '_size'];
            if (size === 0) {
                lines.push(name + ' 已结算资金费：未成交');
                continue;
            }
            expected++;
            const accounting = position.accounting_legs?.[leg];
            const settlement = position.funding_settlements?.[leg];
            let value = null;
            // Accounting is authoritative, including an explicit unknown. Never
            // add the same cashflow again from a receipt or settlement snapshot.
            if (accounting) value = accounting.funding_usdc;
            else if (position.status !== 'closed' && current && finite(monitor.exit_funding_by_leg?.[leg]))
                value = monitor.exit_funding_by_leg[leg];
            else if (settlement?.complete === true && (!position.grid_cycle_id ||
                ['layer_quantity_at_settlement', 'order_receipt'].includes(settlement.allocation)))
                value = settlement.funding_usdc;
            if (finite(value)) { total += value; count++; }
            lines.push(name + ' 已结算资金费：' + cashflow(value));
        }
        // Some old records only retain an aggregate. Mark it as known rather
        // than fabricating per-platform amounts or treating missing legs as 0.
        const complete = expected > 0 && count === expected;
        const known = count ? total : position.known_funding_usdc;
        lines.push('已结算资金费净额：' + (complete ? amount(total)
            : finite(known) ? amount(known) + '（已知部分，明细待补）' : '待获取'));
        if (position.status !== 'closed') {
            if (finite(monitorAt)) lines.push('资金费快照：' + new Date(monitorAt).toLocaleString('zh-CN', {hour12:false})
                + (current ? '' : '（已过期，等待更新）'));
            lines.push('预计下次资金费：待获取（不作为已结算收付）');
        }
        return lines;
    }
    function tooltip(position, note = '') {
        const closed = position.status === 'closed';
        const lines = [];
        if (closed) {
            lines.push('成交价差盈亏：' + amount(position.gross_price_pnl_usdc));
            const provisional = finite(position.provisional_fees_usdc);
            const partial = !provisional && (position.pending_fee_venues?.length ||
                position.accounting_missing?.some(note => note.includes('手续费')));
            lines.push((partial ? '已知手续费（尚未完整）' : '手续费合计') + '：'
                + amount(provisional ? position.provisional_fees_usdc : position.known_fees_usdc)
                + (provisional ? '（含暂计）' : finite(position.known_fees_usdc) ? '（已核验）' : ''));
        } else {
            if (!position.partially_closed && finite(position.unrealized_pnl_usdc) && finite(position.entry_fees_usdc))
                lines.push('中间价价差盈亏：' + amount(position.unrealized_pnl_usdc + position.entry_fees_usdc));
            lines.push('开仓手续费：' + amount(position.entry_fees_usdc)
                + (position.pending_fee_venues?.length ? '（已知部分，尚未完整核验）' : ''));
            lines.push('预计平仓手续费：' + amount(position.estimated_exit_fee_usdc)
                + '（按账户费率估算，实扣待成交后核对）');
        }
        lines.push(...fundingLines(position));
        if (closed && position.pnl_by_venue?.length) {
            for (const part of position.pnl_by_venue) {
                lines.push((names[part.venue] || part.venue) + '：成交盈亏 ' + amount(part.gross_price_pnl_usdc)
                    + ' − 手续费 ' + amount(part.fees_usdc) + (part.provisional ? '（暂计）' : '')
                    + ' ＋ 资金费 ' + amount(part.funding_usdc) + ' = 净盈亏 ' + amount(part.net_pnl_usdc));
            }
            if(position.pnl_by_venue_reconciled===false)
                lines.push('平台拆分尚未与本单总额对齐，拆分待核对；本单净盈亏以已核算总额为准。');
        } else if (!closed && !position.partially_closed) {
            for (const leg of legs) {
                const entry = position['entry_price_' + leg], mark = position['mark_price_' + leg];
                const size = position[leg + '_size'], fee = position.entry_accounting?.[leg]?.fees_usdc;
                const sign = ['buy', 'long'].includes(position[leg + '_side']) ? 1 : -1;
                const fresh = position.mark_status === 'live' && !position.mark_error;
                const sideKnown = ['buy', 'long', 'sell', 'short'].includes(position[leg + '_side']);
                const gross = fresh && sideKnown && [entry, mark, size].every(v => finite(v) && v > 0)
                    ? (mark - entry) * size * sign : null;
                lines.push((names[position[leg + '_venue']] || position[leg + '_venue'] || leg)
                    + '：浮动价差盈亏 ' + amount(gross) + ' − 开仓费 ' + amount(fee)
                    + ' = 浮动盈亏 ' + amount(finite(gross) && finite(fee) ? gross - fee : null)
                    + '（未计资金费及未来平仓费）');
            }
        }
        if (closed) {
            const pnl = position.realized_pnl_usdc ?? position.provisional_pnl_usdc ?? position.accounting_subtotal_usdc;
            lines.push((finite(position.realized_pnl_usdc) ? '净盈亏' : '暂计净盈亏') + '：' + amount(pnl));
            lines.push('净盈亏 = 成交价差盈亏 − 手续费 ＋ 资金费净额');
        } else {
            lines.push('当前浮动估值：' + amount(position.unrealized_pnl_usdc));
            lines.push(position.partially_closed
                ? '部分已平：已知已实现损益＋剩余浮盈；资金费以已核账部分为准。'
                : '浮动估值已扣已知开仓费，未计资金费及未来平仓费。');
            const monitor = position.position_monitor;
            if (finite(monitor?.exit_net_pnl_usdc))
                lines.push('保护价平仓净收益另含已结算资金费及预计平仓成本，以新鲜监控结果为准。');
        }
        if (note) lines.push(note);
        return lines.join('\n');
    }
    globalThis.positionFundingBreakdown = position => fundingLines(position).join('\n');
    globalThis.positionPnlTooltip = tooltip;
    globalThis.historyPeriodPnlTooltip = (summary, period = {}) => {
        const lines = [(period.start_date ? period.start_date + ' 至 ' + period.end_date : '全部历史')
            + ' · 按实际平仓日期 · 北京时间', '净盈亏 = 成交盈亏 − 手续费 ＋ 已结算资金费',
            (summary.pending_count || summary.history_incomplete ? '已知' : '') + '盈利订单合计：' + amount(summary.total_profit_usdc),
            (summary.pending_count || summary.history_incomplete ? '已知' : '') + '亏损订单合计：' + amount(summary.total_loss_usdc)];
        for (const part of summary.by_venue || []) {
            const component = key => finite(part[key]) ? amount(part[key])
                : finite(part['known_' + key]) ? amount(part['known_' + key]) + '（已知部分）'
                : key === 'net_pnl_usdc' ? '待拆分' : '待获取';
            lines.push((names[part.venue] || part.venue) + ' · ' + part.order_count + ' 笔：'
                + '成交盈亏 ' + component('gross_price_pnl_usdc') + '；手续费 ' + component('fees_usdc')
                + (part.provisional_count ? '（含暂计）' : '') + '；资金费 ' + component('funding_usdc')
                + '；净盈亏 ' + component('net_pnl_usdc'));
        }
        if (summary.unallocated_count) lines.push('另有 ' + summary.unallocated_count
            + ' 笔已核算但未按平台拆分：' + amount(summary.unallocated_net_pnl_usdc));
        if (summary.provisional_count) lines.push(summary.provisional_count + ' 笔含暂计手续费，已计入合计，待账单核实。');
        if (summary.pending_count) lines.push(summary.pending_count + ' 笔账务未齐，未计入已知合计。');
        if (summary.history_incomplete) lines.push('部分历史读取失败，当前合计不完整。');
        lines.push('包括双腿成交和单腿回补；不含未平仓浮盈、其他独立成交回执。');
        return lines.join('\n');
    };
})();
