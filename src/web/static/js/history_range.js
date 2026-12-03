/* Display ranges and saved history extent are independent of strategy settings. */
(() => {
    'use strict';
    const ranges = [[300,'近 5 分钟'],[900,'近 15 分钟'],[3600,'近 1 小时'],
        [21600,'近 6 小时'],[86400,'近 24 小时'],[604800,'近 7 天'],
        [2592000,'近 30 天'],[7776000,'近 90 天']];
    const retentionNote = '本地最多保留 90 天：最近 7 天每 30 秒采样，第 8–30 天每 5 分钟聚合，第 31–90 天每小时聚合。历史跨度可能含缺口，不代表连续有效样本；缺失历史需逐步积累。切换图表范围不改变策略统计窗口或已有仓位目标。';
    const cache = new Map();
    let helpId=0;
    const duration = seconds => seconds >= 86400 ? (seconds/86400).toFixed(1)+' 天'
        : seconds >= 3600 ? (seconds/3600).toFixed(1)+' 小时'
        : seconds >= 60 ? Math.floor(seconds/60)+' 分钟' : Math.floor(seconds)+' 秒';
    const stamp = value => typeof value==='number' && Number.isFinite(value) && value>0;
    function describe(seconds, data) {
        const label = ranges.find(([value])=>value===Number(seconds))?.[1] || duration(Number(seconds));
        let text = '图表显示：'+label;
        if (data === undefined) return text+' · 历史跨度读取中…';
        if (!data) return text+' · 历史跨度暂不可用';
        if (data.first_timestamp===null && data.last_timestamp===null) return text+' · 尚无本地历史，等待积累';
        if (!stamp(data.first_timestamp) || !stamp(data.last_timestamp) || data.last_timestamp<data.first_timestamp) return text+' · 历史跨度暂不可用';
        text += ' · 本地历史跨度 '+duration(Math.max(0,data.last_timestamp-data.first_timestamp));
        const cutoff=Date.now()/1000-Number(seconds);
        if (data.last_timestamp < cutoff) text+=' · 所选范围内暂无历史';
        else if (data.first_timestamp > cutoff+30) text+=' · 尚未积累满所选范围';
        return text;
    }
    function paint(node, seconds, data) {
        if (!node) return;
        node.textContent=describe(seconds,data);
        const date=value=>new Date(value*1000).toLocaleString('zh-CN',{hour12:false});
        node.title=(stamp(data?.first_timestamp)&&stamp(data?.last_timestamp)
            ? '本组合已保存：'+date(data.first_timestamp)+' 至 '+date(data.last_timestamp)+'。\n' : '')+
            '跨度可能含缺口，不代表连续有效样本；切换图表范围不改变策略。';
    }
    function help() {
        const root=document.createElement('span');root.className='history-range-help';
        const button=document.createElement('button');button.type='button';button.textContent='?';
        button.setAttribute('aria-label','图表范围与历史保存说明');
        const note=document.createElement('span');note.id='history-range-help-'+(++helpId);
        note.className='history-range-tooltip';note.setAttribute('role','tooltip');note.textContent=retentionNote;
        button.setAttribute('aria-describedby',note.id);root.appendChild(button);root.appendChild(note);return root;
    }
    async function load(symbol, {pair='',venues=[]}={}) {
        const params=new URLSearchParams({symbol});
        if(pair)params.set('pair',pair);
        if(venues.length)params.set('venues',[...venues].sort().join(','));
        const key=params.toString(), previous=cache.get(key);
        if(previous&&Date.now()-previous.at<60000)return previous.promise;
        const entry={at:Date.now()};
        entry.promise=fetch('/api/history-availability?'+key,{cache:'no-store'})
            .then(response=>{if(!response.ok)throw new Error('history extent');return response.json();})
            .catch(()=>{if(cache.get(key)===entry)cache.delete(key);return null;});
        cache.set(key,entry);
        if(cache.size>128)cache.delete(cache.keys().next().value);
        return entry.promise;
    }
    window.HistoryRangeUI={ranges,retentionNote,describe,paint,load,help};
})();
