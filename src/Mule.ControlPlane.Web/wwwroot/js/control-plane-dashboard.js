(() => {
    const root = document.querySelector('[data-mcp-dashboard]');
    if (!root || !window.echarts) return;
    const charts = {
        activity: echarts.init(document.getElementById('mcpActivityChart')),
        status: echarts.init(document.getElementById('mcpStatusChart')),
        lanes: echarts.init(document.getElementById('mcpLaneChart')),
        failures: echarts.init(document.getElementById('mcpFailureChart'))
    };
    const pairs = value => Object.entries(value || {});
    const theme = () => {
        const styles = getComputedStyle(root);
        const value = (name, fallback) => styles.getPropertyValue(name).trim() || fallback;
        const text = value('--z-text', '#e5edf5');
        const muted = value('--z-muted', '#91a1b2');
        const border = value('--z-border', '#344354');
        return {
            text,
            palette: ['--z-chart-1','--z-chart-2','--z-chart-3','--z-chart-4','--z-chart-5'].map((name, index) => value(name, ['#4f7cff','#52c7a5','#f5c451','#ef6a7a','#9a7cff'][index])),
            textStyle: { color: text },
            axis: { axisLabel: { color: muted }, axisLine: { lineStyle: { color: border } }, splitLine: { lineStyle: { color: border } } }
        };
    };
    async function load() {
        const response = await fetch(root.dataset.source, { headers: { Accept: 'application/json' } });
        if (!response.ok) return;
        const data = await response.json();
        const colors = theme();
        root.querySelectorAll('[data-metric]').forEach(node => node.textContent = Number(data[node.dataset.metric] || 0).toLocaleString());
        const activity = data.activity || [];
        charts.activity.setOption({ color:colors.palette, textStyle:colors.textStyle, tooltip:{trigger:'axis'}, legend:{data:['Created','Completed','Failed','Cancelled'],textStyle:{color:colors.text}}, xAxis:{...colors.axis,type:'category',data:activity.map(x=>new Date(x.bucketOnUtc).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit'}))}, yAxis:{...colors.axis,type:'value'}, series:[['Created','created'],['Completed','completed'],['Failed','failed'],['Cancelled','cancelled']].map(x=>({name:x[0],type:'line',showSymbol:false,data:activity.map(p=>p[x[1]])})) });
        charts.status.setOption({ color:colors.palette, textStyle:colors.textStyle, tooltip:{trigger:'item'}, series:[{type:'pie',radius:['45%','72%'],label:{color:colors.text},data:['pending','locked','completed','failed','cancelled'].map(name=>({name,value:data[name]||0}))}] });
        const lanes = pairs(data.backlogByLane); charts.lanes.setOption({ color:colors.palette, textStyle:colors.textStyle, tooltip:{trigger:'axis'}, xAxis:{...colors.axis,type:'value'}, yAxis:{...colors.axis,type:'category',data:lanes.map(x=>x[0])}, series:[{type:'bar',data:lanes.map(x=>x[1])}] });
        const failures = pairs(data.failuresByActionKey).slice(0,10); charts.failures.setOption({ color:colors.palette, textStyle:colors.textStyle, tooltip:{trigger:'axis'}, xAxis:{...colors.axis,type:'value'}, yAxis:{...colors.axis,type:'category',data:failures.map(x=>x[0])}, series:[{type:'bar',data:failures.map(x=>x[1])}] });
    }
    root.querySelector('[data-refresh]')?.addEventListener('click', load);
    window.addEventListener('mule:control-plane:changed', event => { if (['all','dashboard','actions'].includes(event.detail?.scope)) load(); });
    window.addEventListener('resize', () => Object.values(charts).forEach(chart => chart.resize()));
    window.setInterval(load, 15000); load();
})();
