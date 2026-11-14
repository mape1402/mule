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
    async function load() {
        const response = await fetch(root.dataset.source, { headers: { Accept: 'application/json' } });
        if (!response.ok) return;
        const data = await response.json();
        root.querySelectorAll('[data-metric]').forEach(node => node.textContent = Number(data[node.dataset.metric] || 0).toLocaleString());
        const activity = data.activity || [];
        charts.activity.setOption({ tooltip:{trigger:'axis'}, legend:{data:['Created','Completed','Failed','Cancelled']}, xAxis:{type:'category',data:activity.map(x=>new Date(x.bucketOnUtc).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit'}))}, yAxis:{type:'value'}, series:[['Created','created'],['Completed','completed'],['Failed','failed'],['Cancelled','cancelled']].map(x=>({name:x[0],type:'line',showSymbol:false,data:activity.map(p=>p[x[1]])})) });
        charts.status.setOption({ tooltip:{trigger:'item'}, series:[{type:'pie',radius:['45%','72%'],data:['pending','locked','completed','failed','cancelled'].map(name=>({name,value:data[name]||0}))}] });
        const lanes = pairs(data.backlogByLane); charts.lanes.setOption({ tooltip:{trigger:'axis'}, xAxis:{type:'value'}, yAxis:{type:'category',data:lanes.map(x=>x[0])}, series:[{type:'bar',data:lanes.map(x=>x[1])}] });
        const failures = pairs(data.failuresByActionKey).slice(0,10); charts.failures.setOption({ tooltip:{trigger:'axis'}, xAxis:{type:'value'}, yAxis:{type:'category',data:failures.map(x=>x[0])}, series:[{type:'bar',data:failures.map(x=>x[1])}] });
    }
    root.querySelector('[data-refresh]')?.addEventListener('click', load);
    window.addEventListener('mule:control-plane:changed', event => { if (['all','dashboard','actions'].includes(event.detail?.scope)) load(); });
    window.addEventListener('resize', () => Object.values(charts).forEach(chart => chart.resize()));
    window.setInterval(load, 15000); load();
})();
