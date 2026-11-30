(() => {
    const root = document.querySelector('[data-governance]');
    if (!root || !window.agGrid || !window.echarts) return;
    const token = root.querySelector('input[name="__RequestVerificationToken"]')?.value;
    const chartHost = root.querySelector('#muleGovernanceChart');
    const gridHost = root.querySelector('#muleGovernanceGrid');
    const dialog = root.querySelector('[data-limit-dialog]');
    let range = { unit: 'hours', value: 3 };
    let rows = [];
    let selected;
    let search = '';
    let refreshTimer;
    let lastEvents = [];

    const chart = echarts.init(chartHost);
    const grid = agGrid.createGrid(gridHost, {
        theme: theme(),
        rowHeight: 42,
        headerHeight: 34,
        getRowId: params => `${params.data.serviceId}:${params.data.environment}:${params.data.instanceId}:${params.data.key}`,
        defaultColDef: { sortable: true, resizable: true, minWidth: 70 },
        columnDefs: [
            { field: 'key', headerName: 'Policy', minWidth: 180, flex: 1.4, cellRenderer: policyCell },
            { field: 'serviceId', headerName: 'Service', minWidth: 120, flex: .9 },
            { field: 'instanceId', headerName: 'Agent', minWidth: 110, flex: .8 },
            { field: 'active', width: 72 },
            { field: 'concurrencyLimit', headerName: 'Limit', width: 68 },
            { field: 'throttled', width: 86 },
            { field: 'circuit', headerName: 'Circuit', width: 86, cellRenderer: circuitCell },
            { headerName: '', width: 116, sortable: false, resizable: false, cellRenderer: actionsCell }
        ]
    });

    function color(name, fallback) { return getComputedStyle(root).getPropertyValue(name).trim() || fallback; }
    function theme() {
        return agGrid.themeQuartz.withParams({
            accentColor: color('--z-primary', '#7653b6'), backgroundColor: color('--z-surface', '#fff'),
            foregroundColor: color('--z-text', '#201b2a'), borderColor: color('--z-border', '#ddd7e7'),
            headerBackgroundColor: color('--z-subtle', '#f2eef7'), oddRowBackgroundColor: color('--z-canvas', '#faf9fc'),
            fontSize: 11, spacing: 6, wrapperBorderRadius: 0
        });
    }

    async function load() {
        clearTimeout(refreshTimer);
        const url = new URL(root.dataset.snapshot, window.location.href);
        url.searchParams.set(range.unit, String(range.value));
        try {
            const response = await fetch(url, { headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error();
            const data = await response.json();
            setMetric('policies', data.policies); setMetric('active', data.active); setMetric('paused', data.paused);
            setMetric('open-circuits', data.openCircuits); setMetric('admitted', data.admitted); setMetric('throttled', data.throttled);
            rows = data.agents.flatMap(agent => agent.policies.map(policy => ({
                ...policy, serviceId: agent.serviceId.value || agent.serviceId, environment: agent.environment.value || agent.environment,
                instanceId: agent.instanceId.value || agent.instanceId,
                circuit: policy.circuitOpenUntilUtc && new Date(policy.circuitOpenUntilUtc) > new Date() ? 'Open' : 'Closed'
            })));
            applyFilter();
            lastEvents = data.recentEvents || [];
            renderChart(lastEvents);
            root.querySelector('[data-updated]').textContent = `Updated ${new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
            chartHost.classList.remove('mule-skeleton-block');
        } catch {
            root.querySelector('[data-feedback]').textContent = 'Unable to load governance data.';
        }
    }

    function setMetric(name, value) { const node = root.querySelector(`[data-metric="${name}"]`); node.textContent = Number(value || 0).toLocaleString(); node.classList.remove('mule-skeleton'); }
    function applyFilter() {
        const value = search.toLowerCase();
        const filtered = value ? rows.filter(row => [row.key, row.serviceId, row.environment, row.instanceId].some(item => item?.toLowerCase().includes(value))) : rows;
        grid.setGridOption('rowData', filtered);
        root.querySelector('[data-result-count]').textContent = `${filtered.length.toLocaleString()} ${filtered.length === 1 ? 'policy' : 'policies'}`;
        setTimeout(() => grid.sizeColumnsToFit(), 0);
    }

    function renderChart(events) {
        if (!events?.length) {
            chart.setOption({
                animationDuration: 180,
                title: {
                    text: 'No protective interventions',
                    subtext: 'No throttling or circuit openings in this range.',
                    left: 'center',
                    top: '38%',
                    textStyle: { color: color('--z-text', '#201b2a'), fontSize: 14, fontWeight: 650 },
                    subtextStyle: { color: color('--z-muted', '#666'), fontSize: 10, lineHeight: 18 }
                },
                xAxis: { show: false },
                yAxis: { show: false },
                series: []
            }, true);
            return;
        }
        const bucketMs = range.unit === 'hours' ? Math.max(5, range.value * 5) * 60000 : 86400000;
        const end = Date.now(); const start = end - (range.unit === 'hours' ? range.value * 3600000 : range.value * 86400000);
        const points = [];
        for (let time = start; time <= end; time += bucketMs) points.push({ time, throttled: 0, circuits: 0 });
        (events || []).forEach(item => {
            const time = new Date(item.occurredOnUtc).getTime(); const index = Math.max(0, Math.min(points.length - 1, Math.floor((time - start) / bucketMs)));
            if (String(item.type?.value || item.type).includes('throttled')) points[index].throttled++;
            else points[index].circuits++;
        });
        chart.setOption({
            animationDuration: 250, grid: { left: 42, right: 18, top: 34, bottom: 28 },
            tooltip: { trigger: 'axis' }, legend: { data: ['Throttled', 'Circuits opened'], textStyle: { color: color('--z-muted', '#666') } },
            xAxis: {
                type: 'category',
                boundaryGap: false,
                data: points.map(x => new Date(x.time).toLocaleString([], range.unit === 'hours'
                    ? { hour: '2-digit', minute: '2-digit' }
                    : { month: 'short', day: 'numeric' })),
                axisLabel: { color: color('--z-muted', '#666') }
            },
            yAxis: { type: 'value', minInterval: 1, axisLabel: { color: color('--z-muted', '#666') }, splitLine: { lineStyle: { color: color('--z-border', '#ddd') } } },
            series: [
                { name: 'Throttled', type: 'line', smooth: .2, symbol: 'none', lineStyle: { width: 2, color: color('--z-primary', '#7653b6') }, areaStyle: { opacity: .08 }, data: points.map(x => x.throttled) },
                { name: 'Circuits opened', type: 'line', symbol: 'none', lineStyle: { width: 2, color: '#d14343' }, data: points.map(x => x.circuits) }
            ]
        }, true);
    }

    function policyCell(params) { return `<div class="mule-policy-key"><strong>${escapeHtml(params.value)}</strong><small>${params.data.paused ? 'Paused' : 'Active'} · ${escapeHtml(params.data.environment)}</small></div>`; }
    function circuitCell(params) { return `<span class="mcp-status" data-status="${params.value === 'Open' ? 'failed' : 'completed'}">${params.value}</span>`; }
    function actionsCell(params) {
        const host = document.createElement('div'); host.className = 'mule-policy-actions';
        host.innerHTML = `<button data-op="limit" title="Set concurrency limit" aria-label="Set concurrency limit"><i class="bi bi-speedometer2"></i></button><button data-op="${params.data.paused ? 'resume' : 'pause'}" title="${params.data.paused ? 'Resume' : 'Pause'} policy" aria-label="${params.data.paused ? 'Resume' : 'Pause'} policy"><i class="bi bi-${params.data.paused ? 'play' : 'pause'}"></i></button><button data-op="reset-circuit" title="Reset circuit" aria-label="Reset circuit"><i class="bi bi-arrow-counterclockwise"></i></button>`;
        host.querySelectorAll('button').forEach(button => button.addEventListener('click', event => { event.stopPropagation(); runOperation(button.dataset.op, params.data); }));
        return host;
    }

    function runOperation(operation, row) {
        if (operation === 'limit') { selected = row; root.querySelector('[data-limit-title]').textContent = row.key; root.querySelector('[data-limit-input]').value = row.concurrencyLimit || 1; dialog.showModal(); return; }
        sendCommand(operation, row);
    }

    async function sendCommand(operation, row, limit) {
        const response = await fetch(root.dataset.command, { method: 'POST', headers: { 'Content-Type': 'application/json', RequestVerificationToken: token }, body: JSON.stringify({ operation, policyKey: row.key, limit, serviceId: row.serviceId, environment: row.environment, instanceId: row.instanceId, reason: 'Control Plane operation' }) });
        if (!response.ok) { root.querySelector('[data-feedback]').textContent = await response.text(); return; }
        const command = await response.json(); root.querySelector('[data-feedback]').textContent = 'Command queued.'; await watch(command.commandId);
    }

    async function watch(commandId) {
        for (let attempt = 0; attempt < 30; attempt++) {
            await new Promise(resolve => setTimeout(resolve, 300));
            const url = new URL(root.dataset.commandStatus, window.location.href);
            url.searchParams.set('commandId', commandId);
            const response = await fetch(url); if (!response.ok) continue;
            const result = await response.json(); if (result.status === 'Pending') continue;
            root.querySelector('[data-feedback]').textContent = result.status === 'Completed' ? (result.message || 'Command completed.') : (result.message || 'Command rejected.'); await load(); return;
        }
    }

    root.querySelector('[data-search]').addEventListener('input', event => { search = event.target.value.trim(); applyFilter(); });
    root.querySelector('[data-refresh]').addEventListener('click', load);
    root.querySelectorAll('[data-hours], [data-days]').forEach(button => button.addEventListener('click', () => { const unit = button.hasAttribute('data-hours') ? 'hours' : 'days'; range = { unit, value: Number(button.dataset[unit]) }; root.querySelectorAll('[data-hours], [data-days]').forEach(item => item.setAttribute('aria-pressed', String(item === button))); load(); }));
    root.querySelectorAll('[data-limit-close]').forEach(button => button.addEventListener('click', () => dialog.close()));
    root.querySelector('[data-limit-form]').addEventListener('submit', async event => { event.preventDefault(); const limit = Number(root.querySelector('[data-limit-input]').value); if (!Number.isInteger(limit) || limit < 1) return; dialog.close(); await sendCommand('set-limit', selected, limit); });
    window.addEventListener('mule:control-plane:changed', event => { if (['all', 'governance'].includes(event.detail?.scope)) { clearTimeout(refreshTimer); refreshTimer = setTimeout(load, 180); } });
    window.addEventListener('resize', () => chart.resize());
    new MutationObserver(() => { grid.setGridOption('theme', theme()); renderChart(lastEvents); }).observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    function escapeHtml(value) { const node = document.createElement('span'); node.textContent = value ?? ''; return node.innerHTML; }
    load();
})();
