(() => {
    const root = document.querySelector('[data-recovery]');
    if (!root || !window.agGrid || !window.echarts) return;
    const token = root.querySelector('input[name="__RequestVerificationToken"]')?.value;
    const chartHost = root.querySelector('#muleRecoveryChart');
    const recurrencePanel = root.querySelector('[data-recurrence-panel]');
    const gridHost = root.querySelector('#muleRecoveryGrid');
    const dialog = root.querySelector('[data-replay-dialog]');
    let range = { unit: 'hours', value: 3 };
    let refreshTimer;
    let fitTimer;
    let lastGroups = [];
    const chart = echarts.init(chartHost);
    const grid = agGrid.createGrid(gridHost, {
        theme: theme(), rowHeight: 44, headerHeight: 34,
        rowSelection: { mode: 'multiRow', checkboxes: params => params.data.eligible, headerCheckbox: true, isRowSelectable: node => node.data?.eligible },
        getRowId: params => params.data.actionId,
        defaultColDef: { sortable: true, resizable: true, minWidth: 74 },
        suppressHorizontalScroll: true,
        onSelectionChanged: updateSelection,
        onGridReady: fitColumns,
        onGridSizeChanged: fitColumns,
        columnDefs: [
            { field: 'actionKey.value', headerName: 'Action', minWidth: 115, flex: 1.15 },
            { field: 'serviceId.value', headerName: 'Service', minWidth: 96, flex: .78 },
            { field: 'traceId', headerName: 'Trace ID', minWidth: 112, flex: 1, cellRenderer: copyCell },
            { field: 'correlationId', headerName: 'Correlation', minWidth: 108, flex: .95, cellRenderer: copyCell },
            { field: 'lane', minWidth: 68, flex: .62 },
            { field: 'attempts', minWidth: 64, maxWidth: 78, flex: .52 },
            { field: 'failureFingerprint', headerName: 'Failure', minWidth: 155, flex: 1.45, cellRenderer: errorCell },
            { field: 'failedOnUtc', headerName: 'Failed', minWidth: 102, flex: .85, valueFormatter: params => formatDate(params.value) }
        ]
    });

    function color(name, fallback) { return getComputedStyle(root).getPropertyValue(name).trim() || fallback; }
    function theme() { return agGrid.themeQuartz.withParams({ accentColor: color('--z-primary', '#7653b6'), backgroundColor: color('--z-surface', '#fff'), foregroundColor: color('--z-text', '#201b2a'), borderColor: color('--z-border', '#ddd7e7'), headerBackgroundColor: color('--z-subtle', '#f2eef7'), oddRowBackgroundColor: color('--z-canvas', '#faf9fc'), fontSize: 11, spacing: 6, wrapperBorderRadius: 0 }); }
    async function load() {
        clearTimeout(refreshTimer);
        const url = new URL(root.dataset.preview, window.location.href);
        url.searchParams.set(range.unit, range.value);
        const filters = { search: '[data-search]', lane: '[data-lane]', actionKey: '[data-action-key]' };
        Object.entries(filters).forEach(([key, selector]) => { const value = root.querySelector(selector).value.trim(); if (value) url.searchParams.set(key, value); });
        try {
            const response = await fetch(url, { headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error(await response.text());
            const data = await response.json();
            const recurring = data.groups.filter(item => item.count > 1);
            setMetric('total-failed', data.totalFailures); setMetric('shown', data.returned); setMetric('replayable', data.eligible); setMetric('repeated-patterns', recurring.length);
            grid.setGridOption('rowData', data.candidates);
            fitColumns();
            root.querySelector('[data-result-count]').textContent = `${data.returned.toLocaleString()} ${data.returned === 1 ? 'failure' : 'failures'}`;
            lastGroups = data.groups; renderChart(lastGroups);
            root.querySelector('[data-updated]').textContent = `Updated ${new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
            root.querySelector('[data-feedback]').textContent = '';
        } catch (error) { root.querySelector('[data-feedback]').textContent = error.message || 'Unable to load recovery data.'; }
    }
    function fitColumns() {
        clearTimeout(fitTimer);
        fitTimer = setTimeout(() => {
            if (gridHost.clientWidth > 0 && !grid.isDestroyed()) grid.sizeColumnsToFit({ defaultMinWidth: 52 });
        }, 80);
    }
    function setMetric(name, value) { const node = root.querySelector(`[data-metric="${name}"]`); node.textContent = Number(value || 0).toLocaleString(); node.classList.remove('mule-skeleton'); }
    function renderChart(groups) {
        const recurring = (groups || []).filter(item => item.count > 1).slice(0, 6).reverse();
        const hasRecurrence = recurring.length > 0;
        root.classList.toggle('has-recurrence', hasRecurrence);
        recurrencePanel.hidden = !hasRecurrence;
        if (!hasRecurrence) { chart.clear(); return; }
        chart.setOption({
            animation: false,
            tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, valueFormatter: count => `${count} affected actions` },
            grid: { left: 16, right: 44, top: 4, bottom: 8, containLabel: true },
            xAxis: { type: 'value', minInterval: 1, axisLabel: { color: color('--z-muted', '#666'), fontSize: 9 }, splitLine: { lineStyle: { color: color('--z-border', '#ddd') } } },
            yAxis: { type: 'category', data: recurring.map(item => `${value(item.actionKey)} · ${item.error}`), axisLabel: { color: color('--z-muted', '#666'), fontSize: 9, overflow: 'truncate', width: 360 } },
            series: [{ name: 'Affected actions', type: 'bar', barMaxWidth: 14, label: { show: true, position: 'right', color: color('--z-text', '#201b2a'), fontSize: 9 }, itemStyle: { color: color('--z-primary', '#7653b6'), borderRadius: [0, 3, 3, 0] }, data: recurring.map(item => item.count) }]
        }, true);
        requestAnimationFrame(() => chart.resize());
    }
    function copyCell(params) { const host = document.createElement('div'); host.className = 'mule-copy-cell'; const span = document.createElement('span'); span.textContent = params.value || '—'; span.title = params.value || ''; host.append(span); if (params.value) { const button = document.createElement('button'); button.title = 'Copy'; button.setAttribute('aria-label', `Copy ${params.colDef.headerName}`); button.innerHTML = '<i class="bi bi-copy"></i>'; button.addEventListener('click', event => { event.stopPropagation(); navigator.clipboard.writeText(params.value); }); host.append(button); } return host; }
    function errorCell(params) { const host = document.createElement('div'); host.className = 'mule-error-cell mule-copy-cell'; host.innerHTML = `<div><strong>${escapeHtml(params.data.failureFingerprint)}</strong><small title="${escapeHtml(params.data.error)}">${escapeHtml(params.data.error)}</small></div>`; const button = document.createElement('button'); button.title = 'Copy error'; button.setAttribute('aria-label', 'Copy error'); button.innerHTML = '<i class="bi bi-copy"></i>'; button.addEventListener('click', event => { event.stopPropagation(); navigator.clipboard.writeText(params.data.error); }); host.append(button); return host; }
    function updateSelection() { const count = grid.getSelectedRows().length; const button = root.querySelector('[data-replay]'); button.disabled = count === 0; root.querySelector('[data-replay-label]').textContent = count ? `Replay ${count}` : 'Replay selected'; }
    root.querySelector('[data-replay]').addEventListener('click', () => { const count = grid.getSelectedRows().length; root.querySelector('[data-selected-count]').textContent = count; dialog.showModal(); });
    root.querySelectorAll('[data-close]').forEach(button => button.addEventListener('click', () => dialog.close()));
    root.querySelector('[data-replay-form]').addEventListener('submit', async event => {
        event.preventDefault(); const selected = grid.getSelectedRows(); if (!selected.length) return;
        const response = await fetch(root.dataset.execute, { method: 'POST', headers: { 'Content-Type': 'application/json', RequestVerificationToken: token }, body: JSON.stringify({ actionIds: selected.map(item => item.actionId), reason: root.querySelector('[data-reason]').value.trim(), allowParallelReplay: root.querySelector('[data-parallel]').checked }) });
        if (!response.ok) { const error = root.querySelector('[data-dialog-error]'); error.textContent = await response.text(); error.hidden = false; return; }
        const batch = await response.json(); dialog.close(); root.querySelector('[data-feedback]').textContent = `${batch.queued} replay commands queued.`; await watchBatch(batch.batchId); await load();
    });
    async function watchBatch(batchId) { for (let attempt = 0; attempt < 30; attempt++) { await new Promise(resolve => setTimeout(resolve, 350)); const url = new URL(root.dataset.batch, window.location.href); url.searchParams.set('batchId', batchId); const response = await fetch(url); if (!response.ok) continue; const batch = await response.json(); if (batch.queued > 0) continue; root.querySelector('[data-feedback]').textContent = `${batch.completed} completed, ${batch.failed} failed, ${batch.rejected} rejected.`; return; } }
    let filterTimer; ['[data-search]', '[data-lane]', '[data-action-key]'].forEach(selector => root.querySelector(selector).addEventListener('input', () => { clearTimeout(filterTimer); filterTimer = setTimeout(load, 250); }));
    root.querySelector('[data-refresh]').addEventListener('click', load);
    root.querySelectorAll('[data-hours], [data-days]').forEach(button => button.addEventListener('click', () => { const unit = button.hasAttribute('data-hours') ? 'hours' : 'days'; range = { unit, value: Number(button.dataset[unit]) }; root.querySelectorAll('[data-hours], [data-days]').forEach(item => item.setAttribute('aria-pressed', String(item === button))); load(); }));
    window.addEventListener('mule:control-plane:changed', event => { if (['all', 'actions'].includes(event.detail?.scope)) { clearTimeout(refreshTimer); refreshTimer = setTimeout(load, 220); } });
    window.addEventListener('resize', () => chart.resize());
    new MutationObserver(() => { grid.setGridOption('theme', theme()); renderChart(lastGroups); }).observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    function value(item) { return item?.value || item || ''; } function formatDate(value) { return value ? new Date(value).toLocaleString() : '—'; } function escapeHtml(value) { const node = document.createElement('span'); node.textContent = value ?? ''; return node.innerHTML; }
    load();
})();
