(() => {
    const root = document.querySelector('[data-mule-results]');
    if (!root || !window.agGrid) return;
    const workspace = root.querySelector('[data-workspace]');
    const inspector = root.querySelector('[data-inspector]');
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    let range = { unit: 'hours', value: 3 };
    let timer;
    let selected;
    let tenantVisible = false;

    function color(name, fallback) {
        return getComputedStyle(root).getPropertyValue(name).trim() || fallback;
    }

    function theme() {
        return agGrid.themeQuartz.withParams({
            accentColor: color('--z-primary', '#7557a8'),
            backgroundColor: color('--z-surface', '#fff'),
            foregroundColor: color('--z-text', '#211d28'),
            borderColor: color('--z-border', '#ded9e7'),
            headerBackgroundColor: color('--z-subtle', '#f3f0f7'),
            oddRowBackgroundColor: color('--z-canvas', '#faf9fb'),
            fontSize: 10,
            spacing: 6,
            wrapperBorderRadius: 0
        });
    }

    const grid = agGrid.createGrid(root.querySelector('#muleResultsGrid'), {
        theme: theme(),
        columnDefs: [
            { field: 'actionKey', headerName: 'Action', pinned: 'left', minWidth: 150, flex: 1.1, cellRenderer: actionCell },
            { field: 'serviceId', headerName: 'Service / Agent', minWidth: 145, flex: 1, cellRenderer: serviceCell },
            { field: 'tenant', headerName: 'Tenant', minWidth: 110, flex: .75, cellRenderer: copyCell },
            { field: 'status', headerName: 'Status', minWidth: 85, flex: .6, cellRenderer: statusCell },
            { field: 'latestPercent', headerName: 'Progress', minWidth: 130, flex: .9, cellRenderer: progressCell },
            { field: 'hasResult', headerName: 'Output', minWidth: 115, flex: .8, cellRenderer: resultCell },
            { field: 'updatedOnUtc', headerName: 'Updated', minWidth: 105, flex: .7, cellRenderer: dateCell }
        ],
        defaultColDef: { sortable: true, resizable: true },
        rowHeight: 47,
        headerHeight: 35,
        getRowId: params => params.data.actionId,
        rowSelection: { mode: 'singleRow', checkboxes: false },
        onRowClicked: event => inspect(event.data),
        onGridReady: fit,
        onGridSizeChanged: fit
    });

    async function load() {
        const query = new URLSearchParams({ search: root.querySelector('[data-search]').value.trim() });
        query.set(range.unit, String(range.value));
        const tenant = root.querySelector('[data-tenant]').value.trim();
        const resource = root.querySelector('[data-resource]').value.trim();
        if (tenant) query.set('tenant', tenant);
        if (resource) query.set('resource', resource);
        try {
            const response = await fetch(`${root.dataset.source}&${query}`, { headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error('Progress and outputs unavailable');
            const rows = await response.json();
            grid.setGridOption('rowData', rows);
            root.querySelector('[data-count]').textContent = `${rows.length.toLocaleString()} ${rows.length === 1 ? 'action' : 'actions'}`;
            tenantVisible = rows.some(row => row.tenant) || Boolean(tenant);
            grid.setColumnsVisible(['tenant'], tenantVisible && !selected);
            fit();
        } catch {
            grid.setGridOption('rowData', []);
            root.querySelector('[data-count]').textContent = 'Progress and outputs unavailable';
        }
    }

    async function inspect(row) {
        selected = row;
        workspace.classList.add('inspector-open');
        inspector.removeAttribute('inert');
        inspector.setAttribute('aria-hidden', 'false');
        grid.setColumnsVisible(['tenant', 'updatedOnUtc'], false);
        root.querySelector('[data-title]').textContent = row.actionKey;
        try {
            const response = await fetch(`${root.dataset.details}&actionId=${encodeURIComponent(row.actionId)}`);
            if (!response.ok) throw new Error('Details unavailable');
            const details = await response.json();
            renderProperties(details.action);
            const result = details.result;
            const resultContent = root.querySelector('[data-result]');
            const resultEmpty = root.querySelector('[data-result-empty]');
            const copyResult = root.querySelector('[data-copy-result]');
            resultContent.hidden = !result;
            resultEmpty.hidden = Boolean(result);
            copyResult.hidden = !result;
            resultContent.textContent = result?.payload || 'Payload not published';
            resultEmpty.textContent = outputLabel(details.action);
            root.querySelector('[data-progress-count]').textContent = `${details.progress.length} updates`;
            root.querySelector('[data-progress]').innerHTML = details.progress.map(item => `<li><div><strong>${escapeHtml(item.percent == null ? 'Update' : `${item.percent}%`)}</strong><span>${escapeHtml(item.message || '')}</span></div><pre>${escapeHtml(item.payload || 'Payload not published')}</pre></li>`).join('');
        } catch {
            root.querySelector('[data-progress]').innerHTML = '<li>Unable to load details.</li>';
        }
        fit();
    }

    function renderProperties(row) {
        const fields = [
            ['Status', row.status, false],
            ['Action ID', row.actionId, true], ['Correlation ID', row.correlationId, true],
            ['Service', row.serviceId, false], ['Agent', row.instanceId, true],
            ['Environment', row.environment, false], ['Lane', row.lane, false],
            ['Tenant', row.tenant, true], ['Resource', row.resource, true]
        ];
        root.querySelector('[data-properties]').replaceChildren(...fields.filter(([, value]) => value).map(([label, value, copy]) => {
            const wrapper = document.createElement('div');
            const term = document.createElement('dt'); term.textContent = label;
            const description = document.createElement('dd'); description.textContent = value; description.title = value;
            wrapper.append(term, description);
            if (copy) wrapper.append(copyButton(value, label));
            return wrapper;
        }));
    }

    function close() {
        workspace.classList.remove('inspector-open');
        inspector.setAttribute('aria-hidden', 'true');
        inspector.setAttribute('inert', '');
        selected = null;
        grid.setColumnsVisible(['tenant'], tenantVisible);
        grid.setColumnsVisible(['updatedOnUtc'], true);
        grid.deselectAll();
        fit();
    }

    function fit() {
        window.setTimeout(() => { if (!grid.isDestroyed()) grid.sizeColumnsToFit(); }, 100);
    }

    function actionCell(params) {
        return params.data ? `<div class="mule-results-action"><strong>${escapeHtml(params.data.actionKey)}</strong><small>${escapeHtml(params.data.actionId)}</small></div>` : '';
    }

    function serviceCell(params) {
        return params.data ? `<div class="mule-results-action"><strong>${escapeHtml(params.data.serviceId)}</strong><small>${escapeHtml(params.data.instanceId)} · ${escapeHtml(params.data.environment)}</small></div>` : '';
    }

    function copyCell(params) {
        if (!params.value) return '—';
        const node = document.createElement('div'); node.className = 'mule-results-copy-cell';
        const text = document.createElement('span'); text.textContent = params.value; text.title = params.value;
        node.append(text, copyButton(params.value, params.colDef.headerName)); return node;
    }

    function progressCell(params) {
        if (!params.data) return '';
        const percent = params.data.latestPercent;
        const label = percent == null ? `${params.data.progressEntries} updates` : `${percent}%`;
        return `<div class="mule-results-progress"><div><i style="width:${Math.max(0, Math.min(100, percent || 0))}%"></i></div><span>${escapeHtml(label)}</span></div>`;
    }

    function statusCell(params) {
        const status = params.value || 'Unknown';
        return `<span class="mcp-status" data-status="${escapeHtml(status.toLowerCase())}">${escapeHtml(status)}</span>`;
    }

    function resultCell(params) {
        if (params.value) return '<span class="mule-results-status done">Available</span>';
        const active = ['Pending', 'Locked'].includes(params.data?.status);
        return `<span class="mule-results-status ${active ? 'waiting' : 'missing'}">${active ? 'Awaiting output' : 'Not produced'}</span>`;
    }

    function outputLabel(row) {
        if (['Pending', 'Locked'].includes(row.status)) return 'This action is still running and has not published an output yet.';
        if (row.status === 'Failed') return 'The action failed before publishing an output.';
        if (row.status === 'Cancelled') return 'The action was cancelled before publishing an output.';
        if (row.status === 'Replayed') return 'The original action did not publish an output. Its replay is tracked as a separate action.';
        return 'The action completed without publishing an output.';
    }

    function dateCell(params) {
        return params.value ? new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(params.value)) : '—';
    }

    function copyButton(value, label) {
        const button = document.createElement('button'); button.type = 'button'; button.className = 'mule-results-copy';
        button.title = `Copy ${label}`; button.innerHTML = '<i class="bi bi-copy"></i>';
        button.addEventListener('click', event => { event.stopPropagation(); navigator.clipboard?.writeText(String(value)); });
        return button;
    }

    function escapeHtml(value) {
        const element = document.createElement('span'); element.textContent = value ?? ''; return element.innerHTML;
    }

    root.querySelectorAll('[data-search], [data-tenant], [data-resource]').forEach(input => input.addEventListener('input', () => {
        clearTimeout(timer); timer = setTimeout(load, 300);
    }));
    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        range = { unit, value: Number(button.dataset[unit]) };
        rangeButtons.forEach(item => item.setAttribute('aria-pressed', String(item === button)));
        load();
    }));
    root.querySelector('[data-refresh]').addEventListener('click', load);
    root.querySelector('[data-fit]').addEventListener('click', fit);
    root.querySelector('[data-close]').addEventListener('click', close);
    root.querySelector('[data-copy-result]').addEventListener('click', () => navigator.clipboard?.writeText(root.querySelector('[data-result]').textContent));
    window.addEventListener('mule:control-plane:changed', event => { if (['all', 'actions'].includes(event.detail?.scope)) load(); });
    const observer = new MutationObserver(() => grid.setGridOption('theme', theme()));
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    window.addEventListener('pagehide', () => { clearTimeout(timer); observer.disconnect(); grid.destroy(); });
    load();
})();
