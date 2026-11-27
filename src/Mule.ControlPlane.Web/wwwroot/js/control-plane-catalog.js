(() => {
    const root = document.querySelector('[data-mcp-simple-grid]');
    if (!root || !window.agGrid) return;

    const kind = root.dataset.kind;
    const gridHost = root.querySelector('#mcpSimpleGrid');
    const search = root.querySelector('[data-grid-search]');
    const count = root.querySelector('[data-grid-count]');
    const statusButtons = [...root.querySelectorAll('[data-status-value]')];
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    let rows = [];
    let status = '';
    let range = { unit: 'hours', value: 3 };
    let compact = false;
    let request;
    let fitTimer;
    let searchTimer;

    function color(name, fallback) {
        return getComputedStyle(root).getPropertyValue(name).trim() || fallback;
    }

    function theme() {
        return agGrid.themeQuartz.withParams({
            accentColor: color('--z-primary', '#087a57'),
            backgroundColor: color('--z-surface', '#fff'),
            foregroundColor: color('--z-text', '#15251f'),
            borderColor: color('--z-border', '#d6e2dc'),
            headerBackgroundColor: color('--z-subtle', '#edf3f0'),
            headerTextColor: color('--z-muted', '#52675e'),
            oddRowBackgroundColor: color('--z-canvas', '#f6f8f7'),
            fontSize: 10,
            spacing: 6,
            wrapperBorderRadius: 0
        });
    }

    const agentColumns = [
        { field: 'serviceId', headerName: 'Service', pinned: 'left', minWidth: 155, flex: 1.1, cellRenderer: serviceCell },
        { field: 'instanceId', headerName: 'Instance ID', minWidth: 170, flex: 1.25, cellRenderer: identifierCell },
        { field: 'applicationVersion', headerName: 'Version', width: 90, minWidth: 80 },
        { field: 'lastSeenOnUtc', headerName: 'Last seen', minWidth: 140, flex: .9, cellRenderer: relativeCell },
        { field: 'pendingJournalEntries', headerName: 'Journal', width: 105, minWidth: 95, cellRenderer: journalCell },
        { field: 'lastAcknowledgedSequence', headerName: 'Sequence', width: 85, minWidth: 80 },
        { field: 'oldestJournalEntryOnUtc', headerName: 'Oldest pending', minWidth: 125, flex: .75, cellRenderer: relativeCell }
    ];
    const commandColumns = [
        { field: 'kind', headerName: 'Command', pinned: 'left', minWidth: 145, flex: 1, cellRenderer: commandCell },
        { field: 'status', width: 88, minWidth: 88, cellRenderer: statusCell },
        { field: 'serviceId', headerName: 'Service', minWidth: 125, flex: .85, cellRenderer: serviceCell },
        { field: 'traceId', headerName: 'Trace ID', minWidth: 125, flex: .95, cellRenderer: identifierCell },
        { field: 'relatedActionId', headerName: 'Action ID', minWidth: 130, flex: .95, cellRenderer: identifierCell },
        { field: 'commandId', headerName: 'Command ID', minWidth: 135, flex: 1, cellRenderer: identifierCell },
        { field: 'requestedBy', headerName: 'Requested by', minWidth: 90, flex: .7 },
        { field: 'createdOnUtc', headerName: 'Created', minWidth: 105, flex: .75, cellRenderer: relativeCell },
        { field: 'message', minWidth: 130, flex: 1, tooltipField: 'message' }
    ];

    const grid = agGrid.createGrid(gridHost, {
        theme: theme(),
        columnDefs: kind === 'agents' ? agentColumns : commandColumns,
        rowData: [],
        rowHeight: 45,
        headerHeight: 34,
        animateRows: false,
        defaultColDef: { sortable: true, resizable: true, minWidth: 70 },
        tooltipShowDelay: 350,
        getRowId: params => kind === 'agents' ? params.data.instanceId : params.data.commandId,
        onGridReady: fitColumns,
        onGridSizeChanged: fitColumns
    });

    function element(className, primary, secondary) {
        const node = document.createElement('span');
        node.className = className;
        const strong = document.createElement('strong');
        strong.textContent = primary || '—';
        node.append(strong);
        if (secondary) {
            const small = document.createElement('small');
            small.textContent = secondary;
            node.append(small);
        }
        return node;
    }

    function serviceCell(params) {
        const target = kind === 'commands' && params.data.targetInstanceId ? ` · ${params.data.targetInstanceId}` : '';
        return element('mule-catalog-primary', params.data.serviceId, `${params.data.environment}${target}`);
    }

    function commandCell(params) {
        return element('mule-catalog-primary', params.value, params.data.correlationId || null);
    }

    function identifierCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-catalog-mono';
        const value = params.value || '—';
        const text = document.createElement('span');
        text.textContent = value;
        node.append(text);
        node.title = params.value || '';
        if (params.value && navigator.clipboard?.writeText) {
            const copy = document.createElement('button');
            copy.type = 'button';
            copy.className = 'mule-catalog-copy';
            copy.title = 'Copy';
            copy.setAttribute('aria-label', `Copy ${params.colDef.headerName || 'identifier'}`);
            copy.innerHTML = '&#x2398;';
            copy.addEventListener('click', event => {
                event.stopPropagation();
                navigator.clipboard.writeText(String(params.value));
            });
            node.append(copy);
        }
        return node;
    }

    function statusCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-catalog-status';
        node.dataset.status = String(params.value || '').toLowerCase();
        node.textContent = params.value || 'Unknown';
        return node;
    }

    function journalCell(params) {
        const pending = Number(params.value || 0);
        const node = document.createElement('span');
        node.className = `mule-journal-state${pending ? ' has-pending' : ''}`;
        const dot = document.createElement('i');
        dot.setAttribute('aria-hidden', 'true');
        const label = document.createElement('span');
        label.textContent = pending ? `${pending.toLocaleString()} pending` : 'Synchronized';
        node.append(dot, label);
        return node;
    }

    function relativeCell(params) {
        if (!params.value) return element('mule-catalog-relative', '—');
        return element('mule-catalog-relative', relativeDate(params.value), formatDate(params.value));
    }

    function formatDate(value) {
        const date = new Date(value);
        return Number.isNaN(date.getTime()) ? '—' : date.toLocaleString([], { dateStyle: 'short', timeStyle: 'short' });
    }

    function relativeDate(value) {
        const date = new Date(value);
        if (Number.isNaN(date.getTime())) return '—';
        const seconds = Math.round((date.getTime() - Date.now()) / 1000);
        const absolute = Math.abs(seconds);
        const formatter = new Intl.RelativeTimeFormat(undefined, { numeric: 'auto' });
        if (absolute < 60) return formatter.format(seconds, 'second');
        if (absolute < 3600) return formatter.format(Math.round(seconds / 60), 'minute');
        if (absolute < 86400) return formatter.format(Math.round(seconds / 3600), 'hour');
        return formatter.format(Math.round(seconds / 86400), 'day');
    }

    function filteredRows() {
        const term = search?.value.trim().toLocaleLowerCase() || '';
        return rows.filter(row => {
            if (status && row.status !== status) return false;
            if (!term) return true;
            return Object.values(row).some(value => String(value ?? '').toLocaleLowerCase().includes(term));
        });
    }

    function applyFilters() {
        const visible = filteredRows();
        grid.setGridOption('rowData', visible);
        count.textContent = `${visible.length.toLocaleString()} ${kind === 'agents' ? (visible.length === 1 ? 'agent' : 'agents') : (visible.length === 1 ? 'command' : 'commands')}`;
    }

    async function load() {
        request?.abort();
        request = new AbortController();
        try {
            const url = new URL(root.dataset.source, location.href);
            url.searchParams.set(range.unit, String(range.value));
            const response = await fetch(url, {
                headers: { Accept: 'application/json' },
                signal: request.signal
            });
            if (!response.ok) throw new Error('Control Plane catalog unavailable');
            const data = await response.json();
            rows = data.items || [];
            applyFilters();
        } catch (error) {
            if (error.name !== 'AbortError') count.textContent = `Unable to load ${kind}`;
        }
    }

    function fitColumns() {
        clearTimeout(fitTimer);
        fitTimer = setTimeout(() => {
            if (!grid.isDestroyed()) grid.sizeColumnsToFit();
        }, 160);
    }

    search?.addEventListener('input', () => {
        clearTimeout(searchTimer);
        searchTimer = setTimeout(applyFilters, 120);
    });
    statusButtons.forEach(button => button.addEventListener('click', () => {
        status = button.dataset.statusValue;
        statusButtons.forEach(candidate => candidate.setAttribute('aria-pressed', String(candidate === button)));
        applyFilters();
    }));
    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        const value = Number(button.dataset[unit]);
        if (range.unit === unit && range.value === value) return;
        range = { unit, value };
        rangeButtons.forEach(candidate => candidate.setAttribute('aria-pressed', String(candidate === button)));
        load();
    }));
    root.querySelector('[data-refresh]')?.addEventListener('click', load);
    root.querySelector('[data-density]')?.addEventListener('click', event => {
        compact = !compact;
        grid.setGridOption('rowHeight', compact ? 35 : 45);
        event.currentTarget.setAttribute('aria-pressed', String(compact));
    });
    root.querySelector('[data-fit-columns]')?.addEventListener('click', fitColumns);
    window.addEventListener('mule:control-plane:changed', event => {
        const scopes = kind === 'agents' ? ['all', 'instances'] : ['all', 'commands'];
        if (scopes.includes(event.detail?.scope)) load();
    });

    const renderTheme = () => grid.setGridOption('theme', theme());
    document.addEventListener('zoorce:theme-preset-change', renderTheme);
    document.addEventListener('zoorce:theme-change', renderTheme);
    document.addEventListener('zoorce:theme-changed', renderTheme);
    const observer = new MutationObserver(renderTheme);
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    window.addEventListener('pagehide', () => {
        observer.disconnect();
        request?.abort();
        grid.destroy();
    }, { once: true });
    load();
})();
