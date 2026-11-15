(() => {
    const root = document.querySelector('[data-mcp-actions]');
    if (!root || !window.agGrid) return;

    let selected;
    const token = root.querySelector('input[name="__RequestVerificationToken"]')?.value;
    const inspector = root.querySelector('[data-inspector]');
    const grid = agGrid.createGrid(document.getElementById('mcpActionsGrid'), {
        theme: 'legacy',
        columnDefs: [
            { field: 'actionKey', headerName: 'Action', flex: 1.2, minWidth: 180 },
            { field: 'traceId', headerName: 'Trace ID', width: 275, cellClass: 'mcp-id', valueFormatter: identifier },
            { field: 'actionId', headerName: 'Action ID', width: 235, cellClass: 'mcp-id' },
            { field: 'correlationId', headerName: 'Correlation ID', width: 180, cellClass: 'mcp-id', valueFormatter: identifier },
            { field: 'status', width: 120 },
            { field: 'attempts', width: 95 },
            { field: 'lane', width: 120 },
            { field: 'serviceId', headerName: 'Service', width: 150 },
            { field: 'environment', width: 120 },
            { field: 'updatedOnUtc', headerName: 'Updated', width: 175, valueFormatter: value => formatDate(value.value) }
        ],
        rowModelType: 'infinite',
        cacheBlockSize: 50,
        maxBlocksInCache: 4,
        rowSelection: { mode: 'singleRow' },
        enableCellTextSelection: true,
        ensureDomOrder: true,
        onRowClicked: event => inspect(event.data),
        defaultColDef: { sortable: false, resizable: true }
    });

    function dataSource() {
        return {
            getRows: async params => {
                const page = Math.floor(params.startRow / 50) + 1;
                const query = new URLSearchParams({
                    page,
                    pageSize: 50,
                    search: root.querySelector('[data-search]').value
                });
                const status = root.querySelector('[data-status]').value;
                if (status) query.set('status', status);
                const response = await fetch(`${root.dataset.source}&${query}`);
                const data = await response.json();
                params.successCallback(data.items, data.totalCount);
            }
        };
    }

    const reload = () => grid.setGridOption('datasource', dataSource());

    async function inspect(row) {
        selected = row;
        inspector.hidden = false;
        root.querySelector('[data-inspector-id]').textContent = row.actionId;
        root.querySelector('[data-inspector-data]').innerHTML = [
            ['Trace ID', row.traceId || '—', true],
            ['Action ID', row.actionId, true],
            ['Correlation ID', row.correlationId || '—', true],
            ['Status', row.status],
            ['Action', row.actionKey],
            ['Service', row.serviceId],
            ['Environment', row.environment],
            ['Lane', row.lane],
            ['Attempts', row.attempts],
            ['Next attempt', formatDate(row.nextAttemptOnUtc) || '—'],
            ['Created', formatDate(row.createdOnUtc)],
            ['Updated', formatDate(row.updatedOnUtc)],
            ['Error', row.lastError || '—']
        ].map(item => `<dt>${item[0]}</dt><dd${item[2] ? ' class="mcp-id"' : ''}>${escapeHtml(String(item[1] ?? '—'))}</dd>`).join('');

        const response = await fetch(`${root.dataset.events}&actionId=${encodeURIComponent(row.actionId)}`);
        const events = await response.json();
        root.querySelector('[data-events-list]').innerHTML = events.map(event => {
            const details = eventDetails(event);
            return `<li><div class="mcp-timeline-title"><strong>${escapeHtml(eventName(event))}</strong><span>#${event.sequence}</span></div>${details ? `<p>${escapeHtml(details)}</p>` : ''}<time>${escapeHtml(formatDate(event.occurredOnUtc))} · ${escapeHtml(event.instanceId || 'unknown')}</time></li>`;
        }).join('');
    }

    async function command(kind) {
        if (!selected) return;
        const reason = kind === 'replay' ? window.prompt('Reason for replay', 'Manual replay') : null;
        if (kind === 'replay' && reason === null) return;
        if (kind === 'cancel' && !window.confirm('Cancel this pending action?')) return;
        const response = await fetch(root.dataset[kind], {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'RequestVerificationToken': token },
            body: JSON.stringify({
                actionId: selected.actionId,
                serviceId: selected.serviceId,
                environment: selected.environment,
                reason
            })
        });
        if (!response.ok) window.alert(await response.text());
    }

    const debounce = (fn, delay) => {
        let id;
        return () => {
            clearTimeout(id);
            id = setTimeout(fn, delay);
        };
    };

    root.querySelector('[data-search]').addEventListener('input', debounce(reload, 300));
    root.querySelector('[data-status]').addEventListener('change', reload);
    root.querySelector('[data-refresh]').addEventListener('click', reload);
    root.querySelector('[data-inspector-close]').addEventListener('click', () => {
        inspector.hidden = true;
        selected = null;
    });
    root.querySelectorAll('[data-command]').forEach(button =>
        button.addEventListener('click', () => command(button.dataset.command)));
    window.addEventListener('mule:control-plane:changed', event => {
        if (['all', 'actions'].includes(event.detail?.scope)) reload();
    });
    window.setInterval(reload, 15000);

    function identifier(params) {
        return params.value || '—';
    }

    function formatDate(value) {
        return value ? new Date(value).toLocaleString() : '';
    }

    function eventName(event) {
        if (event.kind === 'AttemptStarted') return `Attempt ${event.attempt || '?'} started`;
        if (event.kind === 'AttemptFailed') return `Attempt ${event.attempt || '?'} failed`;
        if (event.kind === 'RetryScheduled') return `Attempt ${event.attempt || '?'} retry scheduled`;
        if (event.kind === 'RetriesExhausted') return `Attempt ${event.attempt || '?'} exhausted retries`;
        return event.kind.replace(/([a-z])([A-Z])/g, '$1 $2');
    }

    function eventDetails(event) {
        const values = [];
        if (event.error) values.push(event.error.split(/\r?\n/, 1)[0].slice(0, 240));
        if (event.nextAttemptOnUtc) values.push(`Next: ${formatDate(event.nextAttemptOnUtc)}`);
        if (event.traceId) values.push(`Trace: ${event.traceId}`);
        return values.join(' · ');
    }

    function escapeHtml(value) {
        const node = document.createElement('div');
        node.textContent = value;
        return node.innerHTML;
    }

    reload();
})();
