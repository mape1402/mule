(() => {
    const root = document.querySelector('[data-mcp-actions]');
    if (!root || !window.agGrid) return;

    let selected;
    let pendingCommand;
    const token = root.querySelector('input[name="__RequestVerificationToken"]')?.value;
    const inspector = root.querySelector('[data-inspector]');
    const dialog = root.querySelector('[data-command-dialog]');
    const dialogForm = root.querySelector('[data-command-form]');
    const feedback = root.querySelector('[data-feedback]');
    const grid = agGrid.createGrid(document.getElementById('mcpActionsGrid'), {
        theme: 'legacy',
        columnDefs: [
            { field: 'actionKey', headerName: 'Action', flex: 1, minWidth: 130 },
            { field: 'traceId', headerName: 'Trace ID', flex: 1.35, minWidth: 160, cellClass: 'mcp-id', valueFormatter: identifier },
            { field: 'actionId', headerName: 'Action ID', flex: 1.3, minWidth: 165, cellClass: 'mcp-id' },
            { field: 'serviceId', headerName: 'Service', flex: .7, minWidth: 105 },
            { field: 'status', width: 100, minWidth: 100, maxWidth: 100, cellRenderer: statusCell },
            { field: 'attempts', width: 76, minWidth: 76, maxWidth: 76 },
            { field: 'updatedOnUtc', headerName: 'Updated', width: 132, minWidth: 132, maxWidth: 132, valueFormatter: value => formatCompactDate(value.value) }
        ],
        rowModelType: 'infinite',
        cacheBlockSize: 50,
        maxBlocksInCache: 4,
        rowSelection: { mode: 'singleRow', checkboxes: false, headerCheckbox: false },
        enableCellTextSelection: true,
        ensureDomOrder: true,
        suppressHorizontalScroll: true,
        onRowClicked: event => inspect(event.data),
        onGridReady: event => adjustColumns(event.api),
        onGridSizeChanged: event => adjustColumns(event.api),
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
                if (!response.ok) {
                    params.failCallback();
                    showFeedback('Unable to load actions.', true);
                    return;
                }
                const data = await response.json();
                root.querySelector('[data-result-count]').textContent = `${data.totalCount} ${data.totalCount === 1 ? 'action' : 'actions'}`;
                params.successCallback(data.items, data.totalCount);
            }
        };
    }

    const reload = () => grid.setGridOption('datasource', dataSource());

    async function inspect(row) {
        selected = row;
        inspector.hidden = false;
        root.querySelector('[data-inspector-status]').textContent = row.status;
        root.querySelector('[data-inspector-status]').dataset.status = row.status.toLowerCase();
        root.querySelector('[data-inspector-action]').textContent = row.actionKey;
        root.querySelector('[data-inspector-id]').textContent = row.actionId;
        root.querySelector('[data-inspector-data]').innerHTML = [
            ['Trace ID', row.traceId || '—', true],
            ['Correlation ID', row.correlationId || '—', true],
            ['Service', row.serviceId],
            ['Environment', row.environment],
            ['Lane', row.lane],
            ['Attempts', row.attempts],
            ['Next attempt', formatDate(row.nextAttemptOnUtc) || '—'],
            ['Created', formatDate(row.createdOnUtc)],
            ['Updated', formatDate(row.updatedOnUtc)]
        ].map(item => `<dt>${item[0]}</dt><dd${item[2] ? ' class="mcp-id"' : ''}>${escapeHtml(String(item[1] ?? '—'))}</dd>`).join('');

        const error = root.querySelector('[data-inspector-error]');
        error.hidden = !row.lastError;
        error.open = false;
        root.querySelector('[data-inspector-error-text]').textContent = row.lastError || '';

        const response = await fetch(`${root.dataset.events}&actionId=${encodeURIComponent(row.actionId)}`);
        const events = await response.json();
        root.querySelector('[data-events-count]').textContent = `${events.length} ${events.length === 1 ? 'event' : 'events'}`;
        root.querySelector('[data-events-list]').innerHTML = events.map(event => {
            const details = eventDetails(event);
            return `<li><div class="mcp-timeline-title"><strong>${escapeHtml(eventName(event))}</strong><span>#${event.sequence}</span></div>${details ? `<p>${escapeHtml(details)}</p>` : ''}<time>${escapeHtml(formatDate(event.occurredOnUtc))} · ${escapeHtml(event.instanceId || 'unknown')}</time></li>`;
        }).join('');
    }

    function command(kind) {
        if (!selected) return;
        pendingCommand = kind;
        const replay = kind === 'replay';
        root.querySelector('[data-dialog-eyebrow]').textContent = selected.actionKey;
        root.querySelector('[data-dialog-title]').textContent = replay ? 'Replay action' : 'Cancel action';
        root.querySelector('[data-dialog-copy]').textContent = replay
            ? 'A new durable action will be scheduled. The original record remains unchanged for audit.'
            : 'Cancellation only succeeds while the durable action is still pending.';
        root.querySelector('[data-reason-field]').hidden = !replay;
        root.querySelector('[data-command-reason]').value = replay ? 'Manual replay' : '';
        root.querySelector('[data-dialog-confirm]').textContent = replay ? 'Schedule replay' : 'Cancel action';
        root.querySelector('[data-dialog-confirm]').classList.toggle('danger', !replay);
        root.querySelector('[data-dialog-error]').hidden = true;
        dialog.showModal();
        if (replay) root.querySelector('[data-command-reason]').focus();
    }

    async function submitCommand(event) {
        event.preventDefault();
        if (!selected || !pendingCommand) return;
        const confirm = root.querySelector('[data-dialog-confirm]');
        const reason = pendingCommand === 'replay' ? root.querySelector('[data-command-reason]').value.trim() : null;
        confirm.disabled = true;
        const response = await fetch(root.dataset[pendingCommand], {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'RequestVerificationToken': token },
            body: JSON.stringify({
                actionId: selected.actionId,
                serviceId: selected.serviceId,
                environment: selected.environment,
                reason
            })
        });
        confirm.disabled = false;
        if (!response.ok) {
            const message = await response.text();
            const error = root.querySelector('[data-dialog-error]');
            error.textContent = message || 'The command could not be scheduled.';
            error.hidden = false;
            return;
        }

        const label = pendingCommand === 'replay' ? 'Replay scheduled.' : 'Cancellation scheduled.';
        dialog.close();
        pendingCommand = null;
        showFeedback(label);
        reload();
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
        grid.deselectAll();
    });
    root.querySelectorAll('[data-command]').forEach(button =>
        button.addEventListener('click', () => command(button.dataset.command)));
    root.querySelectorAll('[data-dialog-close]').forEach(button =>
        button.addEventListener('click', () => dialog.close()));
    dialogForm.addEventListener('submit', submitCommand);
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

    function formatCompactDate(value) {
        if (!value) return '—';
        return new Intl.DateTimeFormat(undefined, {
            month: 'short',
            day: 'numeric',
            hour: 'numeric',
            minute: '2-digit'
        }).format(new Date(value));
    }

    function statusCell(params) {
        const value = params.value || 'Unknown';
        return `<span class="mcp-status" data-status="${escapeHtml(value.toLowerCase())}">${escapeHtml(value)}</span>`;
    }

    function adjustColumns(api) {
        const width = document.getElementById('mcpActionsGrid').clientWidth;
        api.setColumnsVisible(['serviceId'], width >= 1080);
        api.setColumnsVisible(['updatedOnUtc'], width >= 820);
    }

    function showFeedback(message, error = false) {
        feedback.textContent = message;
        feedback.classList.toggle('danger', error);
        window.setTimeout(() => {
            if (feedback.textContent === message) feedback.textContent = '';
        }, 4000);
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
