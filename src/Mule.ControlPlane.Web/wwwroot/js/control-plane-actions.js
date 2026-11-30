(() => {
    const root = document.querySelector('[data-mcp-actions]');
    if (!root || !window.agGrid) return;

    const gridHost = root.querySelector('#mcpActionsGrid');
    const workspace = root.querySelector('[data-workspace]');
    const inspector = root.querySelector('[data-inspector]');
    const dialog = root.querySelector('[data-command-dialog]');
    const dialogForm = root.querySelector('[data-command-form]');
    const feedback = root.querySelector('[data-feedback]');
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    const token = root.querySelector('input[name="__RequestVerificationToken"]')?.value;
    let selected;
    let pendingCommand;
    let status = '';
    let range = { unit: 'hours', value: 3 };
    let compact = false;
    let searchTimer;
    let fitTimer;
    let tenantColumnsVisible = false;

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

    const columnDefs = [
        { field: 'actionKey', headerName: 'Action', pinned: 'left', minWidth: 130, flex: 1.05, cellRenderer: actionCell },
        { field: 'serviceId', headerName: 'Service / Agent', minWidth: 140, flex: 1.1, cellRenderer: serviceAgentCell },
        { field: 'tenant', headerName: 'Tenant', minWidth: 105, flex: .8, hide: true, cellRenderer: identifierCell },
        { field: 'resource', headerName: 'Resource', minWidth: 105, flex: .8, hide: true, cellRenderer: identifierCell },
        { field: 'traceId', headerName: 'Trace ID', minWidth: 110, flex: .9, cellRenderer: identifierCell },
        { field: 'correlationId', headerName: 'Correlation ID', minWidth: 105, flex: .85, cellRenderer: identifierCell },
        { field: 'actionId', headerName: 'Action ID', minWidth: 110, flex: .9, cellRenderer: identifierCell },
        { field: 'status', width: 90, minWidth: 90, maxWidth: 100, cellRenderer: statusCell },
        { field: 'attempts', width: 55, minWidth: 55, maxWidth: 65 },
        { field: 'updatedOnUtc', headerName: 'Updated', width: 95, minWidth: 95, cellRenderer: updatedCell }
    ];

    const grid = agGrid.createGrid(gridHost, {
        theme: theme(),
        columnDefs,
        rowModelType: 'infinite',
        datasource: dataSource(),
        cacheBlockSize: 50,
        maxBlocksInCache: 4,
        maxConcurrentDatasourceRequests: 1,
        blockLoadDebounceMillis: 80,
        rowHeight: 45,
        headerHeight: 34,
        getRowId: params => params.data.actionId,
        rowSelection: { mode: 'singleRow', checkboxes: false, headerCheckbox: false },
        defaultColDef: { sortable: false, resizable: true, minWidth: 60 },
        suppressMultiSort: true,
        onGridReady: fitColumns,
        onGridSizeChanged: fitColumns,
        onRowClicked: event => inspect(event.data)
    });

    function dataSource() {
        return {
            getRows: async params => {
                try {
                    const query = new URLSearchParams({
                        page: String(Math.floor(params.startRow / 50) + 1),
                        pageSize: '50',
                        search: root.querySelector('[data-search]').value.trim()
                    });
                    query.set(range.unit, String(range.value));
                    if (status) query.set('status', status);
                    const tenant = root.querySelector('[data-tenant-filter]').value.trim();
                    const resource = root.querySelector('[data-resource-filter]').value.trim();
                    if (tenant) query.set('tenant', tenant);
                    if (resource) query.set('resource', resource);
                    const response = await fetch(`${root.dataset.source}&${query}`, { headers: { Accept: 'application/json' } });
                    if (!response.ok) throw new Error('Actions unavailable');
                    const data = await response.json();
                    const hasTenantDimensions = Boolean(tenant || resource) || data.items.some(item => item.tenant || item.resource);
                    if (hasTenantDimensions !== tenantColumnsVisible) {
                        tenantColumnsVisible = hasTenantDimensions;
                        grid.setColumnsVisible(['tenant', 'resource'], hasTenantDimensions);
                        fitColumns();
                    }
                    root.querySelector('[data-result-count]').textContent = `${data.totalCount.toLocaleString()} matching ${data.totalCount === 1 ? 'action' : 'actions'}`;
                    params.successCallback(data.items, data.totalCount);
                } catch {
                    params.failCallback();
                    showFeedback('Unable to load actions.', true);
                }
            }
        };
    }

    function reload() {
        grid.setGridOption('datasource', dataSource());
    }

    async function inspect(row) {
        selected = row;
        workspace.classList.add('inspector-open');
        inspector.removeAttribute('inert');
        inspector.setAttribute('aria-hidden', 'false');
        grid.setColumnsVisible(['correlationId', 'updatedOnUtc'], false);

        const statusBadge = root.querySelector('[data-inspector-status]');
        statusBadge.textContent = row.status;
        statusBadge.dataset.status = row.status.toLowerCase();
        root.querySelector('[data-inspector-action]').textContent = row.actionKey;
        root.querySelector('[data-inspector-id]').textContent = row.actionId;
        root.querySelector('[data-inspector-updated]').textContent = formatRelativeDate(row.updatedOnUtc);
        const replayButton = root.querySelector('[data-command="replay"]');
        const cancelButton = root.querySelector('[data-command="cancel"]');
        replayButton.hidden = row.status !== 'Failed' || Boolean(row.replayActionId);
        cancelButton.hidden = row.status !== 'Pending';
        root.querySelector('[data-inspector-actions]').hidden = replayButton.hidden && cancelButton.hidden;
        renderInspectorData(row);

        const error = root.querySelector('[data-inspector-error]');
        error.hidden = !row.lastError;
        error.open = false;
        root.querySelector('[data-inspector-error-text]').textContent = row.lastError || '';
        fitColumns();

        try {
            const response = await fetch(`${root.dataset.events}&actionId=${encodeURIComponent(row.actionId)}`);
            if (!response.ok) throw new Error('Events unavailable');
            const events = await response.json();
            root.querySelector('[data-events-count]').textContent = `${events.length} ${events.length === 1 ? 'event' : 'events'}`;
            root.querySelector('[data-events-list]').innerHTML = events.map(event => {
                const details = eventDetails(event);
                const state = /Failed|Exhausted/i.test(event.kind) ? 'failed' : /Completed|Created/i.test(event.kind) ? 'done' : 'active';
                return `<li class="${state}"><span class="mule-step-dot"></span><div><div class="mule-timeline-title"><strong>${escapeHtml(eventName(event))}</strong><span>#${event.sequence}</span></div>${details ? `<p>${escapeHtml(details)}</p>` : ''}<time>${escapeHtml(formatDate(event.occurredOnUtc))} · ${escapeHtml(event.instanceId || 'unknown')}</time></div></li>`;
            }).join('');
        } catch {
            root.querySelector('[data-events-count]').textContent = 'Unavailable';
            root.querySelector('[data-events-list]').innerHTML = '';
        }
    }

    function closeInspector() {
        workspace.classList.remove('inspector-open');
        inspector.setAttribute('aria-hidden', 'true');
        inspector.setAttribute('inert', '');
        grid.setColumnsVisible(['correlationId', 'updatedOnUtc'], true);
        selected = null;
        grid.deselectAll();
        fitColumns();
    }

    function fitColumns() {
        clearTimeout(fitTimer);
        fitTimer = setTimeout(() => {
            if (!grid.isDestroyed()) grid.sizeColumnsToFit();
        }, 220);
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
        try {
            const response = await fetch(root.dataset[pendingCommand], {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', RequestVerificationToken: token },
                body: JSON.stringify({ actionId: selected.actionId, serviceId: selected.serviceId, environment: selected.environment, reason })
            });
            if (!response.ok) {
                const error = root.querySelector('[data-dialog-error]');
                error.textContent = await response.text() || 'The command could not be scheduled.';
                error.hidden = false;
                return;
            }
            const commandKind = pendingCommand;
            const command = await response.json();
            dialog.close();
            pendingCommand = null;
            showFeedback(`${commandKind === 'replay' ? 'Replay' : 'Cancellation'} command queued. Waiting for agent.`);
            await watchCommand(command.commandId, commandKind);
        } catch {
            const error = root.querySelector('[data-dialog-error]');
            error.textContent = 'The command could not be scheduled.';
            error.hidden = false;
        } finally {
            confirm.disabled = false;
        }
    }

    root.querySelector('[data-search]').addEventListener('input', () => {
        clearTimeout(searchTimer);
        searchTimer = setTimeout(reload, 300);
    });
    root.querySelectorAll('[data-tenant-filter], [data-resource-filter]').forEach(input => input.addEventListener('input', () => {
        clearTimeout(searchTimer);
        searchTimer = setTimeout(reload, 300);
    }));
    root.querySelectorAll('[data-status-value]').forEach(button => button.addEventListener('click', () => {
        status = button.dataset.statusValue;
        root.querySelectorAll('[data-status-value]').forEach(item => item.setAttribute('aria-pressed', String(item === button)));
        reload();
    }));
    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        const value = Number(button.dataset[unit]);
        if (range.unit === unit && range.value === value) return;
        range = { unit, value };
        rangeButtons.forEach(candidate => candidate.setAttribute('aria-pressed', String(candidate === button)));
        closeInspector();
        reload();
    }));
    root.querySelector('[data-refresh]').addEventListener('click', reload);
    root.querySelector('[data-fit-columns]').addEventListener('click', fitColumns);
    root.querySelector('[data-density]').addEventListener('click', () => {
        compact = !compact;
        grid.setGridOption('rowHeight', compact ? 35 : 45);
        grid.resetRowHeights();
    });
    root.querySelector('[data-inspector-close]').addEventListener('click', closeInspector);
    root.querySelector('[data-copy-action]').addEventListener('click', () => copyText(selected?.actionId, 'Action ID'));
    root.querySelector('[data-copy-error]').addEventListener('click', () => copyText(selected?.lastError, 'Failure details'));
    root.querySelectorAll('[data-command]').forEach(button => button.addEventListener('click', () => command(button.dataset.command)));
    root.querySelectorAll('[data-dialog-close]').forEach(button => button.addEventListener('click', () => {
        pendingCommand = null;
        dialog.close();
    }));
    dialogForm.addEventListener('submit', submitCommand);
    window.addEventListener('mule:control-plane:changed', event => {
        if (['all', 'actions'].includes(event.detail?.scope)) grid.refreshInfiniteCache();
    });

    const themeObserver = new MutationObserver(() => grid.setGridOption('theme', theme()));
    themeObserver.observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    window.addEventListener('pagehide', () => {
        clearTimeout(searchTimer);
        clearTimeout(fitTimer);
        themeObserver.disconnect();
        grid.destroy();
    });

    function actionCell(params) {
        if (!params.data) return '';
        const relationship = params.data.replayOfActionId
            ? `Replay #${params.data.replaySequence || '?'} · `
            : params.data.replayActionId ? 'Replayed · ' : '';
        return `<div class="mule-action-cell"><strong>${escapeHtml(params.data.actionKey)}</strong><small>${escapeHtml(relationship + (params.data.lane || 'default'))}</small></div>`;
    }

    function serviceAgentCell(params) {
        if (!params.data) return '';
        const node = document.createElement('div');
        node.className = 'mule-service-cell';
        const content = document.createElement('span');
        const service = document.createElement('strong');
        service.textContent = params.data.serviceId || 'Unknown service';
        const agent = document.createElement('small');
        agent.textContent = `${params.data.instanceId || 'Unknown agent'} · ${params.data.environment || 'unknown'}`;
        content.append(service, agent);
        node.append(content);
        if (params.data.instanceId) node.append(copyButton(params.data.instanceId, 'Agent ID'));
        return node;
    }

    function identifierCell(params) {
        const node = document.createElement('div');
        node.className = 'mule-copy-cell';
        const value = params.value || '—';
        const text = document.createElement('span');
        text.className = 'mule-mono-cell';
        text.title = value;
        text.textContent = value;
        node.append(text);
        if (params.value) node.append(copyButton(params.value, params.colDef.headerName));
        return node;
    }

    function copyButton(value, label) {
        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'mule-copy-button';
        button.title = `Copy ${label}`;
        button.setAttribute('aria-label', `Copy ${label}`);
        button.innerHTML = '<i class="bi bi-copy" aria-hidden="true"></i>';
        button.addEventListener('click', event => {
            event.stopPropagation();
            copyText(value, label);
        });
        return button;
    }

    function renderInspectorData(row) {
        const fields = [
            ['Type', row.replayOfActionId ? `Replay #${row.replaySequence || '?'}` : row.replayActionId ? 'Original · replayed' : 'Original', false],
            ...(row.durableStatus && row.durableStatus !== row.status ? [['Durable status', row.durableStatus, false]] : []),
            ['Trace ID', row.traceId, true],
            ['Correlation ID', row.correlationId, true],
            ...(row.replayOfActionId ? [['Replay of action ID', row.replayOfActionId, true]] : []),
            ...(row.replayRootActionId ? [['Replay root action ID', row.replayRootActionId, true]] : []),
            ...(row.replayActionId ? [['Replay action ID', row.replayActionId, true]] : []),
            ['Service', row.serviceId, false],
            ['Agent ID', row.instanceId, true],
            ['Environment', row.environment, false],
            ...(row.tenant ? [['Tenant', row.tenant, true]] : []),
            ...(row.resource ? [['Resource', row.resource, true]] : []),
            ['Lane', row.lane, false],
            ['Attempts', row.attempts, false],
            ['Next attempt', formatDate(row.nextAttemptOnUtc), false],
            ['Created', formatDate(row.createdOnUtc), false]
        ];
        const container = root.querySelector('[data-inspector-data]');
        container.replaceChildren(...fields.map(([label, rawValue, copyable]) => {
            const value = String(rawValue ?? '—') || '—';
            const item = document.createElement('div');
            const term = document.createElement('dt');
            term.textContent = label;
            const line = document.createElement('span');
            line.className = 'mule-metadata-value';
            const description = document.createElement('dd');
            description.textContent = value;
            description.title = value;
            if (copyable) description.className = 'mcp-id';
            line.append(description);
            if (copyable && rawValue) line.append(copyButton(String(rawValue), label));
            item.append(term, line);
            return item;
        }));
    }

    async function watchCommand(commandId, kind) {
        if (!commandId) {
            showFeedback('The command was queued without a command ID.', true);
            return;
        }

        for (let attempt = 0; attempt < 40; attempt++) {
            try {
                const response = await fetch(`${root.dataset.commandStatus}&commandId=${encodeURIComponent(commandId)}`, {
                    headers: { Accept: 'application/json' }
                });
                if (!response.ok) throw new Error('Command status unavailable');
                const result = await response.json();
                if (['Completed', 'Rejected', 'Failed', 'Expired'].includes(result.status)) {
                    const label = kind === 'replay' ? 'Replay' : 'Cancellation';
                    if (result.status === 'Completed') {
                        showFeedback(`${label} scheduled.`);
                    } else {
                        const reason = result.errorCode || result.message || result.status;
                        showFeedback(`${label} ${result.status.toLowerCase()}: ${reason}.`, true);
                    }
                    reload();
                    return;
                }
            } catch {
                showFeedback('Unable to read the command result.', true);
                return;
            }
            await new Promise(resolve => window.setTimeout(resolve, 250));
        }

        showFeedback(`${kind === 'replay' ? 'Replay' : 'Cancellation'} command pending. Waiting for an online agent.`);
        reload();
    }

    async function copyText(value, label) {
        if (!value) return;
        try {
            if (navigator.clipboard?.writeText) {
                await navigator.clipboard.writeText(String(value));
            } else {
                const field = document.createElement('textarea');
                field.value = String(value);
                field.style.position = 'fixed';
                field.style.opacity = '0';
                document.body.append(field);
                field.select();
                document.execCommand('copy');
                field.remove();
            }
            showFeedback(`${label} copied.`);
        } catch {
            showFeedback(`Unable to copy ${label.toLowerCase()}.`, true);
        }
    }

    function statusCell(params) {
        const value = params.value || 'Unknown';
        return `<span class="mcp-status" data-status="${escapeHtml(value.toLowerCase())}">${escapeHtml(value)}</span>`;
    }

    function updatedCell(params) {
        if (!params.value) return '—';
        return `<div class="mule-relative-time"><strong>${escapeHtml(formatRelativeDate(params.value))}</strong><small>${escapeHtml(formatCompactDate(params.value))}</small></div>`;
    }

    function formatDate(value) {
        return value ? new Date(value).toLocaleString() : '';
    }

    function formatCompactDate(value) {
        return new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(value));
    }

    function formatRelativeDate(value) {
        if (!value) return '—';
        const seconds = Math.max(0, Math.floor((Date.now() - new Date(value).getTime()) / 1000));
        if (seconds < 60) return `${seconds}s ago`;
        if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
        if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
        return `${Math.floor(seconds / 86400)}d ago`;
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
        if (event.error) values.push(event.error.split(/\r?\n/, 1)[0].slice(0, 180));
        if (event.nextAttemptOnUtc) values.push(`Next: ${formatDate(event.nextAttemptOnUtc)}`);
        return values.join(' · ');
    }

    function escapeHtml(value) {
        const node = document.createElement('div');
        node.textContent = value;
        return node.innerHTML;
    }
})();
