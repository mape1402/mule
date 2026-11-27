(() => {
    const root = document.querySelector('[data-scheduling-grid]');
    if (!root || !window.agGrid) return;

    const kind = root.dataset.kind;
    const gridHost = root.querySelector('#muleSchedulingGrid');
    const search = root.querySelector('[data-search]');
    const count = root.querySelector('[data-count]');
    const feedback = root.querySelector('[data-feedback]');
    const statusButtons = [...root.querySelectorAll('[data-status]')];
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    let rows = [];
    let status = '';
    let range = { unit: 'hours', value: 3 };
    let compact = false;
    let request;
    let searchTimer;
    let liveTimer;
    let fitTimer;
    let pendingCommand;
    let narrowState;

    const css = (name, fallback) => getComputedStyle(root).getPropertyValue(name).trim() || fallback;
    const theme = () => agGrid.themeQuartz.withParams({
        accentColor: css('--z-primary', '#7c3aed'),
        backgroundColor: css('--z-surface', '#fff'),
        foregroundColor: css('--z-text', '#211a2b'),
        borderColor: css('--z-border', '#ded8e8'),
        headerBackgroundColor: css('--z-subtle', '#f5f2f8'),
        headerTextColor: css('--z-muted', '#665d72'),
        oddRowBackgroundColor: css('--z-canvas', '#faf9fb'),
        fontSize: 11,
        spacing: 6,
        wrapperBorderRadius: 0
    });

    const scheduleColumns = [
        { field: 'name', headerName: 'Schedule', pinned: 'left', minWidth: 160, flex: 1.25, cellRenderer: primaryCell },
        { field: 'status', width: 82, minWidth: 82, cellRenderer: statusCell },
        { field: 'serviceId', headerName: 'Service', minWidth: 120, flex: .85, cellRenderer: serviceCell },
        { field: 'taskKey', headerName: 'Task', minWidth: 125, flex: 1, cellRenderer: copyCell },
        { field: 'cron', headerName: 'Cron / zone', minWidth: 95, flex: .7, cellRenderer: cronCell },
        { field: 'lane', minWidth: 70, flex: .5 },
        { field: 'nextOccurrenceOnUtc', headerName: 'Next run', minWidth: 110, flex: .8, cellRenderer: dateCell },
        { headerName: '', field: 'actions', pinned: 'right', width: 92, minWidth: 92, sortable: false, resizable: false, cellRenderer: scheduleActions }
    ];
    const executionColumns = [
        { field: 'name', headerName: 'Execution', pinned: 'left', minWidth: 160, flex: 1.25, cellRenderer: primaryCell },
        { field: 'status', width: 90, minWidth: 90, cellRenderer: statusCell },
        { field: 'serviceId', headerName: 'Service', minWidth: 120, flex: .85, cellRenderer: serviceCell },
        { field: 'taskKey', headerName: 'Task', minWidth: 125, flex: 1, cellRenderer: copyCell },
        { field: 'lane', minWidth: 70, flex: .5 },
        { field: 'scheduledOnUtc', headerName: 'Scheduled', minWidth: 110, flex: .75, cellRenderer: dateCell },
        { field: 'completedOnUtc', headerName: 'Completed', minWidth: 110, flex: .75, cellRenderer: dateCell },
        { headerName: '', field: 'details', pinned: 'right', width: 52, minWidth: 52, sortable: false, resizable: false, cellRenderer: executionDetails }
    ];

    const grid = agGrid.createGrid(gridHost, {
        theme: theme(),
        columnDefs: kind === 'schedules' ? scheduleColumns : executionColumns,
        rowData: [],
        rowHeight: 44,
        headerHeight: 36,
        animateRows: false,
        defaultColDef: { sortable: true, resizable: true, minWidth: 72 },
        tooltipShowDelay: 350,
        getRowId: params => params.data.id,
        onGridReady: fitColumns,
        onGridSizeChanged: fitColumns
    });

    function primaryCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-primary';
        const strong = document.createElement('strong');
        strong.textContent = params.value || '—';
        const small = document.createElement('small');
        small.textContent = kind === 'schedules' ? params.data.id : params.data.scheduleId || params.data.id;
        node.append(strong, small);
        node.title = `${params.value || ''}\n${small.textContent}`;
        return node;
    }

    function serviceCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-primary';
        const strong = document.createElement('strong');
        strong.textContent = params.data.serviceId || '—';
        const small = document.createElement('small');
        small.textContent = `${params.data.environment || '—'} · ${params.data.instanceId || '—'}`;
        node.append(strong, small);
        return node;
    }

    function statusCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-state';
        node.dataset.status = String(params.value || '').toLowerCase();
        node.textContent = params.value || 'Unknown';
        return node;
    }

    function monoCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-mono';
        node.textContent = params.value || '—';
        node.title = params.value || '';
        return node;
    }

    function cronCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-primary';
        const strong = document.createElement('strong');
        strong.className = 'mule-scheduling-mono';
        strong.textContent = params.value || '—';
        const small = document.createElement('small');
        small.textContent = params.data.timeZone || 'UTC';
        node.append(strong, small);
        return node;
    }

    function copyCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-copy-value';
        const text = monoCell(params);
        node.append(text);
        if (params.value && navigator.clipboard?.writeText) {
            const button = document.createElement('button');
            button.type = 'button';
            button.title = `Copy ${params.colDef.headerName || params.colDef.field}`;
            button.setAttribute('aria-label', button.title);
            button.innerHTML = '<i class="bi bi-copy" aria-hidden="true"></i>';
            button.addEventListener('click', event => {
                event.stopPropagation();
                navigator.clipboard.writeText(String(params.value));
            });
            node.append(button);
        }
        return node;
    }

    function dateCell(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-date';
        if (!params.value) {
            node.textContent = '—';
            return node;
        }
        const date = new Date(params.value);
        node.textContent = Number.isNaN(date.getTime()) ? '—' : date.toLocaleString([], { dateStyle: 'short', timeStyle: 'short' });
        node.title = params.value;
        return node;
    }

    function scheduleActions(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-row-actions';
        const current = String(params.data.status || '').toLowerCase();
        if (current === 'active') node.append(commandButton('pause', 'Pause', 'pause'));
        if (current === 'paused') node.append(commandButton('resume', 'Resume', 'play'));
        if (current !== 'completed') node.append(commandButton('trigger', 'Run now', 'lightning-charge'));
        node.append(commandButton('delete', 'Delete', 'trash'));
        return node;

        function commandButton(operation, label, icon) {
            const button = document.createElement('button');
            button.type = 'button';
            button.title = label;
            button.setAttribute('aria-label', `${label} ${params.data.name}`);
            button.innerHTML = `<i class="bi bi-${icon}" aria-hidden="true"></i>`;
            button.addEventListener('click', event => {
                event.stopPropagation();
                openCommand(params.data, operation);
            });
            return button;
        }
    }

    function executionDetails(params) {
        const node = document.createElement('span');
        node.className = 'mule-scheduling-row-actions';
        const button = document.createElement('button');
        button.type = 'button';
        button.title = 'View execution details';
        button.setAttribute('aria-label', `View details for ${params.data.name}`);
        button.innerHTML = '<i class="bi bi-info-circle" aria-hidden="true"></i>';
        button.addEventListener('click', event => {
            event.stopPropagation();
            openDetails(params.data);
        });
        node.append(button);
        return node;
    }

    function matchesStatus(row) {
        if (!status) return true;
        if (kind === 'schedules') return row.status === status;
        if (status === 'Pending') return ['Pending', 'Claimed', 'Materializing'].includes(row.status);
        if (status === 'Running') return ['Enqueued', 'Running'].includes(row.status);
        if (status === 'Failed') return ['Failed', 'Faulted'].includes(row.status);
        return row.status === status;
    }

    function applyRows() {
        const visible = rows.filter(matchesStatus);
        grid.setGridOption('rowData', visible);
        count.textContent = `${visible.length.toLocaleString()} ${kind === 'schedules' ? (visible.length === 1 ? 'schedule' : 'schedules') : (visible.length === 1 ? 'execution' : 'executions')}`;
    }

    async function load() {
        request?.abort();
        request = new AbortController();
        const url = new URL(root.dataset.source, window.location.href);
        if (search?.value.trim()) url.searchParams.set('search', search.value.trim());
        if (kind === 'executions') url.searchParams.set(range.unit, range.value);
        root.classList.add('is-loading');
        try {
            const response = await fetch(url, { signal: request.signal, headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error(`Request failed (${response.status})`);
            rows = await response.json();
            applyRows();
        } catch (error) {
            if (error.name !== 'AbortError') showFeedback(error.message, true);
        } finally {
            root.classList.remove('is-loading');
        }
    }

    function fitColumns() {
        window.clearTimeout(fitTimer);
        fitTimer = window.setTimeout(() => {
            if (gridHost.clientWidth <= 0) return;
            const narrow = gridHost.clientWidth < 600;
            if (narrowState !== narrow) {
                const optional = kind === 'schedules'
                    ? ['serviceId', 'taskKey', 'cron', 'lane', 'nextOccurrenceOnUtc']
                    : ['serviceId', 'taskKey', 'lane', 'scheduledOnUtc', 'completedOnUtc'];
                grid.setColumnsVisible(optional, !narrow);
                narrowState = narrow;
            }
            grid.sizeColumnsToFit({ defaultMinWidth: 52 });
        }, 80);
    }

    function showFeedback(message, danger = false) {
        if (!feedback) return;
        feedback.textContent = message || '';
        feedback.classList.toggle('danger', danger);
    }

    const dialog = root.querySelector('[data-command-dialog]');
    const detailsDialog = root.querySelector('[data-details-dialog]');
    function openCommand(row, operation) {
        if (!dialog) return;
        pendingCommand = { row, operation };
        const labels = { pause: 'Pause schedule', resume: 'Resume schedule', trigger: 'Run schedule now', delete: 'Delete schedule' };
        dialog.querySelector('[data-dialog-title]').textContent = labels[operation];
        dialog.querySelector('[data-dialog-copy]').textContent = `${row.name} on ${row.serviceId} (${row.environment})`;
        dialog.querySelector('[data-command-reason]').value = '';
        dialog.querySelector('[data-dialog-error]').hidden = true;
        dialog.querySelector('[data-dialog-confirm]').classList.toggle('danger', operation === 'delete');
        dialog.showModal();
    }

    async function executeCommand(event) {
        event.preventDefault();
        if (!pendingCommand) return;
        const confirm = dialog.querySelector('[data-dialog-confirm]');
        confirm.disabled = true;
        const row = pendingCommand.row;
        try {
            const response = await fetch(root.dataset.command, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    RequestVerificationToken: root.querySelector('input[name="__RequestVerificationToken"]')?.value || ''
                },
                body: JSON.stringify({
                    name: row.name,
                    serviceId: row.serviceId,
                    environment: row.environment,
                    operation: pendingCommand.operation,
                    reason: dialog.querySelector('[data-command-reason]').value.trim()
                })
            });
            if (!response.ok) throw new Error((await response.text()) || `Command rejected (${response.status})`);
            const scheduled = await response.json();
            await waitForCommand(scheduled.commandId);
            dialog.close();
            showFeedback('Command completed');
            await load();
        } catch (error) {
            const target = dialog.querySelector('[data-dialog-error]');
            target.textContent = error.message;
            target.hidden = false;
        } finally {
            confirm.disabled = false;
        }
    }

    function openDetails(row) {
        if (!detailsDialog) return;
        detailsDialog.querySelector('[data-details-title]').textContent = row.name || 'Execution details';
        const values = {
            service: `${row.serviceId || '—'} / ${row.environment || '—'} / ${row.instanceId || '—'}`,
            occurrence: row.id,
            schedule: row.scheduleId,
            action: row.actionId,
            correlation: row.correlationId,
            task: row.taskKey,
            lane: row.lane,
            source: row.source,
            attempts: row.materializationAttempts,
            error: row.lastError
        };
        Object.entries(values).forEach(([key, value]) => {
            const target = detailsDialog.querySelector(`[data-details-${key}]`);
            if (target) target.textContent = value || '—';
        });
        detailsDialog.querySelectorAll('[data-copy-field]').forEach(button => {
            const value = values[button.dataset.copyField];
            button.hidden = !value;
            button.onclick = () => navigator.clipboard?.writeText(String(value));
        });
        detailsDialog.showModal();
    }

    async function waitForCommand(commandId) {
        for (let attempt = 0; attempt < 30; attempt++) {
            const url = new URL(root.dataset.commandStatus, window.location.href);
            url.searchParams.set('commandId', commandId);
            const response = await fetch(url, { headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error('Unable to read command status.');
            const result = await response.json();
            if (result.status === 'Completed') return;
            if (['Failed', 'Rejected', 'Expired'].includes(result.status))
                throw new Error(result.message || result.errorCode || `Command ${result.status.toLowerCase()}.`);
            await new Promise(resolve => window.setTimeout(resolve, 400));
        }
        throw new Error('The command is still pending. Check Commands for its final result.');
    }

    search?.addEventListener('input', () => {
        window.clearTimeout(searchTimer);
        searchTimer = window.setTimeout(load, 250);
    });
    statusButtons.forEach(button => button.addEventListener('click', () => {
        status = button.dataset.status;
        statusButtons.forEach(item => item.setAttribute('aria-pressed', String(item === button)));
        applyRows();
    }));
    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        range = { unit, value: Number(button.dataset[unit]) };
        rangeButtons.forEach(item => item.setAttribute('aria-pressed', String(item === button)));
        load();
    }));
    root.querySelector('[data-refresh]')?.addEventListener('click', load);
    root.querySelector('[data-fit]')?.addEventListener('click', fitColumns);
    root.querySelector('[data-density]')?.addEventListener('click', () => {
        compact = !compact;
        grid.setGridOption('rowHeight', compact ? 34 : 44);
        grid.resetRowHeights();
    });
    dialog?.querySelector('[data-command-form]')?.addEventListener('submit', executeCommand);
    dialog?.querySelectorAll('[data-dialog-close]').forEach(button => button.addEventListener('click', () => dialog.close()));
    detailsDialog?.querySelectorAll('[data-details-close]').forEach(button => button.addEventListener('click', () => detailsDialog.close()));
    window.addEventListener('mule:control-plane:changed', event => {
        if (!event.detail?.scope || ['all', 'scheduling'].includes(event.detail.scope)) {
            window.clearTimeout(liveTimer);
            liveTimer = window.setTimeout(load, 350);
        }
    });
    new MutationObserver(() => grid.setGridOption('theme', theme()))
        .observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    load();
})();
