(() => {
    const root = document.querySelector('[data-mule-plans]');
    if (!root || !window.agGrid) return;
    const workspace = root.querySelector('[data-workspace]');
    const inspector = root.querySelector('[data-inspector]');
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    let range = { unit: 'hours', value: 3 };
    let inputTimer;
    let liveTimer;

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

    const grid = agGrid.createGrid(root.querySelector('#mulePlansGrid'), {
        theme: theme(),
        columnDefs: [
            { field: 'planKey', headerName: 'Plan', pinned: 'left', minWidth: 175, flex: 1.2, cellRenderer: planCell },
            { field: 'serviceId', headerName: 'Service / Agent', minWidth: 145, flex: 1, cellRenderer: serviceCell },
            { field: 'status', headerName: 'Status', minWidth: 95, flex: .65, cellRenderer: statusCell },
            { field: 'completedSteps', headerName: 'Steps', minWidth: 130, flex: .85, cellRenderer: progressCell },
            { field: 'correlationId', headerName: 'Correlation', minWidth: 135, flex: .9, cellRenderer: copyCell },
            { field: 'tenant', headerName: 'Tenant', minWidth: 100, flex: .7, cellRenderer: copyCell },
            { field: 'updatedOnUtc', headerName: 'Updated', minWidth: 110, flex: .7, cellRenderer: dateCell }
        ],
        defaultColDef: { sortable: true, resizable: true },
        rowHeight: 47,
        headerHeight: 35,
        getRowId: params => params.data.planId,
        rowSelection: { mode: 'singleRow', checkboxes: false },
        onRowClicked: event => inspect(event.data),
        onGridReady: fit,
        onGridSizeChanged: fit
    });

    async function load() {
        const query = new URLSearchParams({ search: root.querySelector('[data-search]').value.trim() });
        query.set(range.unit, String(range.value));
        const status = root.querySelector('[data-status]').value;
        const tenant = root.querySelector('[data-tenant]').value.trim();
        const resource = root.querySelector('[data-resource]').value.trim();
        if (status) query.set('status', status);
        if (tenant) query.set('tenant', tenant);
        if (resource) query.set('resource', resource);
        try {
            const response = await fetch(`${root.dataset.source}&${query}`, { headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error('Execution plans unavailable');
            const rows = await response.json();
            grid.setGridOption('rowData', rows);
            root.querySelector('[data-count]').textContent = `${rows.length.toLocaleString()} ${rows.length === 1 ? 'plan' : 'plans'}`;
            grid.setColumnsVisible(['tenant'], rows.some(row => row.tenant) || Boolean(tenant));
            fit();
        } catch {
            grid.setGridOption('rowData', []);
            root.querySelector('[data-count]').textContent = 'Execution plans unavailable';
        }
    }

    async function inspect(row) {
        workspace.classList.add('inspector-open');
        inspector.removeAttribute('inert');
        inspector.setAttribute('aria-hidden', 'false');
        root.querySelector('[data-title]').textContent = row.planKey;
        try {
            const response = await fetch(`${root.dataset.details}&planId=${encodeURIComponent(row.planId)}`);
            if (!response.ok) throw new Error('Details unavailable');
            const details = await response.json();
            renderProperties(details.plan);
            root.querySelector('[data-step-count]').textContent = `${details.steps.length} steps`;
            root.querySelector('[data-steps]').replaceChildren(...details.steps.map(stepNode));
        } catch {
            const item = document.createElement('li');
            item.className = 'mule-plan-step';
            item.textContent = 'Unable to load plan details.';
            root.querySelector('[data-steps]').replaceChildren(item);
        }
        fit();
    }

    function renderProperties(row) {
        const fields = [
            ['Plan ID', row.planId, true], ['Correlation ID', row.correlationId, true],
            ['Service', row.serviceId, false], ['Agent', row.instanceId, true],
            ['Environment', row.environment, false], ['Status', row.status, false],
            ['Tenant', row.tenant, true], ['Resource', row.resource, true],
            ['Error', row.error, true]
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

    function stepNode(step) {
        const item = document.createElement('li'); item.className = 'mule-plan-step';
        const heading = document.createElement('div');
        const name = document.createElement('strong'); name.textContent = step.stepKey;
        const status = document.createElement('span'); status.className = `mule-plans-status ${step.status.toLowerCase()}`; status.textContent = step.status;
        heading.append(name, status); item.append(heading);
        const action = document.createElement('div');
        const actionName = document.createElement('small'); actionName.textContent = step.actionKey;
        action.append(actionName, copyButton(step.actionKey, 'action key')); item.append(action);
        if (step.actionId) {
            const id = document.createElement('div');
            const text = document.createElement('small'); text.textContent = step.actionId; text.title = step.actionId;
            id.append(text, copyButton(step.actionId, 'action ID')); item.append(id);
        }
        if (step.dependsOn?.length) {
            const dependencies = document.createElement('p'); dependencies.textContent = `Depends on ${step.dependsOn.join(', ')}`; item.append(dependencies);
        }
        if (step.error) {
            const error = document.createElement('pre'); error.textContent = step.error; item.append(error, copyButton(step.error, 'error'));
        }
        return item;
    }

    function close() {
        workspace.classList.remove('inspector-open');
        inspector.setAttribute('aria-hidden', 'true');
        inspector.setAttribute('inert', '');
        grid.deselectAll();
        fit();
    }

    function fit() {
        window.setTimeout(() => { if (!grid.isDestroyed()) grid.sizeColumnsToFit(); }, 100);
    }

    function planCell(params) {
        return params.data ? `<div class="mule-plans-main"><strong>${escapeHtml(params.data.planKey)}</strong><small>${escapeHtml(params.data.planId)}</small></div>` : '';
    }

    function serviceCell(params) {
        return params.data ? `<div class="mule-plans-main"><strong>${escapeHtml(params.data.serviceId)}</strong><small>${escapeHtml(params.data.instanceId)} · ${escapeHtml(params.data.environment)}</small></div>` : '';
    }

    function statusCell(params) {
        return params.value ? `<span class="mule-plans-status ${escapeHtml(params.value.toLowerCase())}">${escapeHtml(params.value)}</span>` : '';
    }

    function progressCell(params) {
        if (!params.data) return '';
        const total = params.data.totalSteps || 0;
        const finished = params.data.completedSteps + params.data.failedSteps;
        const percent = total ? Math.round((finished / total) * 100) : 0;
        return `<div class="mule-plans-progress"><div><i style="width:${percent}%"></i></div><span>${finished}/${total}</span></div>`;
    }

    function copyCell(params) {
        if (!params.value) return '—';
        const node = document.createElement('div'); node.className = 'mule-plans-copy-cell';
        const text = document.createElement('span'); text.textContent = params.value; text.title = params.value;
        node.append(text, copyButton(params.value, params.colDef.headerName)); return node;
    }

    function dateCell(params) {
        return params.value ? new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }).format(new Date(params.value)) : '—';
    }

    function copyButton(value, label) {
        const button = document.createElement('button'); button.type = 'button'; button.className = 'mule-plans-copy';
        button.title = `Copy ${label}`; button.innerHTML = '<i class="bi bi-copy"></i>';
        button.addEventListener('click', event => { event.stopPropagation(); navigator.clipboard?.writeText(String(value)); });
        return button;
    }

    function escapeHtml(value) {
        const element = document.createElement('span'); element.textContent = value ?? ''; return element.innerHTML;
    }

    root.querySelectorAll('[data-search], [data-tenant], [data-resource]').forEach(input => input.addEventListener('input', () => {
        clearTimeout(inputTimer); inputTimer = setTimeout(load, 300);
    }));
    root.querySelector('[data-status]').addEventListener('change', load);
    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        range = { unit, value: Number(button.dataset[unit]) };
        rangeButtons.forEach(item => item.setAttribute('aria-pressed', String(item === button)));
        load();
    }));
    root.querySelector('[data-refresh]').addEventListener('click', load);
    root.querySelector('[data-fit]').addEventListener('click', fit);
    root.querySelector('[data-close]').addEventListener('click', close);
    window.addEventListener('mule:control-plane:changed', event => {
        if (!['all', 'actions'].includes(event.detail?.scope)) return;
        clearTimeout(liveTimer); liveTimer = setTimeout(load, 250);
    });
    const observer = new MutationObserver(() => grid.setGridOption('theme', theme()));
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    window.addEventListener('pagehide', () => {
        clearTimeout(inputTimer); clearTimeout(liveTimer); observer.disconnect(); grid.destroy();
    });
    load();
})();
