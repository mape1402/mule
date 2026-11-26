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
    let currentData;

    function theme() {
        const styles = getComputedStyle(root);
        const value = (name, fallback) => styles.getPropertyValue(name).trim() || fallback;
        const text = value('--z-text', '#15251f');
        const muted = value('--z-muted', '#52675e');
        const border = value('--z-border', '#d6e2dc');
        const surface = value('--z-elevated', '#fff');
        const primary = value('--z-primary', '#087a57');

        return {
            text,
            palette: [
                value('--z-data-primary', primary),
                value('--z-data-secondary', '#2474c6'),
                value('--z-data-tertiary', '#d49a19'),
                value('--z-data-quaternary', '#c64055'),
                value('--z-data-quinary', '#7a5fc8')
            ],
            textStyle: { color: text },
            tooltip: {
                backgroundColor: surface,
                borderColor: border,
                textStyle: { color: text }
            },
            axis: {
                axisLabel: { color: muted },
                axisLine: { lineStyle: { color: border } },
                axisTick: { lineStyle: { color: border } },
                splitLine: { lineStyle: { color: border, opacity: .65 } }
            }
        };
    }

    function render(data) {
        if (!data) return;

        const colors = theme();
        root.querySelectorAll('[data-metric]').forEach(node => {
            node.textContent = Number(data[node.dataset.metric] || 0).toLocaleString();
        });

        const activity = data.activity || [];
        charts.activity.setOption({
            color: colors.palette,
            textStyle: colors.textStyle,
            tooltip: { ...colors.tooltip, trigger: 'axis' },
            legend: {
                data: ['Created', 'Completed', 'Failed', 'Cancelled'],
                textStyle: { color: colors.text }
            },
            xAxis: {
                ...colors.axis,
                type: 'category',
                data: activity.map(item => new Date(item.bucketOnUtc).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }))
            },
            yAxis: { ...colors.axis, type: 'value' },
            series: [
                ['Created', 'created'],
                ['Completed', 'completed'],
                ['Failed', 'failed'],
                ['Cancelled', 'cancelled']
            ].map(item => ({
                name: item[0],
                type: 'line',
                showSymbol: false,
                data: activity.map(point => point[item[1]])
            }))
        }, { notMerge: true });

        const statuses = ['pending', 'locked', 'completed', 'failed', 'cancelled']
            .map(name => ({ name, value: data[name] || 0 }))
            .filter(item => item.value > 0);
        charts.status.setOption({
            color: colors.palette,
            textStyle: colors.textStyle,
            tooltip: { ...colors.tooltip, trigger: 'item' },
            series: [{
                type: 'pie',
                radius: ['45%', '72%'],
                avoidLabelOverlap: true,
                label: { color: colors.text },
                data: statuses
            }]
        }, { notMerge: true });

        const lanes = pairs(data.backlogByLane);
        charts.lanes.setOption({
            color: colors.palette,
            textStyle: colors.textStyle,
            tooltip: { ...colors.tooltip, trigger: 'axis' },
            xAxis: { ...colors.axis, type: 'value' },
            yAxis: { ...colors.axis, type: 'category', data: lanes.map(item => item[0]) },
            series: [{ type: 'bar', data: lanes.map(item => item[1]) }]
        }, { notMerge: true });

        const failures = pairs(data.failuresByActionKey).slice(0, 10);
        charts.failures.setOption({
            color: colors.palette,
            textStyle: colors.textStyle,
            tooltip: { ...colors.tooltip, trigger: 'axis' },
            xAxis: { ...colors.axis, type: 'value' },
            yAxis: { ...colors.axis, type: 'category', data: failures.map(item => item[0]) },
            series: [{ type: 'bar', data: failures.map(item => item[1]) }]
        }, { notMerge: true });
    }

    async function load() {
        const response = await fetch(root.dataset.source, { headers: { Accept: 'application/json' } });
        if (!response.ok) return;

        currentData = await response.json();
        render(currentData);
    }

    function renderTheme() {
        render(currentData);
        Object.values(charts).forEach(chart => chart.resize());
    }

    root.querySelector('[data-refresh]')?.addEventListener('click', load);
    window.addEventListener('mule:control-plane:changed', event => {
        if (['all', 'dashboard', 'actions'].includes(event.detail?.scope)) load();
    });
    document.addEventListener('zoorce:theme-preset-change', renderTheme);
    document.addEventListener('zoorce:theme-change', renderTheme);
    document.addEventListener('zoorce:theme-changed', renderTheme);
    new MutationObserver(renderTheme).observe(document.documentElement, {
        attributes: true,
        attributeFilter: ['data-zoorce-theme']
    });
    window.addEventListener('resize', () => Object.values(charts).forEach(chart => chart.resize()));
    window.setInterval(load, 15000);
    load();
})();
