(() => {
    const root = document.querySelector('[data-mcp-dashboard]');
    if (!root || !window.echarts) return;

    const chartNodes = {
        activity: document.getElementById('mcpActivityChart'),
        status: document.getElementById('mcpStatusChart'),
        lanes: document.getElementById('mcpLaneChart'),
        failures: document.getElementById('mcpFailureChart')
    };
    const charts = Object.fromEntries(Object.entries(chartNodes).map(([key, node]) => [key, echarts.init(node)]));
    const updated = root.querySelector('[data-dashboard-updated]');
    const refresh = root.querySelector('[data-refresh]');
    const rangeLabel = root.querySelector('[data-range-label]');
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    let currentData;
    let request;
    let range = { unit: 'hours', value: 3 };
    let hasLoaded = false;

    function value(name, fallback) {
        return getComputedStyle(root).getPropertyValue(name).trim() || fallback;
    }

    function visualTheme() {
        return {
            text: value('--z-text', '#15251f'),
            muted: value('--z-muted', '#52675e'),
            border: value('--z-border', '#d6e2dc'),
            surface: value('--z-elevated', '#fff'),
            primary: value('--z-primary', '#087a57'),
            info: value('--z-info', '#2474c6'),
            warning: value('--z-warning', '#a16207'),
            success: value('--z-success', '#087a57'),
            danger: value('--z-danger', '#b42318')
        };
    }

    function baseOption(colors) {
        return {
            animationDuration: 350,
            textStyle: { color: colors.text, fontFamily: 'Inter, Segoe UI, sans-serif', fontSize: 9 },
            tooltip: {
                trigger: 'axis',
                backgroundColor: colors.surface,
                borderColor: colors.border,
                textStyle: { color: colors.text, fontSize: 9 },
                extraCssText: 'box-shadow:0 8px 24px rgba(0,0,0,.12);border-radius:7px;'
            }
        };
    }

    function axis(colors) {
        return {
            axisLabel: { color: colors.muted, fontSize: 8, hideOverlap: true },
            axisLine: { lineStyle: { color: colors.border } },
            axisTick: { show: false },
            splitLine: { lineStyle: { color: colors.border, opacity: .58 } }
        };
    }

    function emptyOption(colors, message) {
        return {
            ...baseOption(colors),
            title: {
                text: message,
                left: 'center',
                top: 'middle',
                textStyle: { color: colors.muted, fontSize: 10, fontWeight: 500 }
            },
            series: []
        };
    }

    function activityLabel(bucketOnUtc) {
        const date = new Date(bucketOnUtc);
        if (range.unit === 'hours' || range.value === 1)
            return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
        if (range.value === 7)
            return date.toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', timeZone: 'UTC' });
        return date.toLocaleDateString([], { month: 'short', day: 'numeric', timeZone: 'UTC' });
    }

    function render(data) {
        if (!data) return;
        const colors = visualTheme();
        root.querySelectorAll('[data-metric]').forEach(node => {
            node.textContent = Number(data[node.dataset.metric] || 0).toLocaleString();
        });

        const activity = data.activity || [];
        charts.activity.setOption(activity.length ? {
            ...baseOption(colors),
            color: [colors.primary, colors.success, colors.danger, colors.warning],
            grid: { left: 44, right: 16, top: 34, bottom: 26 },
            legend: {
                top: 1,
                right: 12,
                itemWidth: 13,
                itemHeight: 6,
                textStyle: { color: colors.muted, fontSize: 8 }
            },
            xAxis: {
                ...axis(colors),
                type: 'category',
                boundaryGap: false,
                data: activity.map(item => activityLabel(item.bucketOnUtc))
            },
            yAxis: { ...axis(colors), type: 'value', minInterval: 1 },
            series: [
                ['Created', 'created'],
                ['Completed', 'completed'],
                ['Failed', 'failed'],
                ['Cancelled', 'cancelled']
            ].map(([name, key], index) => ({
                name,
                type: 'line',
                showSymbol: activity.length === 1,
                smooth: .2,
                lineStyle: { width: index === 0 ? 2 : 1.5 },
                areaStyle: index === 0 ? { opacity: .07 } : undefined,
                emphasis: { focus: 'series' },
                data: activity.map(point => point[key])
            }))
        } : emptyOption(colors, 'No action activity during the selected period'), { notMerge: true });

        const statusItems = [
            ['Pending', data.pending, colors.warning],
            ['Executing', data.locked, colors.info],
            ['Completed', data.completed, colors.success],
            ['Failed', data.failed, colors.danger],
            ['Cancelled', data.cancelled, colors.muted]
        ].filter(item => Number(item[1]) > 0);
        const statusTotal = statusItems.reduce((total, item) => total + Number(item[1]), 0);
        charts.status.setOption(statusItems.length ? {
            ...baseOption(colors),
            title: {
                text: statusTotal.toLocaleString(),
                subtext: 'Total actions',
                left: 'center',
                top: '39%',
                textStyle: { color: colors.text, fontSize: 18, fontWeight: 700 },
                subtextStyle: { color: colors.muted, fontSize: 8 }
            },
            tooltip: { ...baseOption(colors).tooltip, trigger: 'item', formatter: '{b}<br/><strong>{c}</strong> ({d}%)' },
            legend: {
                bottom: 5,
                left: 'center',
                itemWidth: 8,
                itemHeight: 8,
                textStyle: { color: colors.muted, fontSize: 8 }
            },
            series: [{
                type: 'pie',
                radius: ['50%', '72%'],
                center: ['50%', '44%'],
                minAngle: 3,
                label: { show: false },
                itemStyle: { borderColor: colors.surface, borderWidth: 2 },
                data: statusItems.map(([name, count, color]) => ({ name, value: count, itemStyle: { color } }))
            }]
        } : emptyOption(colors, 'No projected actions'), { notMerge: true });

        renderBars(charts.lanes, Object.entries(data.backlogByLane || {}), colors, colors.primary, 'No pending work');
        renderBars(charts.failures, Object.entries(data.failuresByActionKey || {}).slice(0, 10), colors, colors.danger, 'No terminal failures');
    }

    function renderBars(chart, entries, colors, tone, emptyMessage) {
        if (!entries.length) {
            chart.setOption(emptyOption(colors, emptyMessage), { notMerge: true });
            return;
        }

        const sorted = entries.sort((left, right) => Number(left[1]) - Number(right[1]));
        chart.setOption({
            ...baseOption(colors),
            grid: { left: 12, right: 30, top: 8, bottom: 12, containLabel: true },
            xAxis: { ...axis(colors), type: 'value', minInterval: 1, splitNumber: 4 },
            yAxis: {
                ...axis(colors),
                type: 'category',
                data: sorted.map(item => item[0]),
                axisLabel: { color: colors.muted, fontSize: 8, width: 115, overflow: 'truncate' }
            },
            series: [{
                type: 'bar',
                barMaxWidth: 13,
                itemStyle: { color: tone, borderRadius: [0, 3, 3, 0] },
                label: { show: true, position: 'right', color: colors.muted, fontSize: 8 },
                data: sorted.map(item => item[1])
            }]
        }, { notMerge: true });
    }

    async function load() {
        request?.abort();
        const controller = new AbortController();
        request = controller;
        root.setAttribute('aria-busy', 'true');
        if (!hasLoaded) root.classList.add('is-loading');
        refresh?.classList.add('is-loading');
        try {
            const url = new URL(root.dataset.source, location.href);
            url.searchParams.set(range.unit, String(range.value));
            const response = await fetch(url, {
                headers: { Accept: 'application/json' },
                signal: controller.signal
            });
            if (!response.ok) throw new Error('Dashboard unavailable');
            currentData = await response.json();
            render(currentData);
            hasLoaded = true;
            root.classList.remove('is-loading');
            updated.textContent = `Updated ${new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })}`;
        } catch (error) {
            if (error.name !== 'AbortError') {
                root.classList.remove('is-loading');
                updated.textContent = 'Dashboard data is unavailable';
            }
        } finally {
            if (request === controller) {
                root.setAttribute('aria-busy', 'false');
                refresh?.classList.remove('is-loading');
            }
        }
    }

    function renderTheme() {
        render(currentData);
        Object.values(charts).forEach(chart => chart.resize());
    }

    refresh?.addEventListener('click', load);
    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        const value = Number(button.dataset[unit]);
        if (range.unit === unit && range.value === value) return;
        range = { unit, value };
        rangeLabel.textContent = `${value}${unit === 'hours' ? 'h' : 'd'}`;
        rangeButtons.forEach(candidate => candidate.setAttribute('aria-pressed', String(candidate === button)));
        load();
    }));
    window.addEventListener('mule:control-plane:changed', event => {
        if (['all', 'dashboard'].includes(event.detail?.scope)) load();
    });
    document.addEventListener('zoorce:theme-preset-change', renderTheme);
    document.addEventListener('zoorce:theme-change', renderTheme);
    document.addEventListener('zoorce:theme-changed', renderTheme);
    const themeObserver = new MutationObserver(renderTheme);
    themeObserver.observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    const sizeObserver = new ResizeObserver(() => Object.values(charts).forEach(chart => chart.resize()));
    sizeObserver.observe(root);
    window.addEventListener('pagehide', () => {
        request?.abort();
        themeObserver.disconnect();
        sizeObserver.disconnect();
        Object.values(charts).forEach(chart => chart.dispose());
    }, { once: true });
    load();
})();
