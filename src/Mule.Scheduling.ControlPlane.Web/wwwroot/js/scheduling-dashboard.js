(() => {
    const root = document.querySelector('[data-scheduling-dashboard]');
    if (!root || !window.echarts) return;
    const rangeButtons = [...root.querySelectorAll('[data-hours], [data-days]')];
    const activityHost = root.querySelector('#muleSchedulingActivity');
    const statusHost = root.querySelector('#muleSchedulingStatus');
    const activity = echarts.init(activityHost);
    const status = echarts.init(statusHost);
    let range = { unit: 'hours', value: 3 };
    let request;
    let liveTimer;

    const color = (name, fallback) => getComputedStyle(root).getPropertyValue(name).trim() || fallback;
    const muted = () => color('--z-muted', '#665d72');
    const border = () => color('--z-border', '#ded8e8');
    const text = () => color('--z-text', '#211a2b');

    function visualTheme() {
        return {
            text: text(),
            muted: muted(),
            border: border(),
            surface: color('--z-elevated', '#fff'),
            primary: color('--z-primary', '#7c3aed'),
            success: color('--z-success', '#16845b'),
            danger: color('--z-danger', '#c12c3f')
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

    function chartAxis(colors) {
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

    async function load() {
        request?.abort();
        request = new AbortController();
        const url = new URL(root.dataset.source, window.location.href);
        url.searchParams.set(range.unit, range.value);
        root.classList.add('is-loading');
        root.setAttribute('aria-busy', 'true');
        try {
            const response = await fetch(url, { signal: request.signal, headers: { Accept: 'application/json' } });
            if (!response.ok) throw new Error(`Request failed (${response.status})`);
            render(await response.json());
        } catch (error) {
            if (error.name !== 'AbortError') console.error(error);
        } finally {
            root.classList.remove('is-loading');
            root.setAttribute('aria-busy', 'false');
        }
    }

    function render(data) {
        root.querySelectorAll('[data-metric]').forEach(node => {
            node.textContent = Number(data[node.dataset.metric] || 0).toLocaleString();
        });
        root.querySelector('[data-range-label]').textContent = `${range.value}${range.unit === 'hours' ? 'h' : 'd'}`;
        const points = data.activity || [];
        const colors = visualTheme();
        activity.setOption(points.length ? {
            ...baseOption(colors),
            color: [colors.primary, colors.success, colors.danger],
            grid: { left: 44, right: 16, top: 34, bottom: 26 },
            legend: {
                top: 1,
                right: 12,
                itemWidth: 13,
                itemHeight: 6,
                textStyle: { color: colors.muted, fontSize: 8 }
            },
            xAxis: {
                ...chartAxis(colors),
                type: 'category',
                boundaryGap: false,
                data: points.map(point => activityLabel(point.onUtc))
            },
            yAxis: { ...chartAxis(colors), type: 'value', minInterval: 1 },
            series: [
                ['Scheduled', 'scheduled'],
                ['Completed', 'completed'],
                ['Failed', 'failed']
            ].map(([name, key], index) => ({
                name,
                type: 'line',
                showSymbol: points.length === 1,
                smooth: .2,
                lineStyle: { width: index === 0 ? 2 : 1.5 },
                areaStyle: index === 0 ? { opacity: .07 } : undefined,
                emphasis: { focus: 'series' },
                data: points.map(point => point[key])
            }))
        } : emptyOption(colors, 'No scheduling activity during the selected period'), { notMerge: true });
        const statusTotal = (data.pendingOccurrences || 0) + (data.runningOccurrences || 0)
            + (data.completedOccurrences || 0) + (data.failedOccurrences || 0);
        status.setOption({
            animationDuration: 250,
            color: ['#d39b2a', color('--z-primary', '#7c3aed'), '#16845b', color('--z-danger', '#c12c3f')],
            textStyle: { color: text() },
            tooltip: { trigger: 'item' },
            title: {
                text: statusTotal.toLocaleString(), subtext: 'Executions', left: 'center', top: '37%',
                textStyle: { color: text(), fontSize: 19, fontWeight: 700 },
                subtextStyle: { color: muted(), fontSize: 9 }
            },
            legend: { bottom: 0, icon: 'roundRect', itemWidth: 12, itemHeight: 7, textStyle: { color: muted(), fontSize: 9 } },
            series: [{
                type: 'pie',
                radius: ['48%', '72%'],
                center: ['50%', '45%'],
                label: { show: false },
                emphasis: { label: { show: false }, scaleSize: 5 },
                itemStyle: { borderColor: color('--z-surface', '#fff'), borderWidth: 2 },
                data: [
                    { name: 'Pending', value: data.pendingOccurrences || 0 },
                    { name: 'Running', value: data.runningOccurrences || 0 },
                    { name: 'Completed', value: data.completedOccurrences || 0 },
                    { name: 'Failed', value: data.failedOccurrences || 0 }
                ]
            }]
        }, true);
    }

    rangeButtons.forEach(button => button.addEventListener('click', () => {
        const unit = button.hasAttribute('data-hours') ? 'hours' : 'days';
        range = { unit, value: Number(button.dataset[unit]) };
        rangeButtons.forEach(item => item.setAttribute('aria-pressed', String(item === button)));
        load();
    }));
    root.querySelector('[data-refresh]')?.addEventListener('click', load);
    window.addEventListener('resize', () => { activity.resize(); status.resize(); });
    window.addEventListener('mule:control-plane:changed', event => {
        if (!event.detail?.scope || ['all', 'scheduling'].includes(event.detail.scope)) {
            window.clearTimeout(liveTimer);
            liveTimer = window.setTimeout(load, 350);
        }
    });
    new MutationObserver(() => load())
        .observe(document.documentElement, { attributes: true, attributeFilter: ['data-zoorce-theme'] });
    load();
})();
