(() => {
    const root = document.querySelector('[data-scheduling-dashboard]');
    if (!root || !window.echarts) return;
    const rangeButtons = [...root.querySelectorAll('[data-days]')];
    const activityHost = root.querySelector('#muleSchedulingActivity');
    const statusHost = root.querySelector('#muleSchedulingStatus');
    const activity = echarts.init(activityHost);
    const status = echarts.init(statusHost);
    let days = 7;
    let request;
    let liveTimer;

    const color = (name, fallback) => getComputedStyle(root).getPropertyValue(name).trim() || fallback;
    const axis = () => color('--z-muted', '#665d72');
    const border = () => color('--z-border', '#ded8e8');
    const text = () => color('--z-text', '#211a2b');

    async function load() {
        request?.abort();
        request = new AbortController();
        const url = new URL(root.dataset.source, window.location.href);
        url.searchParams.set('days', days);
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
        root.querySelector('[data-range-label]').textContent = `${days}d`;
        const points = data.activity || [];
        activity.setOption({
            animationDuration: 250,
            color: [color('--z-primary', '#7c3aed'), '#16845b', color('--z-danger', '#c12c3f')],
            textStyle: { color: text() },
            tooltip: { trigger: 'axis' },
            legend: { top: 0, right: 0, textStyle: { color: axis() } },
            grid: { top: 42, right: 16, bottom: 28, left: 42, containLabel: true },
            xAxis: {
                type: 'category',
                boundaryGap: false,
                data: points.map(point => formatBucket(point.onUtc)),
                axisLine: { lineStyle: { color: border() } },
                axisLabel: { color: axis(), hideOverlap: true }
            },
            yAxis: {
                type: 'value',
                minInterval: 1,
                splitLine: { lineStyle: { color: border(), opacity: .6 } },
                axisLabel: { color: axis() }
            },
            series: [
                line('Scheduled', points.map(point => point.scheduled), false),
                line('Completed', points.map(point => point.completed), true),
                line('Failed', points.map(point => point.failed), false)
            ]
        }, true);
        status.setOption({
            animationDuration: 250,
            color: ['#d39b2a', color('--z-primary', '#7c3aed'), '#16845b', color('--z-danger', '#c12c3f')],
            textStyle: { color: text() },
            tooltip: { trigger: 'item' },
            legend: { bottom: 0, textStyle: { color: axis() } },
            series: [{
                type: 'pie',
                radius: ['48%', '72%'],
                center: ['50%', '45%'],
                avoidLabelOverlap: true,
                label: { color: text(), formatter: '{b}\n{c}' },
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

    function line(name, data, areaStyle) {
        return {
            name,
            type: 'line',
            smooth: .2,
            symbol: 'circle',
            symbolSize: 5,
            data,
            lineStyle: { width: 2 },
            areaStyle: areaStyle ? { opacity: .08 } : undefined
        };
    }

    function formatBucket(value) {
        const date = new Date(value);
        if (Number.isNaN(date.getTime())) return '—';
        return days === 1
            ? date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
            : date.toLocaleDateString([], { month: 'short', day: 'numeric' });
    }

    rangeButtons.forEach(button => button.addEventListener('click', () => {
        days = Number(button.dataset.days) || 7;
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
