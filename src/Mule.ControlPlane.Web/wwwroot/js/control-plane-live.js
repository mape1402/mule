(() => {
    const config = window.MuleControlPlane;
    if (!config?.hubPath || !window.signalR) return;
    const connection = new signalR.HubConnectionBuilder().withUrl(config.hubPath).withAutomaticReconnect().build();
    let timer;
    let retryTimer;
    let closed = false;
    let lastFlushOn = 0;
    const pending = new Map();
    const minimumFlushInterval = 5000;
    const flush = () => {
        timer = undefined;
        if (closed || document.hidden || pending.size === 0) return;
        lastFlushOn = Date.now();
        const changes = pending.has('all') ? [pending.get('all')] : [...pending.values()];
        pending.clear();
        changes.forEach(change => window.dispatchEvent(new CustomEvent('mule:control-plane:changed', { detail: change })));
    };
    const scheduleFlush = () => {
        if (closed || document.hidden || timer || pending.size === 0) return;
        const elapsed = Date.now() - lastFlushOn;
        timer = window.setTimeout(flush, Math.max(300, minimumFlushInterval - elapsed));
    };
    const notify = detail => {
        if (closed) return;
        pending.set(detail?.scope || 'all', detail || { scope: 'all' });
        scheduleFlush();
    };
    connection.on('mule.control-plane.changed', notify);
    connection.onreconnected(() => notify({ scope: 'all' }));
    const start = async () => {
        if (closed) return;
        try {
            await connection.start();
        } catch {
            if (!closed) retryTimer = window.setTimeout(start, 5000);
        }
    };
    connection.onclose(() => {
        if (!closed) retryTimer = window.setTimeout(start, 5000);
    });
    document.addEventListener('visibilitychange', () => {
        if (!document.hidden) scheduleFlush();
    });
    window.addEventListener('pagehide', () => {
        closed = true;
        window.clearTimeout(timer);
        window.clearTimeout(retryTimer);
        pending.clear();
        connection.stop();
    }, { once: true });
    start();
})();
