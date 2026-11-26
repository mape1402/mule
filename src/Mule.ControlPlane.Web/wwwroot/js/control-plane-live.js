(() => {
    const config = window.MuleControlPlane;
    if (!config?.hubPath || !window.signalR) return;
    const connection = new signalR.HubConnectionBuilder().withUrl(config.hubPath).withAutomaticReconnect().build();
    let timer;
    let retryTimer;
    let closed = false;
    const pending = new Map();
    const notify = detail => {
        if (closed) return;
        pending.set(detail?.scope || 'all', detail || { scope: 'all' });
        window.clearTimeout(timer);
        timer = window.setTimeout(() => {
            const changes = pending.has('all') ? [pending.get('all')] : [...pending.values()];
            pending.clear();
            changes.forEach(change => window.dispatchEvent(new CustomEvent('mule:control-plane:changed', { detail: change })));
        }, 300);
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
    window.addEventListener('pagehide', () => {
        closed = true;
        window.clearTimeout(timer);
        window.clearTimeout(retryTimer);
        pending.clear();
        connection.stop();
    }, { once: true });
    start();
})();
