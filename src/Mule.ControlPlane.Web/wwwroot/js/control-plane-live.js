(() => {
    const config = window.MuleControlPlane;
    if (!config?.hubPath || !window.signalR) return;
    const connection = new signalR.HubConnectionBuilder().withUrl(config.hubPath).withAutomaticReconnect().build();
    let timer;
    const notify = detail => {
        window.clearTimeout(timer);
        timer = window.setTimeout(() => window.dispatchEvent(new CustomEvent('mule:control-plane:changed', { detail })), 750);
    };
    connection.on('mule.control-plane.changed', notify);
    connection.onreconnected(() => notify({ scope: 'all' }));
    const start = async () => { try { await connection.start(); } catch { window.setTimeout(start, 5000); } };
    connection.onclose(() => window.setTimeout(start, 5000));
    start();
})();
