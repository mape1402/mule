(() => {
    const root = document.querySelector('[data-mcp-actions]');
    if (!root || !window.agGrid) return;
    let selected;
    const token = root.querySelector('input[name="__RequestVerificationToken"]')?.value;
    const inspector = root.querySelector('[data-inspector]');
    const grid = agGrid.createGrid(document.getElementById('mcpActionsGrid'), {
        theme: 'legacy',
        columnDefs: [
            {field:'actionKey',headerName:'Action',flex:1.4,minWidth:180}, {field:'status',width:120},
            {field:'lane',width:120}, {field:'attempts',width:95}, {field:'serviceId',headerName:'Service',width:150},
            {field:'environment',width:120}, {field:'updatedOnUtc',headerName:'Updated',width:175,valueFormatter:p=>p.value?new Date(p.value).toLocaleString():''}
        ], rowModelType:'infinite', cacheBlockSize:50, maxBlocksInCache:4, rowSelection:{mode:'singleRow'},
        onRowClicked:event=>inspect(event.data), defaultColDef:{sortable:false,resizable:true}
    });
    function dataSource() { return { getRows: async params => {
        const page = Math.floor(params.startRow/50)+1;
        const query = new URLSearchParams({page,pageSize:50,search:root.querySelector('[data-search]').value});
        const status = root.querySelector('[data-status]').value;
        if (status) query.set('status', status);
        const response = await fetch(`${root.dataset.source}&${query}`); const data = await response.json();
        params.successCallback(data.items, data.totalCount);
    }}; }
    const reload = () => { grid.setGridOption('datasource', dataSource()); };
    async function inspect(row) {
        selected=row; inspector.hidden=false; root.querySelector('[data-inspector-id]').textContent=row.actionId;
        root.querySelector('[data-inspector-data]').innerHTML=[['Status',row.status],['Action',row.actionKey],['Service',row.serviceId],['Environment',row.environment],['Lane',row.lane],['Attempts',row.attempts],['Correlation',row.correlationId||'—'],['Error',row.lastError||'—']].map(x=>`<dt>${x[0]}</dt><dd>${escapeHtml(String(x[1]))}</dd>`).join('');
        const response=await fetch(`${root.dataset.events}&actionId=${encodeURIComponent(row.actionId)}`); const events=await response.json();
        root.querySelector('[data-events-list]').innerHTML=events.map(x=>`<li><strong>${escapeHtml(x.kind)}</strong><time>${new Date(x.occurredOnUtc).toLocaleString()}</time></li>`).join('');
    }
    async function command(kind) {
        if(!selected)return; const reason=kind==='replay'?window.prompt('Reason for replay','Manual replay'):null;
        if(kind==='replay'&&reason===null)return; if(kind==='cancel'&&!window.confirm('Cancel this pending action?'))return;
        const response=await fetch(root.dataset[kind],{method:'POST',headers:{'Content-Type':'application/json','RequestVerificationToken':token},body:JSON.stringify({actionId:selected.actionId,serviceId:selected.serviceId,environment:selected.environment,reason})});
        if(!response.ok) window.alert(await response.text());
    }
    const debounce=(fn,delay)=>{let id;return()=>{clearTimeout(id);id=setTimeout(fn,delay);}};
    root.querySelector('[data-search]').addEventListener('input',debounce(reload,300)); root.querySelector('[data-status]').addEventListener('change',reload); root.querySelector('[data-refresh]').addEventListener('click',reload);
    root.querySelector('[data-inspector-close]').addEventListener('click',()=>{inspector.hidden=true;selected=null;}); root.querySelectorAll('[data-command]').forEach(button=>button.addEventListener('click',()=>command(button.dataset.command)));
    window.addEventListener('mule:control-plane:changed',event=>{if(['all','actions'].includes(event.detail?.scope))reload();}); window.setInterval(reload,15000);
    function escapeHtml(value){const node=document.createElement('div');node.textContent=value;return node.innerHTML;} reload();
})();
