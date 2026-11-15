(() => {
    const root=document.querySelector('[data-mcp-simple-grid]'); if(!root||!window.agGrid)return;
    const kind=root.dataset.kind;
    const columns=kind==='agents'?[{field:'serviceId',headerName:'Service',flex:1},{field:'environment',width:140},{field:'instanceId',headerName:'Instance',flex:1},{field:'applicationVersion',headerName:'Version',width:120},{field:'lastSeenOnUtc',headerName:'Last seen',width:180,valueFormatter:p=>new Date(p.value).toLocaleString()},{field:'pendingJournalEntries',headerName:'Journal',width:110}]:[{field:'kind',width:130},{field:'status',width:120},{field:'serviceId',headerName:'Service',flex:1},{field:'environment',width:130},{field:'requestedBy',headerName:'Requested by',width:160},{field:'createdOnUtc',headerName:'Created',width:180,valueFormatter:p=>new Date(p.value).toLocaleString()},{field:'message',flex:1}];
    const grid=agGrid.createGrid(document.getElementById('mcpSimpleGrid'),{theme:'legacy',columnDefs:columns,defaultColDef:{sortable:true,resizable:true},rowData:[]});
    async function load(){const response=await fetch(root.dataset.source);if(response.ok){const data=await response.json();grid.setGridOption('rowData',data.items||[]);}}
    root.querySelector('[data-refresh]')?.addEventListener('click',load);window.addEventListener('mule:control-plane:changed',event=>{if(['all',kind,'instances'].includes(event.detail?.scope))load();});window.setInterval(load,15000);load();
})();
