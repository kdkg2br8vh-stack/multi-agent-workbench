$('#openCmdBtn').onclick = () => openCmdPalette();
$('#cmdInput').addEventListener('input', e => renderCmdList(e.target.value));
$('#cmdInput').addEventListener('keydown', e => {
  if(e.key === 'Enter'){ e.preventDefault(); window.runCmdPalette(); }
});
$('#cmdModal').addEventListener('click', e => { if(e.target.id === 'cmdModal') closeCmdPalette(); });

// 初始化（v4 五视图控制塔）
applySendMode('chat');
renderMsgs();
renderLanes();
renderTemplates();
renderDockRoute();
renderDockContract();
renderContracts();
renderContractSelects();
renderMaxConcurrent();
initDagPanZoom();
const __savedView = (() => { try{ return localStorage.getItem('wb_view_v4'); }catch(e){ return null; } })();
switchView(['dag','commander','fleet','locks','policies','memory'].includes(__savedView) ? __savedView : 'dag');
refresh();
connectSSE();
