const express = require('express');

function createHTTPServer(sagaManager) {
  const app = express();
  app.use(express.json());

  app.get('/health', (req, res) => {
    res.json({ status: 'ok', service: 'saga-orchestrator' });
  });

  app.post('/saga/order', async (req, res) => {
    try {
      const { userId, productId, quantity, amount, paymentMethod, timeoutSeconds } = req.body;

      if (!userId || !productId || !quantity || !amount) {
        return res.status(400).json({
          success: false,
          message: 'Missing required fields: userId, productId, quantity, amount',
        });
      }

      const options = {};
      if (timeoutSeconds) {
        options.timeoutSeconds = parseInt(timeoutSeconds);
      }

      const saga = await sagaManager.createSaga('order_saga', {
        userId,
        productId,
        quantity: parseInt(quantity),
        amount: parseFloat(amount),
        paymentMethod: paymentMethod || 'alipay',
      }, options);

      res.json({
        success: true,
        sagaId: saga.id,
        status: saga.status,
        timeoutAt: saga.timeoutAt,
        message: 'Saga started',
      });
    } catch (error) {
      console.error('Create saga error:', error);
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.get('/saga/:sagaId', async (req, res) => {
    try {
      const saga = await sagaManager.getSaga(req.params.sagaId);
      if (!saga) {
        return res.status(404).json({
          success: false,
          message: 'Saga not found',
        });
      }
      res.json({ success: true, data: saga });
    } catch (error) {
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.get('/saga/:sagaId/graph', async (req, res) => {
    try {
      const graph = await sagaManager.getSagaStateGraph(req.params.sagaId);
      if (!graph) {
        return res.status(404).json({
          success: false,
          message: 'Saga not found',
        });
      }
      res.json({ success: true, data: graph });
    } catch (error) {
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.get('/sagas', async (req, res) => {
    try {
      const limit = parseInt(req.query.limit) || 100;
      const offset = parseInt(req.query.offset) || 0;
      const status = req.query.status || null;
      const sagas = await sagaManager.listSagas(limit, offset, status);
      res.json({ success: true, data: sagas, count: sagas.length });
    } catch (error) {
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.get('/status-counts', async (req, res) => {
    try {
      const counts = await sagaManager.getStatusCounts();
      res.json({ success: true, data: counts });
    } catch (error) {
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.get('/dead-letters', async (req, res) => {
    try {
      const limit = parseInt(req.query.limit) || 100;
      const dlq = await sagaManager.listDeadLetters(limit);
      res.json({ success: true, data: dlq, count: dlq.length });
    } catch (error) {
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.post('/saga/:sagaId/recover', async (req, res) => {
    try {
      const saga = await sagaManager.triggerRecovery(req.params.sagaId);
      if (!saga) {
        return res.status(404).json({
          success: false,
          message: 'Saga not found',
        });
      }
      res.json({ success: true, data: saga });
    } catch (error) {
      res.status(500).json({
        success: false,
        message: error.message,
      });
    }
  });

  app.get('/dashboard', (req, res) => {
    res.send(`
<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Saga 协调器 - 状态监控</title>
  <style>
    * { margin: 0; padding: 0; box-sizing: border-box; }
    body { font-family: 'Segoe UI', Tahoma, sans-serif; background: #f0f2f5; padding: 20px; }
    .container { max-width: 1200px; margin: 0 auto; }
    h1 { color: #1a1a2e; margin-bottom: 20px; }
    .card { background: white; border-radius: 12px; padding: 24px; margin-bottom: 20px; box-shadow: 0 2px 8px rgba(0,0,0,0.08); }
    .form-group { display: flex; gap: 12px; flex-wrap: wrap; }
    input { padding: 10px 14px; border: 1px solid #ddd; border-radius: 8px; font-size: 14px; flex: 1; min-width: 120px; }
    button { padding: 10px 20px; background: #4f46e5; color: white; border: none; border-radius: 8px; cursor: pointer; font-size: 14px; }
    button:hover { background: #4338ca; }
    .tabs { display: flex; gap: 4px; margin-bottom: 16px; border-bottom: 2px solid #e5e7eb; }
    .tab { padding: 10px 20px; cursor: pointer; border-bottom: 2px solid transparent; margin-bottom: -2px; color: #6b7280; }
    .tab.active { color: #4f46e5; border-bottom-color: #4f46e5; font-weight: 600; }
    .saga-list { display: grid; gap: 12px; }
    .saga-item { padding: 16px; border: 1px solid #e5e7eb; border-radius: 8px; cursor: pointer; transition: all 0.2s; }
    .saga-item:hover { border-color: #4f46e5; background: #f9fafb; }
    .status-badge { display: inline-block; padding: 4px 10px; border-radius: 12px; font-size: 12px; font-weight: 600; }
    .status-PENDING { background: #fef3c7; color: #92400e; }
    .status-IN_PROGRESS { background: #dbeafe; color: #1e40af; }
    .status-SUCCEEDED { background: #d1fae5; color: #065f46; }
    .status-FAILED { background: #fee2e2; color: #991b1b; }
    .status-COMPENSATING { background: #fce7f3; color: #9d174d; }
    .status-COMPENSATED { background: #e0e7ff; color: #3730a3; }
    .status-COMPENSATION_FAILED { background: #fecaca; color: #7f1d1d; }
    .status-COMPENSATION_SCHEDULED { background: #fef3c7; color: #92400e; }
    .status-TIMED_OUT { background: #fed7aa; color: #9a3412; }
    .filter-row { display: flex; gap: 10px; margin-bottom: 12px; align-items: center; }
    .filter-row select { padding: 8px 12px; border: 1px solid #ddd; border-radius: 6px; font-size: 14px; }
    .timeout-input { width: 140px; }
    .timeout-badge { background: #fed7aa; color: #9a3412; padding: 2px 8px; border-radius: 4px; font-size: 11px; margin-left: 6px; }
    .step-list { display: flex; gap: 8px; margin-top: 12px; flex-wrap: wrap; }
    .step-item { display: flex; align-items: center; gap: 6px; padding: 6px 12px; border-radius: 6px; font-size: 13px; background: #f3f4f6; }
    .step-success { background: #d1fae5; color: #065f46; }
    .step-failed { background: #fee2e2; color: #991b1b; }
    .step-running { background: #dbeafe; color: #1e40af; animation: pulse-bg 1.5s infinite; }
    .step-compensated { background: #e0e7ff; color: #3730a3; }
    .step-scheduled { background: #fef3c7; color: #92400e; }
    .step-pending { background: #f3f4f6; color: #6b7280; }
    @keyframes pulse-bg { 0%, 100% { opacity: 1; } 50% { opacity: 0.7; } }
    .detail-view { display: none; }
    .detail-view.active { display: block; }
    .back-btn { background: #6b7280; margin-bottom: 16px; }
    .back-btn:hover { background: #4b5563; }
    .detail-info { margin-bottom: 20px; }
    .detail-info h2 { margin-bottom: 16px; }
    .info-row { display: flex; padding: 8px 0; border-bottom: 1px solid #f3f4f6; }
    .info-label { width: 160px; color: #6b7280; }
    .info-value { flex: 1; color: #111827; font-weight: 500; }
    .step-detail { padding: 16px; border: 1px solid #e5e7eb; border-radius: 8px; margin-bottom: 12px; }
    .step-detail h3 { margin-bottom: 8px; }
    .error-box { background: #fef2f2; border: 1px solid #fecaca; color: #991b1b; padding: 10px; border-radius: 6px; margin-top: 8px; font-size: 13px; }
    .warn-box { background: #fffbeb; border: 1px solid #fcd34d; color: #92400e; padding: 10px; border-radius: 6px; margin-top: 8px; font-size: 13px; }
    .timeline { position: relative; padding-left: 24px; }
    .timeline::before { content: ''; position: absolute; left: 8px; top: 0; bottom: 0; width: 2px; background: #e5e7eb; }
    .timeline-item { position: relative; padding: 12px 0; }
    .timeline-item::before { content: ''; position: absolute; left: -20px; top: 16px; width: 12px; height: 12px; border-radius: 50%; background: #d1d5db; border: 2px solid white; }
    .timeline-item.success::before { background: #10b981; }
    .timeline-item.failed::before { background: #ef4444; }
    .timeline-item.running::before { background: #3b82f6; animation: pulse 1.5s infinite; }
    @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.5; } }
    .retry-badge { background: #fef3c7; color: #92400e; padding: 2px 6px; border-radius: 4px; font-size: 11px; margin-left: 6px; }
    .compensate-badge { background: #fce7f3; color: #9d174d; padding: 2px 6px; border-radius: 4px; font-size: 11px; margin-left: 6px; }
    .dlq-item { padding: 12px; background: #fef2f2; border: 1px solid #fecaca; border-radius: 8px; margin-bottom: 8px; }
    .dlq-item h4 { color: #991b1b; margin-bottom: 4px; font-size: 14px; }
    .dlq-item p { color: #7f1d1d; font-size: 13px; }
    .dlq-item .meta { color: #9ca3af; font-size: 12px; margin-top: 4px; }
    .empty-state { text-align: center; padding: 40px; color: #9ca3af; }
    .stats-row { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 16px; }
    .stat-card { padding: 16px; border-radius: 8px; text-align: center; }
    .stat-card .number { font-size: 28px; font-weight: 700; }
    .stat-card .label { font-size: 13px; color: #6b7280; margin-top: 4px; }
    .stat-success { background: #d1fae5; }
    .stat-success .number { color: #065f46; }
    .stat-failed { background: #fee2e2; }
    .stat-failed .number { color: #991b1b; }
    .stat-running { background: #dbeafe; }
    .stat-running .number { color: #1e40af; }
    .stat-compensated { background: #e0e7ff; }
    .stat-compensated .number { color: #3730a3; }
  </style>
</head>
<body>
  <div class="container">
    <h1>🎭 Saga 协调器监控面板</h1>
    
    <div class="card">
      <h3 style="margin-bottom: 16px;">创建订单 Saga</h3>
      <div class="form-group">
        <input type="text" id="userId" placeholder="用户ID (user_001)" value="user_001">
        <input type="text" id="productId" placeholder="商品ID (prod_001)" value="prod_001">
        <input type="number" id="quantity" placeholder="数量" value="1">
        <input type="number" id="amount" placeholder="金额" value="99.00">
        <input type="text" id="paymentMethod" placeholder="支付方式" value="alipay">
        <input type="number" id="timeoutSeconds" class="timeout-input" placeholder="超时秒数" value="1800">
        <button onclick="createSaga()">创建订单</button>
      </div>
    </div>

    <div class="card">
      <div class="tabs">
        <div class="tab active" onclick="switchTab('sagas')">Saga 实例</div>
        <div class="tab" onclick="switchTab('dlq')">死信队列</div>
      </div>

      <div id="statsRow" class="stats-row">
        <div class="stat-card stat-success"><div class="number" id="statSuccess">0</div><div class="label">成功</div></div>
        <div class="stat-card stat-running"><div class="number" id="statRunning">0</div><div class="label">执行中</div></div>
        <div class="stat-card stat-failed"><div class="number" id="statFailed">0</div><div class="label">失败</div></div>
        <div class="stat-card stat-compensated"><div class="number" id="statCompensated">0</div><div class="label">已补偿</div></div>
      </div>

      <div id="sagasTab">
        <div class="filter-row">
          <button onclick="refreshList()" style="margin: 0;">🔄 刷新列表</button>
          <span style="color: #6b7280; font-size: 14px;">状态过滤:</span>
          <select id="statusFilter" onchange="refreshList()">
            <option value="">全部</option>
            <option value="PENDING">待执行</option>
            <option value="IN_PROGRESS">执行中</option>
            <option value="SUCCEEDED">成功</option>
            <option value="FAILED">失败</option>
            <option value="COMPENSATING">补偿中</option>
            <option value="COMPENSATED">已补偿</option>
            <option value="COMPENSATION_FAILED">补偿失败</option>
          </select>
        </div>
        <div id="sagaList" class="saga-list"></div>
      </div>

      <div id="dlqTab" style="display:none;">
        <button onclick="refreshDLQ()" style="margin-bottom: 12px;">🔄 刷新死信队列</button>
        <div id="dlqList"></div>
      </div>
    </div>

    <div id="detailView" class="card detail-view">
      <button class="back-btn" onclick="showList()">← 返回列表</button>
      <div id="detailContent"></div>
    </div>
  </div>

  <script>
    let currentTab = 'sagas';

    function switchTab(tab) {
      currentTab = tab;
      document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
      event.target.classList.add('active');
      document.getElementById('sagasTab').style.display = tab === 'sagas' ? 'block' : 'none';
      document.getElementById('dlqTab').style.display = tab === 'dlq' ? 'block' : 'none';
      if (tab === 'dlq') refreshDLQ();
    }

    async function createSaga() {
      const data = {
        userId: document.getElementById('userId').value,
        productId: document.getElementById('productId').value,
        quantity: parseInt(document.getElementById('quantity').value),
        amount: parseFloat(document.getElementById('amount').value),
        paymentMethod: document.getElementById('paymentMethod').value,
        timeoutSeconds: parseInt(document.getElementById('timeoutSeconds').value),
      };

      try {
        const res = await fetch('/saga/order', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(data),
        });
        const result = await res.json();
        if (result.success) {
          alert('Saga 创建成功！ID: ' + result.sagaId);
          refreshList();
          refreshStats();
        } else {
          alert('创建失败: ' + result.message);
        }
      } catch (e) {
        alert('请求失败: ' + e.message);
      }
    }

    async function refreshList() {
      try {
        const statusFilter = document.getElementById('statusFilter').value;
        const url = '/sagas?limit=50' + (statusFilter ? '&status=' + statusFilter : '');
        const res = await fetch(url);
        const result = await res.json();
        renderList(result.data);
      } catch (e) {
        console.error(e);
      }
    }

    async function refreshStats() {
      try {
        const res = await fetch('/status-counts');
        const result = await res.json();
        if (result.success) {
          updateStats(result.data);
        }
      } catch (e) {
        console.error(e);
      }
    }

    function updateStats(counts) {
      const success = (counts.SUCCEEDED || 0) + (counts.COMPENSATED || 0);
      const running = (counts.PENDING || 0) + (counts.IN_PROGRESS || 0);
      const failed = (counts.FAILED || 0) + (counts.COMPENSATION_FAILED || 0);
      const compensating = counts.COMPENSATING || 0;
      
      document.getElementById('statSuccess').textContent = success;
      document.getElementById('statRunning').textContent = running;
      document.getElementById('statFailed').textContent = failed;
      document.getElementById('statCompensated').textContent = compensating;
    }

    function getStepClass(status) {
      switch(status) {
        case 'SUCCEEDED': return 'step-success';
        case 'FAILED': return 'step-failed';
        case 'RUNNING': return 'step-running';
        case 'COMPENSATING': return 'step-running';
        case 'COMPENSATED': return 'step-compensated';
        case 'COMPENSATION_SCHEDULED': return 'step-scheduled';
        case 'COMPENSATION_FAILED': return 'step-failed';
        default: return 'step-pending';
      }
    }

    function renderList(sagas) {
      const container = document.getElementById('sagaList');
      if (sagas.length === 0) {
        container.innerHTML = '<div class="empty-state">暂无 Saga 实例</div>';
        return;
      }
      container.innerHTML = sagas.map(saga => {
        let timeoutInfo = '';
        if (saga.timeoutAt && !saga.timedOut && saga.status !== 'SUCCEEDED' && saga.status !== 'COMPENSATED' && saga.status !== 'COMPENSATION_FAILED') {
          const timeoutTime = new Date(saga.timeoutAt);
          timeoutInfo = '<span class="timeout-badge">⏰ ' + timeoutTime.toLocaleTimeString() + ' 超时</span>';
        }
        if (saga.timedOut) {
          timeoutInfo = '<span class="timeout-badge">⌛ 已超时</span>';
        }
        return \`
        <div class="saga-item" onclick="showDetail('\${saga.id}')">
          <div style="display: flex; justify-content: space-between; align-items: center;">
            <strong>\${saga.id}</strong>
            <span class="status-badge status-\${saga.status}">\${saga.status}</span>
          </div>
          <div style="color: #6b7280; font-size: 13px; margin-top: 4px;">
            \${new Date(saga.createdAt).toLocaleString()}
            \${timeoutInfo}
          </div>
          <div class="step-list">
            \${saga.steps.map(step => {
              return '<span class="step-item ' + getStepClass(step.status) + '">' + step.name + '</span>';
            }).join('')}
          </div>
        </div>
      \`}).join('');
    }

    async function refreshDLQ() {
      try {
        const res = await fetch('/dead-letters?limit=50');
        const result = await res.json();
        renderDLQ(result.data);
      } catch (e) {
        console.error(e);
      }
    }

    function renderDLQ(items) {
      const container = document.getElementById('dlqList');
      if (items.length === 0) {
        container.innerHTML = '<div class="empty-state">死信队列为空 ✅</div>';
        return;
      }
      container.innerHTML = items.map(item => \`
        <div class="dlq-item">
          <h4>Saga: \${item.sagaId} | 步骤: \${item.stepIndex}</h4>
          <p>\${item.error}</p>
          <div class="meta">失败时间: \${new Date(item.failedAt).toLocaleString()}</div>
        </div>
      \`).join('');
    }

    async function showDetail(sagaId) {
      document.querySelector('.card:nth-of-type(2)').style.display = 'none';
      const detailView = document.getElementById('detailView');
      detailView.classList.add('active');
      
      try {
        const res = await fetch('/saga/' + sagaId + '/graph');
        const result = await res.json();
        if (result.success) {
          renderDetail(result.data);
        }
      } catch (e) {
        console.error(e);
      }
    }

    function showList() {
      document.getElementById('detailView').classList.remove('active');
      document.querySelector('.card:nth-of-type(2)').style.display = 'block';
      refreshList();
    }

    function renderDetail(graph) {
      const container = document.getElementById('detailContent');
      
      let html = '<div class="detail-info">';
      html += '<h2>Saga 详情 - ' + graph.sagaId + '</h2>';
      html += '<div class="info-row"><span class="info-label">状态</span><span class="info-value"><span class="status-badge status-' + graph.status + '">' + graph.status + '</span>';
      if (graph.timedOut) {
        html += '<span class="timeout-badge">⌛ 已超时</span>';
      }
      html += '</span></div>';
      html += '<div class="info-row"><span class="info-label">类型</span><span class="info-value">' + graph.type + '</span></div>';
      html += '<div class="info-row"><span class="info-label">创建时间</span><span class="info-value">' + new Date(graph.createdAt).toLocaleString() + '</span></div>';
      html += '<div class="info-row"><span class="info-label">更新时间</span><span class="info-value">' + new Date(graph.updatedAt).toLocaleString() + '</span></div>';
      
      if (graph.timeoutAt) {
        const timeoutLabel = graph.timedOut ? '超时时间' : '超时时间';
        const timeoutClass = graph.timedOut ? 'style="color:#dc2626;font-weight:600;"' : '';
        html += '<div class="info-row"><span class="info-label">' + timeoutLabel + '</span><span class="info-value" ' + timeoutClass + '>' + new Date(graph.timeoutAt).toLocaleString() + ' (' + Math.round(graph.timeoutSeconds / 60) + '分钟)</span></div>';
      }
      if (graph.timedOutAt) {
        html += '<div class="info-row"><span class="info-label">超时触发时间</span><span class="info-value" style="color:#dc2626;">' + new Date(graph.timedOutAt).toLocaleString() + '</span></div>';
      }
      
      if (graph.error) {
        html += '<div class="info-row"><span class="info-label">错误信息</span><span class="info-value" style="color:#dc2626;">' + graph.error + '</span></div>';
      }
      
      html += '<div class="info-row"><span class="info-label">总步骤数</span><span class="info-value">' + graph.summary.totalSteps + '</span></div>';
      html += '<div class="info-row"><span class="info-label">成功步骤</span><span class="info-value" style="color:#065f46;">' + graph.summary.succeededSteps + '</span></div>';
      html += '<div class="info-row"><span class="info-label">补偿步骤</span><span class="info-value" style="color:#3730a3;">' + graph.summary.compensatedSteps + '</span></div>';
      html += '<div class="info-row"><span class="info-label">总重试次数</span><span class="info-value">' + graph.summary.totalRetries + '</span></div>';
      html += '<div class="info-row"><span class="info-label">总补偿重试</span><span class="info-value">' + graph.summary.totalCompensationRetries + '</span></div>';
      html += '</div>';

      html += '<h3 style="margin-bottom: 16px;">执行步骤</h3>';
      html += '<div class="timeline">';
      
      graph.steps.forEach((step, index) => {
        let itemClass = '';
        if (step.status === 'SUCCEEDED' || step.status === 'COMPENSATED') itemClass = 'success';
        else if (step.status === 'FAILED' || step.status === 'COMPENSATION_FAILED') itemClass = 'failed';
        else if (step.status === 'RUNNING' || step.status === 'COMPENSATING' || step.status === 'COMPENSATION_SCHEDULED') itemClass = 'running';
        
        html += '<div class="timeline-item ' + itemClass + '">';
        html += '<h4>' + (index + 1) + '. ' + step.name;
        
        if (step.retries > 0) {
          html += '<span class="retry-badge">正向重试 ' + step.retries + ' 次</span>';
        }
        if (step.compensationRetries > 0) {
          html += '<span class="compensate-badge">补偿重试 ' + step.compensationRetries + ' 次</span>';
        }
        
        html += '</h4>';
        html += '<p style="color: #6b7280; font-size: 13px; margin: 4px 0;">状态: <span class="status-badge status-' + step.status + '">' + step.status + '</span></p>';
        
        if (step.nextCompensationAt) {
          html += '<div class="warn-box">⏰ 下次补偿时间: ' + new Date(step.nextCompensationAt).toLocaleString() + '</div>';
        }
        
        if (step.startedAt) {
          html += '<p style="color: #6b7280; font-size: 12px;">开始: ' + new Date(step.startedAt).toLocaleString() + '</p>';
        }
        if (step.completedAt) {
          html += '<p style="color: #6b7280; font-size: 12px;">完成: ' + new Date(step.completedAt).toLocaleString() + '</p>';
        }
        if (step.compensationCompletedAt) {
          html += '<p style="color: #6b7280; font-size: 12px;">补偿完成: ' + new Date(step.compensationCompletedAt).toLocaleString() + '</p>';
        }
        
        if (step.error) {
          html += '<div class="error-box">正向错误: ' + step.error + '</div>';
        }
        if (step.compensationError) {
          html += '<div class="error-box">补偿错误: ' + step.compensationError + '</div>';
        }
        
        html += '</div>';
      });
      
      html += '</div>';

      if (!graph.summary.isFinal) {
        html += '<button onclick="recoverSaga(\\'' + graph.sagaId + '\\')" style="margin-top: 20px;">🔄 手动触发恢复</button>';
      }

      container.innerHTML = html;
    }

    async function recoverSaga(sagaId) {
      if (!confirm('确定要触发恢复吗？')) return;
      try {
        const res = await fetch('/saga/' + sagaId + '/recover', { method: 'POST' });
        const result = await res.json();
        if (result.success) {
          alert('恢复已触发！');
          showDetail(sagaId);
        }
      } catch (e) {
        alert('恢复失败: ' + e.message);
      }
    }

    refreshList();
    refreshStats();
    setInterval(() => {
      if (currentTab === 'sagas' && !document.getElementById('detailView').classList.contains('active')) {
        refreshList();
      }
      refreshStats();
    }, 5000);
  </script>
</body>
</html>
    `);
  });

  return app;
}

module.exports = { createHTTPServer };
