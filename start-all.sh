#!/bin/bash
echo "========================================"
echo "  Saga 分布式事务演示 - 启动脚本"
echo "========================================"
echo ""

echo "[1/4] 启动基础设施 (Redis, PostgreSQL, MySQL, MongoDB)..."
docker-compose up -d redis postgres mysql mongodb
if [ $? -ne 0 ]; then
    echo "基础设施启动失败！"
    exit 1
fi

echo ""
echo "等待数据库初始化..."
sleep 15

echo ""
echo "[2/4] 构建并启动订单服务..."
docker-compose up -d --build order-service

echo ""
echo "[3/4] 构建并启动库存服务..."
docker-compose up -d --build inventory-service

echo ""
echo "[4/4] 构建并启动支付服务和 Saga 协调器..."
docker-compose up -d --build payment-service saga-orchestrator

echo ""
echo "========================================"
echo "  启动完成！"
echo "========================================"
echo ""
echo "服务地址:"
echo "  - Saga 监控面板: http://localhost:3000/dashboard"
echo "  - 订单服务 HTTP: http://localhost:3001"
echo "  - 库存服务 HTTP: http://localhost:8081"
echo "  - 支付服务 HTTP: http://localhost:8001"
echo ""
echo "查看日志: docker-compose logs -f"
echo "停止服务: docker-compose down"
