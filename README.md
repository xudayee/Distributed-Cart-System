# Distributed-Cart-System
分布式购物车系统
##项目简介
本项目实现了一个支持网络分区的分布式购物车服务。
**购物车核心路径 (AP)**：使用 CRDT (OR-Set) 与版本向量 (Version Vector)，确保网络分区期间用户可以继续添加/修改商品，恢复后自动合并，**绝不覆盖**并发添加的商品。
**结账/库存路径 (CP)**：使用基于 Raft 协议的线性一致性 CAS (Compare-And-Swap)，防止高并发下的库存超卖。

## 架构设计
- `gateway.py`：Web 网关与前端页面，负责路由转发。
- `cart_replica.py`：购物车 CRDT 副本节点（3 个），通过 Gossip 协议同步状态。
- `node.py`：Raft 节点（4 个），处理分片 KV 存储及 CAS 操作。

## 快速启动

**1. 安装依赖**：
```bash
pip install flask requests
