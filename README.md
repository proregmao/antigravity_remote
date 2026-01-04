# Antigravity Remote (AR)

基于 Rust 和 Vue 3 的工业级 B/S 架构远程管理系统。

## 项目结构
- `ar_lib`: 协议定义 (Protobuf) 与通用工具。
- `ar_server`: 控制端服务端 (Axum + SQLite + Broker)。
- `ar_client`: 受控端客户端 (PTY + 隧道)。
- `ar_web`: 管理后台前端 (Vue 3 + Naive UI + Xterm.js)。

## 快速启动

### 1. 编译后端
```bash
cargo build
```

### 2. 运行服务端
```bash
./target/debug/ar_server
# API 运行在 58091
# 隧道运行在 58090
```

### 3. 运行受控端 (客户端)
```bash
./target/debug/ar_client
```

### 4. 启动前端
```bash
cd ar_web
npm install
npm run dev
```

## 核心特性
- [x] **反向连接**: 客户端主动向服务端发起连接，无需公网 IP。
- [x] **双向 TTY 隧道**: 基于 Xterm.js 提供丝滑的网页终端体验。
- [x] **多路复用**: 单个 TCP 连接支撑无限虚拟通道。
- [x] **资产管理**: 自动发现并注册计算节点信息。
