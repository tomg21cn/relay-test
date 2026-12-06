# 云桥 Abasthan 版 · 部署仓

Render 桥（云端中转站）单端口移植版，宿主：Abasthan Web Service（Free 档）。
**当前版本 v7.1-ab（双口版），已部署并全项验收通过（2026-12-07 凌晨）。**

## 文件
- `apiserver.py` — v7.1-ab 服务端全本（API + mux 隧道 + fetch/filler；主口 $PORT 默认 8080 + **副口 5173**），纯标准库
- `requirements.txt` — 空（无第三方依赖）

## 为什么有 5173 副口（503 根因，必读）
平台网关的健康检查与路由**固定打预设端口 5173**（Vite 默认口），从不探测应用真实监听；部署日志的 "Port discovery: 5173,8080,9400" 是模板硬编码（9400 根本不存在）。应用只监听 8080 时公网 100% 503。详见项目目录《503根因调查报告.md》。

## 面板创建参数（Web Service / Python）
| 项 | 值 |
|---|---|
| 类型 | Web Service |
| 仓库 | tomg21cn/relay-test（main 分支，Auto Deploy On） |
| 运行时 | Python 3.12 |
| Build Command | `pip install -r requirements.txt` |
| Start Command | `python3 apiserver.py` |
| 实例 | Free（实测 256MB / 0.1 核，**会休眠**） |
| 环境变量 | `DAV_PASS=dav2026`（可选，默认同值）；`FILL_RATIO` 默认 0 |

坑：创建页 Branch 显示灰色占位符 "main" 但实际可能为空——**确认下拉里真的选了 main**。
坑：平台**不注入 PORT 环境变量**（文档宣称会），apiserver 用默认 8080 兜底。

## 部署后验收清单（逐条跑）
```bash
# 1. 状态口 → 预期 {"ok": true, "service": "abasthan-bridge v7.1-ab", ...}
curl -u dav:dav2026 https://<域名>/

# 2. WS 握手 → 预期 HTTP/1.1 101 Switching Protocols
curl -i -u dav:dav2026 -H "Connection: Upgrade" -H "Upgrade: websocket" \
  -H "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" -H "Sec-WebSocket-Version: 13" \
  https://<域名>/tun/

# 3. 部署日志确认双口 → 预期两行：
#    DLAPI v7.1-ab listening on 0.0.0.0:8080 + secondary :5173 ...
#    SECONDARY listening on 0.0.0.0:5173 (gateway route fix v7.1)

# 4. 真实客户端（实体机）：
#    cloud-proxy-v2.6.bat -Server https://<域名>
#    预期 4 条 tunnel connected + HTTPTEST 200 + TLSTEST 200（出口=容器 NAT）
```

## 平台已知特性（2026-12-07 实测，全部有实验记录）
- **Free 档会休眠**（闲置后请求触发约 25 秒唤醒页），文档未提
- **网关路由固定打 5173**，9400 是伪端口发现模板（详见调查报告）
- **PORT 环境变量实际不注入**
- **SSH 会话文件系统是会话级临时的**（会话断开即丢，netns 共享故监听在会话期间有效）
- **SSH 容器内层授权与 app 健康绑定**：CRASH 时容器内 sshd 拒一切 key；LIVE 后立即恢复
- 无持久化：重新部署 = Git 重拉，web/ 清零；数据库产品全部未上线（Soon）
- 出站仅 80/443；网关对 WS 长连接有例行轮换（客户端 v2.6 有 2s 重连韧性）
- 实测 256MB（定价页写 512MB，又一处不一致）

## 当前部署实例
| 项 | 值 |
|---|---|
| App ID | 6b15806131147c43af7a1bcb（relay-test / WEB SERVICE / Free） |
| 域名 | https://solution-grandiose-turtle.abasthan.app |
| 首部署 Deployment | 6b15806131147c43af7a1bcd |
| 现役版本 | v7.1-ab（commit 422194d） |
| 旧静态站 | 已退役（MARKED_FOR_DELETE，名额已释放） |
