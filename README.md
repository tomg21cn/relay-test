# 云桥 Abasthan 版 · 部署仓

Render 桥（云端中转站）单端口移植版，宿主：Abasthan Web Service（Free 档）。

## 文件
- `apiserver.py` — v7.0-ab 服务端全本（API + mux 隧道 + fetch/filler 单端口合一），纯标准库
- `requirements.txt` — 空（无第三方依赖）

## 面板创建参数（Web Service / Python）
| 项 | 值 |
|---|---|
| 类型 | Web Service |
| 仓库 | tomg21cn/relay-test（main 分支） |
| 运行时 | Python 3.12（或面板默认） |
| Build Command | `pip install -r requirements.txt` |
| Start Command | `python3 apiserver.py` |
| 实例 | Free（256MB / 0.1 核） |
| 环境变量 | `DAV_PASS=dav2026`（可选，默认同值）；`FILL_RATIO=0`（默认关） |

注意：创建页 Branch 输入框显示灰色占位符 "main" 但实际为空——**必须手动填写 main**（首个静态站踩过的坑）。

## 部署后验收
```bash
# 1. 状态口（预期 {"ok": true, "service": "abasthan-bridge v7.0-ab", ...}）
curl -u dav:dav2026 https://<域名>/

# 2. WS 隧道口（预期 HTTP/1.1 101 Switching Protocols）
curl -i -u dav:dav2026 -H "Connection: Upgrade" -H "Upgrade: websocket" \
  -H "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" -H "Sec-WebSocket-Version: 13" \
  https://<域名>/tun/

# 3. 客户端实弹：cloud-proxy-v2.6.bat -Server https://<域名>
#    预期 4 条 tunnel connected + HTTPTEST 200 + TLSTEST 200
```

## 平台已知特性（2026-12-06 实测）
- **免费档会休眠**：闲置后休眠，请求触发唤醒页（约 25 秒冷启动），文档未提
- **无持久化**：重新部署 = 代码从 Git 重拉，web/ 目录数据清零
- **出站仅 80/443**：CONNECT 隧道只支持 80/443 目标
- 入站经 Cloudflare（*.abasthan.app），WS 长连接质量待验收
- 已知 bug：端口发现报幽灵端口（5173/9400）致 503，调查进行中
