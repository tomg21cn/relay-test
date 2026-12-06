#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Abasthan 云桥服务端 v7.1-ab（血统：Render 版 apiserver v6.5-fill0 固化版）

v7.1 变更（2026-12-07 凌晨 503 根因实验产物）：
  - 实验实锤：平台网关的健康检查与路由目标为预设端口 5173（Vite 默认口），
    从不探测 8080。容器仅监听 8080（健康自测 200）时公网仍 503；
    容器内 5173 起任意 HTTP 服务后公网立刻 200（路由 5173）；
    杀掉 5173 后公网 502（网关直连失败）。且 PORT 环境变量平台并未注入
    （文档宣称注入，实测 PORT= 空）。
  - 对策：主口照旧监听 $PORT（默认 8080），并补第二个监听口 0.0.0.0:5173，
    同一 H handler，WS 升级与 API 双口等效，网关路由 5173 即命中。
与 v6.5 的差异（单端口移植手术，Abasthan Web Service 专用）：
  - 三口合一：API(7910)/代理测试(7920)/mux隧道(7921) 合并为一个 0.0.0.0:$PORT
    （PORT 由平台注入，默认 8080）。WS 升级请求（/tun/ + Upgrade: websocket）
    在 HTTP handler 内直接完成 101 握手并接管 socket，Basic 认证由本进程校验
    （原 Render/InstaBox 版由 nginx auth_basic 承担）
  - 删除容器侧自检代理 7920（ProxyServer/ProxyHandler），自检直接 curl 主端口
  - 数据目录从 /opt/web 硬编码改为 app 目录下 web/（平台 SFTP 可达），
    不可写时自动回退 /tmp/dlweb
  - 下载引擎 curl/aria2 保留（容器内未安装时报错提示）
  - 内存适配沿用 v6.2 策略（512K 线程栈/空闲流收割 15 分钟/每流上限 32/60 秒 gc）
  - v6.3 隧道分片重组、僵尸流拒绝；v6.4 收少发多 FILL_RATIO；v6.5 HTTP 口 fetch+filler
    全部保留
接口（与 v6.5 一致，仅端口合并）：
  GET  /api/status         任务 + 磁盘 + files/trash 目录 + 历史
  POST /api/download       {"url","engine","filename"}
  POST /api/cancel         {"id"}
  POST /api/file-op        {"action":"trash|delete|trash-delete|trash-clear","name":"可选"}
  GET  /api/gh/search      ?q=关键词&page=1     GitHub 仓库搜索（容器代理）
  GET  /api/gh/releases    ?repo=owner/name     GitHub Release 附件列表（容器代理）
  GET  /api/fetch          ?url=                服务端代取（真包）
  GET  /api/filler         ?bytes=N             服务端填充（假包，池循环产出）
  WSS  /tun/               mux 隧道（Basic dav:dav2026）
    帧格式: [4字节流ID BE][1字节flag(0=DATA,2=CLOSE,3=FILLER)][2字节长度 BE][payload]
  GET  /                   极简状态页（认证后）
认证：Basic dav / $DAV_PASS（默认 dav2026）；GitHub Token 可选请求头 X-GH-Token
"""

import base64, gc, hashlib, json, os, queue, re, select, shutil, socket, socketserver, struct, subprocess, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

APP_DIR = os.path.dirname(os.path.abspath(__file__))


def _pick_web_dir():
    """优先 app 目录（SFTP 可见），不可写回退 /tmp"""
    for d in (os.path.join(APP_DIR, 'web'), '/tmp/dlweb'):
        try:
            os.makedirs(d, exist_ok=True)
            probe = os.path.join(d, '.wprobe')
            with open(probe, 'w') as f:
                f.write('ok')
            os.remove(probe)
            return d
        except OSError:
            continue
    return '/tmp/dlweb'


WEB_DIR = _pick_web_dir()
DL_DIR = os.path.join(WEB_DIR, 'files')
TRASH_DIR = os.path.join(WEB_DIR, 'files', 'trash')
LOG_DIR = os.path.join(WEB_DIR, 'logs')
HISTORY_FILE = os.path.join(WEB_DIR, 'history.json')
LISTEN = ('0.0.0.0', int(os.environ.get('PORT', '8080')))
GH_API = 'https://api.github.com'
USER = 'dav'
MAX_RUNNING = 3
MAX_TASKS = 50
MAX_HISTORY = 500
MAX_STREAMS = 32          # v6.2: 48 -> 32
IDLE_STREAM_KILL = 900    # v6.2: 空闲流 15 分钟后由服务端关闭
FILL_RATIO = float(os.environ.get('FILL_RATIO', '0'))  # v6.4: 填充字节/真实字节（0=关闭；开启时设环境变量 FILL_RATIO=0.5）
FILL_BYTES = [0]          # v6.4: 填充累计字节（janitor 日志观测）
DATA_BYTES = [0]          # v6.4b: 真实下行字节计数（真包，对账用）
HTTP_DATA_BYTES = [0]     # v6.5: HTTP 口真包计数（/api/fetch 转发字节）
HTTP_FILL_BYTES = [0]     # v6.5: HTTP 口假包计数（/api/filler 填充字节）
FILL_POOL = bytearray()   # v6.5: 最近真实块环形池（HTTP 口填充源，不生成新数据）
FILL_POOL_MAX = 262144    # v6.5: 池上限 256KB
RE_REPO = re.compile(r'^[\w.-]+/[\w.-]{1,100}$')

threading.stack_size(512 * 1024)   # v6.2: 小线程栈，防内存击穿

os.makedirs(DL_DIR, exist_ok=True)
os.makedirs(TRASH_DIR, exist_ok=True)
os.makedirs(LOG_DIR, exist_ok=True)

TASKS = {}
HISTORY = []
LOCK = threading.Lock()
TUNS = []                 # 在线 TunnelConn 注册表
TUNS_LOCK = threading.Lock()
STREAM_COUNT = [0]        # 当前活跃流数（监控用）


def dav_pass():
    return os.environ.get('DAV_PASS', 'dav2026')


def check_auth(header):
    if not header or not header.startswith('Basic '):
        return False
    try:
        raw = base64.b64decode(header[6:].strip()).decode('utf-8')
    except Exception:
        return False
    u, _, p = raw.partition(':')
    return u == USER and p == dav_pass()


def safe_name(name):
    name = os.path.basename((name or '').strip())
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '_', name).strip('. ')
    return name[:150]


def unique_path(dirp, name):
    if not name:
        name = 'dl-%d.bin' % int(time.time())
    cand = os.path.join(dirp, name)
    if not os.path.exists(cand):
        return cand
    root, ext = os.path.splitext(name)
    i = 1
    while True:
        cand = os.path.join(dirp, '%s-%d%s' % (root, i, ext))
        if not os.path.exists(cand):
            return cand
        root, ext = os.path.splitext(name)
        i += 1


def load_history():
    global HISTORY
    try:
        with open(HISTORY_FILE, 'r', encoding='utf-8') as f:
            HISTORY = json.load(f)
    except Exception:
        HISTORY = []


def save_history():
    try:
        with open(HISTORY_FILE, 'w', encoding='utf-8') as f:
            json.dump(HISTORY, f, ensure_ascii=False)
    except Exception:
        pass


def append_history(t):
    size = 0
    try:
        size = os.path.getsize(t['path'])
    except OSError:
        pass
    HISTORY.insert(0, {'hid': '%d-%s' % (int(time.time()), os.urandom(2).hex()),
                       'filename': t['filename'], 'url': t['url'],
                       'engine': t['engine'], 'size': size,
                       'started': t['started'],
                       'ended': t['ended'] or time.time(),
                       'status': t['status']})
    del HISTORY[MAX_HISTORY:]
    save_history()


def filename_from_url(url):
    p = urllib.parse.urlparse(url)
    return safe_name(os.path.basename(urllib.parse.unquote(p.path)))


def new_task(url, engine, filename):
    tid = '%d-%s' % (int(time.time()), os.urandom(3).hex())
    path = unique_path(DL_DIR, filename)
    logf = os.path.join(LOG_DIR, tid + '.log')
    if engine == 'aria2':
        cmd = ['aria2c', '-x', '16', '-s', '16', '-k', '1M',
               '--file-allocation=none', '--console-log-level=warn',
               '--summary-interval=5', '--allow-overwrite=true',
               '--auto-file-renaming=false', '--max-tries=5',
               '--retry-wait=3', '--timeout=30',
               '-d', os.path.dirname(path), '-o', os.path.basename(path), url]
    else:
        cmd = ['curl', '-L', '--fail', '--retry', '3', '--retry-delay', '2',
               '--connect-timeout', '20', '--max-time', '7200',
               '-o', path, url]
    lf = open(logf, 'w')
    proc = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL)
    t = {'id': tid, 'url': url, 'engine': engine,
         'filename': os.path.basename(path), 'path': path, 'log': logf,
         'proc': proc, 'status': 'running', 'started': time.time(),
         'ended': None, 'ret': None, 'err': ''}
    with LOCK:
        TASKS[tid] = t
        if len(TASKS) > MAX_TASKS:
            finished = sorted([k for k, v in TASKS.items() if v['status'] != 'running'],
                              key=lambda k: TASKS[k]['started'])
            for k in finished[:len(TASKS) - MAX_TASKS]:
                TASKS.pop(k, None)
    return t


def reap(t):
    """检查下载进程是否已退出，更新状态并写入历史"""
    if t['status'] == 'running':
        rc = t['proc'].poll()
        if rc is not None:
            t['ret'] = rc
            t['ended'] = time.time()
            try:
                with open(t['log'], 'r', errors='replace') as f:
                    tail = f.read()[-600:].strip()
            except Exception:
                tail = ''
            if rc == 0 and os.path.exists(t['path']):
                t['status'] = 'done'
            else:
                t['status'] = 'error'
                t['err'] = tail or ('exit code %s' % rc)
                try:
                    os.remove(t['path'] + '.aria2')
                except OSError:
                    pass
            append_history(t)
    return t


def list_dir(dirp):
    out = []
    try:
        for n in sorted(os.listdir(dirp)):
            if n.startswith('.'):
                continue
            p = os.path.join(dirp, n)
            if os.path.isdir(p):
                continue
            try:
                st = os.stat(p)
                out.append({'name': n, 'size': st.st_size, 'mtime': int(st.st_mtime)})
            except OSError:
                pass
    except OSError:
        pass
    return out


def do_trash(name):
    src = os.path.join(DL_DIR, safe_name(name))
    if not os.path.isfile(src):
        return False, '文件不存在'
    dst = unique_path(TRASH_DIR, os.path.basename(src))
    os.rename(src, dst)
    return True, os.path.basename(dst)


def do_delete(dirp, name):
    p = os.path.join(dirp, safe_name(name))
    if not os.path.isfile(p):
        return False, '文件不存在'
    os.remove(p)
    try:
        os.remove(p + '.aria2')
    except OSError:
        pass
    return True, ''


def gh_get(path, token):
    """容器侧访问 GitHub API（容器网络快，本地不用碰 github.com）"""
    req = urllib.request.Request(GH_API + path, headers={
        'User-Agent': 'dl-console/1.0',
        'Accept': 'application/vnd.github+json',
    })
    if token:
        req.add_header('Authorization', 'Bearer ' + token)
    try:
        with urllib.request.urlopen(req, timeout=25) as r:
            return r.status, json.loads(r.read().decode('utf-8'))
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode('utf-8'))
        except Exception:
            body = {}
        msg = body.get('message', '') if isinstance(body, dict) else ''
        return e.code, msg
    except Exception as e:
        return 0, str(e)


def _is_private_ip(ip):
    if ip.startswith('127.') or ip.startswith('10.') or ip.startswith('192.168.'):
        return True
    if ip.startswith('169.254.') or ip == '0.0.0.0':
        return True
    if ip.startswith('172.'):
        try:
            second = int(ip.split('.')[1])
            if 16 <= second <= 31:
                return True
        except ValueError:
            pass
    return False


""" ---------- WSS 多路复用隧道（v7-ab：与 API 同端口，HTTP handler 内升级） ---------- """

WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
MAX_HEAD = 65536


def _ws_accept(key):
    return base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode('ascii')


class TStream(object):
    """一条浏览器逻辑连接（复用共享 WSS）。首个数据即代理请求。"""

    def __init__(self, conn, sid):
        self.conn = conn
        self.sid = sid
        self.pending = bytearray()
        self.started = False
        self.alive = True
        self.up = None
        self.q = queue.Queue()
        self.last = time.time()   # v6.2: 最后活跃时间（空闲收割用）

    def feed(self, data):
        if not self.alive:
            return
        self.last = time.time()
        if self.started:
            self.q.put(bytes(data))
            return
        self.pending += data
        if b'\r\n\r\n' in self.pending[:MAX_HEAD]:
            self._begin()
        elif len(self.pending) > MAX_HEAD:
            self.conn._mux(self.sid, 0,
                           b'HTTP/1.1 431 Request Header Fields Too Large\r\n'
                           b'Content-Length: 0\r\nConnection: close\r\n\r\n')
            self._end()

    def _allowed(self, host, port):
        if not host or host.lower() == 'localhost' or host.endswith('.local'):
            return False
        if not (1 <= port <= 65535):
            return False
        try:
            ip = socket.gethostbyname(host)
        except OSError:
            return False
        return not _is_private_ip(ip)

    def _begin(self):
        head, _, rest = bytes(self.pending).partition(b'\r\n\r\n')
        lines = head.decode('latin-1').split('\r\n')
        parts = lines[0].split()
        if len(parts) < 3:
            self._reply_simple(400, 'Bad Request')
            return
        method, target = parts[0].upper(), parts[1]
        if method == 'CONNECT':
            host, port = target, 443
            if ':' in target:
                host, _, ps = target.rpartition(':')
                if ps.isdigit():
                    port = int(ps)
            if not self._allowed(host, port):
                self._reply_simple(403, 'Forbidden')
                return
            try:
                self.up = socket.create_connection((host, port), timeout=25)
            except OSError:
                self._reply_simple(502, 'Bad Gateway')
                return
            self.conn._mux(self.sid, 0, b'HTTP/1.1 200 Connection established\r\n\r\n')
        elif target.lower().startswith('http://'):
            u = urllib.parse.urlsplit(target)
            host = u.hostname or ''
            port = u.port or 80
            if not self._allowed(host, port):
                self._reply_simple(403, 'Forbidden')
                return
            hdrs = []
            has_host = False
            for ln in lines[1:]:
                low = ln.lower()
                if low.startswith('proxy-connection:') or low.startswith('proxy-authorization:') \
                        or low.startswith('connection:') or low.startswith('keep-alive:'):
                    continue
                if low.startswith('host:'):
                    has_host = True
                hdrs.append(ln)
            if not has_host:
                hdrs.insert(0, 'Host: %s' % u.netloc)
            path = urllib.parse.urlunsplit(('', '', u.path, u.query, u.fragment)) or '/'
            req = ('%s %s HTTP/1.1\r\n' % (method, path)).encode('latin-1') \
                  + ('\r\n'.join(hdrs) + '\r\n').encode('latin-1') \
                  + b'Connection: close\r\n\r\n'
            try:
                self.up = socket.create_connection((host, port), timeout=25)
            except OSError:
                self._reply_simple(502, 'Bad Gateway')
                return
            self.up.sendall(req)
        else:
            self._reply_simple(400, 'Bad Request')
            return
        self.started = True
        if rest:
            self.q.put(rest)
        threading.Thread(target=self._up_reader, daemon=True).start()
        threading.Thread(target=self._q_drain, daemon=True).start()

    def _reply_simple(self, code, text):
        self.conn._mux(self.sid, 0,
                       ('HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
                        % (code, text)).encode('latin-1'))
        self._end()

    def _up_reader(self):
        try:
            while self.alive:
                data = self.up.recv(65535)
                if not data:
                    break
                self.last = time.time()
                self.conn._mux(self.sid, 0, data)
                DATA_BYTES[0] += len(data)    # v6.4b: 真包计数
                if FILL_RATIO > 0:            # v6.4: 收少发多——重复真实块作填充，flag=3
                    fill = data[:int(len(data) * FILL_RATIO)]
                    if fill:
                        self.conn._mux(self.sid, 3, fill)
                        FILL_BYTES[0] += len(fill)
        except OSError:
            pass
        self._end()

    def _q_drain(self):
        while self.alive:
            try:
                item = self.q.get(timeout=1)
            except queue.Empty:
                continue
            try:
                self.up.sendall(item)
            except OSError:
                self._end()
                return

    def _end(self):
        if not self.alive:
            return
        self.alive = False
        try:
            self.conn.dead_sids.add(self.sid)
        except Exception:
            pass
        if self.up is not None:
            try:
                self.up.close()
            except OSError:
                pass
        self.conn._drop(self.sid)

    def _server_close(self):
        if not self.alive:
            return
        self.alive = False
        if self.up is not None:
            try:
                self.up.close()
            except OSError:
                pass


class TunnelConn(object):
    """一条 WSS 连接，承载最多 MAX_STREAMS 条浏览器逻辑流。

    v7-ab：ready=True 表示握手已由 HTTP handler 完成（101 已发出），
    run() 直接进入帧循环；ready=False 时自行完成握手（独立模式备用）。
    """

    def __init__(self, sock, ready=False):
        self.sock = sock
        self.ready = ready
        self.wlock = threading.Lock()
        self.slock = threading.Lock()
        self.streams = {}
        self.dead_sids = set()    # v6.3: 已关闭的 sid，拒绝重建（僵尸流防护）
        with TUNS_LOCK:
            TUNS.append(self)

    def run(self):
        if not self.ready and not self._handshake():
            self._close_all()
            return
        try:
            frag = None             # v6.3: 分片重组缓冲
            while True:
                fin, opcode, data = self._read_frame()
                if opcode == 8:
                    break
                if opcode == 9:
                    self._send_ws(10, data)
                    continue
                if opcode == 10:
                    continue
                if opcode == 2:
                    if fin:
                        self._mux_in(data)
                    else:
                        frag = bytearray(data)
                    continue
                if opcode == 0:
                    if frag is None:
                        continue
                    frag += data
                    if len(frag) > (1 << 21):
                        frag = None
                        continue
                    if fin:
                        self._mux_in(bytes(frag))
                        frag = None
                    continue
        except OSError:
            pass
        finally:
            self._close_all()

    def _handshake(self):
        data = b''
        while b'\r\n\r\n' not in data:
            if len(data) > 16384:
                return False
            chunk = self.sock.recv(4096)
            if not chunk:
                return False
            data += chunk
        head = data.decode('latin-1')
        headers = {}
        for ln in head.split('\r\n')[1:]:
            if ':' in ln:
                k, v = ln.split(':', 1)
                headers[k.strip().lower()] = v.strip()
        key = headers.get('sec-websocket-key')
        if 'websocket' not in headers.get('upgrade', '').lower() or not key:
            try:
                self.sock.sendall(b'HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n')
            except OSError:
                pass
            return False
        resp = ('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n'
                'Connection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n' % _ws_accept(key))
        self.sock.sendall(resp.encode('ascii'))
        return True

    def _recv_exact(self, n):
        data = b''
        while len(data) < n:
            chunk = self.sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError('ws eof')
            data += chunk
        return data

    def _read_frame(self):
        b0, b1 = self._recv_exact(2)
        opcode = b0 & 0x0f
        masked = (b1 & 0x80) != 0
        ln = b1 & 0x7f
        if ln == 126:
            ln = struct.unpack('>H', self._recv_exact(2))[0]
        elif ln == 127:
            ln = struct.unpack('>Q', self._recv_exact(8))[0]
            if ln > (1 << 21):
                raise ConnectionError('frame too large')
        mask = self._recv_exact(4) if masked else b''
        payload = self._recv_exact(ln) if ln else b''
        if masked and mask:
            payload = bytes(b ^ mask[i & 3] for i, b in enumerate(payload))
        return b0 & 0x80, opcode, payload

    def _send_ws(self, opcode, payload):
        ln = len(payload)
        if ln < 126:
            hdr = struct.pack('>BB', 0x80 | opcode, ln)
        elif ln < 65536:
            hdr = struct.pack('>BBH', 0x80 | opcode, 126, ln)
        else:
            hdr = struct.pack('>BBQ', 0x80 | opcode, 127, ln)
        with self.wlock:
            self.sock.sendall(hdr + payload)

    def _mux(self, sid, flag, payload):
        self._send_ws(2, struct.pack('>IBH', sid, flag, len(payload)) + payload)

    def _mux_in(self, data):
        if len(data) < 7:
            return
        sid, flag, ln = struct.unpack('>IBH', data[:7])
        if len(data) < 7 + ln:
            return
        payload = data[7:7 + ln]
        if flag == 2:
            with self.slock:
                st = self.streams.pop(sid, None)
            if st is not None:
                st._server_close()
            with self.slock:
                self.dead_sids.add(sid)
            return
        if flag == 3:
            return
        with self.slock:
            st = self.streams.get(sid)
            if st is None:
                if sid in self.dead_sids:
                    self._mux(sid, 2, b'')
                    return
                if len(self.streams) >= MAX_STREAMS:
                    self._mux(sid, 2, b'')
                    return
                st = TStream(self, sid)
                self.streams[sid] = st
                STREAM_COUNT[0] += 1
        st.feed(payload)

    def _drop(self, sid):
        with self.slock:
            st = self.streams.pop(sid, None)
        if st is not None:
            STREAM_COUNT[0] -= 1
        self._mux(sid, 2, b'')

    def _close_all(self):
        with self.slock:
            dead = list(self.streams.keys())
            streams = list(self.streams.values())
            self.streams.clear()
            self.dead_sids.update(dead)
        for st in streams:
            st._server_close()
        STREAM_COUNT[0] -= 0
        with TUNS_LOCK:
            if self in TUNS:
                TUNS.remove(self)
        try:
            self.sock.close()
        except OSError:
            pass


def janitor():
    """v6.2: 空闲流收割 + gc + 内存监控（防 256MB 击穿）"""
    while True:
        time.sleep(60)
        now = time.time()
        killed = 0
        with TUNS_LOCK:
            conns = list(TUNS)
        for conn in conns:
            with conn.slock:
                idle = [sid for sid, st in conn.streams.items()
                        if now - st.last > IDLE_STREAM_KILL]
            for sid in idle:
                with conn.slock:
                    st = conn.streams.get(sid)
                if st is not None and now - st.last > IDLE_STREAM_KILL:
                    st._end()
                    killed += 1
        gc.collect()
        try:
            with open('/sys/fs/cgroup/memory.current', 'r') as f:
                cur = int(f.read().strip())
            print('MEM %d MB threads=%d streams=%d idle_killed=%d data=%.1fMB fill=%.1fMB ratio=1:%.2f http_d=%.1fMB http_f=%.1fMB'
                  % (cur // 1048576, threading.active_count(), STREAM_COUNT[0], killed,
                     DATA_BYTES[0] / 1048576.0, FILL_BYTES[0] / 1048576.0,
                     (FILL_BYTES[0] / DATA_BYTES[0]) if DATA_BYTES[0] else 0,
                     HTTP_DATA_BYTES[0] / 1048576.0, HTTP_FILL_BYTES[0] / 1048576.0),
                  flush=True)
        except OSError:
            print('MEM ? threads=%d streams=%d idle_killed=%d data=%.1fMB fill=%.1fMB http_d=%.1fMB http_f=%.1fMB'
                  % (threading.active_count(), STREAM_COUNT[0], killed,
                     DATA_BYTES[0] / 1048576.0, FILL_BYTES[0] / 1048576.0,
                     HTTP_DATA_BYTES[0] / 1048576.0, HTTP_FILL_BYTES[0] / 1048576.0), flush=True)


class H(BaseHTTPRequestHandler):
    server_version = 'DLAPI/7.1-ab'

    def log_message(self, fmt, *args):
        pass

    def _cors(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Authorization, Content-Type, X-GH-Token')
        self.send_header('Access-Control-Max-Age', '86400')

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self._cors()
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authed(self):
        if check_auth(self.headers.get('Authorization')):
            return True
        self.send_response(401)
        self._cors()
        self.send_header('WWW-Authenticate', 'Basic realm="dlapi"')
        self.send_header('Content-Length', '0')
        self.end_headers()
        return False

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_GET(self):
        # v7-ab: WS 升级拦截（/tun/）——Basic 认证 + 101 握手后接管 socket
        if 'websocket' in (self.headers.get('Upgrade') or '').lower() \
                and self.path.split('?')[0].startswith('/tun'):
            self._tunnel()
            return
        if not self._authed():
            return
        p = self.path
        if p.startswith('/api/fetch'):
            self._api_fetch()
        elif p.startswith('/api/filler'):
            self._api_filler()
        elif p.startswith('/api/gh/search'):
            self._gh_search()
        elif p.startswith('/api/gh/releases'):
            self._gh_releases()
        elif p.startswith('/api/status'):
            self._status()
        elif p == '/' or p.startswith('/index'):
            self._home()
        else:
            self._send(404, {'ok': False, 'error': 'not found'})

    def _tunnel(self):
        """v7-ab: /tun/ WS 升级——请求头已被 HTTP handler 解析，直接用，不再重读 socket"""
        key = (self.headers.get('Sec-WebSocket-Key') or '').strip()
        if not key:
            self.send_response(400)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        if not check_auth(self.headers.get('Authorization')):
            self.send_response(401)
            self.send_header('WWW-Authenticate', 'Basic realm="dlapi"')
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        resp = ('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n'
                'Connection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n' % _ws_accept(key))
        try:
            self.wfile.write(resp.encode('ascii'))
            self.wfile.flush()
        except OSError:
            return
        self.close_connection = True
        try:
            TunnelConn(self.connection, ready=True).run()
        except OSError:
            pass

    def _home(self):
        body = json.dumps({'ok': True, 'service': 'abasthan-bridge v7.1-ab',
                           'port': LISTEN[1], 'fill_ratio': FILL_RATIO,
                           'web_dir': WEB_DIR, 'now': time.time()},
                          ensure_ascii=False).encode('utf-8')
        self.send_response(200)
        self._cors()
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _qs(self, key, default=''):
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        v = (qs.get(key) or [default])[0]
        return v.strip()

    def _api_fetch(self):
        """v6.5: HTTP 口服务端代取——真包走 /api/fetch，平台计入 HTTP 响应出站"""
        url = self._qs('url')
        if not re.match(r'^https?://', url) or len(url) > 2048:
            self._send(400, {'ok': False, 'error': 'URL 必须以 http(s):// 开头'})
            return
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'dlapi-fetch/1.0'})
            up = urllib.request.urlopen(req, timeout=120)
        except Exception as e:
            self._send(502, {'ok': False, 'error': str(e)[:200]})
            return
        self.send_response(getattr(up, 'status', None) or 200)
        self._cors()
        ct = up.headers.get('Content-Type')
        self.send_header('Content-Type', ct or 'application/octet-stream')
        cl = up.headers.get('Content-Length')
        if cl:
            self.send_header('Content-Length', cl)
        self.end_headers()
        try:
            while True:
                chunk = up.read(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
                HTTP_DATA_BYTES[0] += len(chunk)
                FILL_POOL.extend(chunk)
                if len(FILL_POOL) > FILL_POOL_MAX:
                    del FILL_POOL[:-FILL_POOL_MAX]
        except OSError:
            pass
        try:
            up.close()
        except Exception:
            pass

    def _api_filler(self):
        """v6.5: HTTP 口填充——从真实块池循环产出，不生成新数据，平台计入 HTTP 响应出站"""
        try:
            n = int(self._qs('bytes', '0') or 0)
        except ValueError:
            n = 0
        n = max(0, min(n, 104857600))   # 单次上限 100MB
        if n <= 0:
            self._send(400, {'ok': False, 'error': 'bytes 参数必须为正整数'})
            return
        self.send_response(200)
        self._cors()
        self.send_header('Content-Type', 'application/octet-stream')
        self.send_header('Content-Length', str(n))
        self.end_headers()
        pool = bytes(FILL_POOL) if FILL_POOL else b'\x00' * 65536   # 池空回退：零块（仍是重复内容）
        sent = 0
        try:
            while sent < n:
                take = min(65536, n - sent)
                start = sent % len(pool)
                chunk = pool[start:start + take]
                if len(chunk) < take:   # 环形回绕
                    chunk += pool[:take - len(chunk)]
                self.wfile.write(chunk)
                HTTP_FILL_BYTES[0] += take
                sent += take
        except OSError:
            pass

    def _gh_search(self):
        q = self._qs('q')
        page = re.sub(r'\D', '', self._qs('page', '1')) or '1'
        if not q or len(q) > 200:
            self._send(400, {'ok': False, 'error': '搜索词为空或过长'})
            return
        path = '/search/repositories?q=' + urllib.parse.quote(q, safe='') + \
               '&per_page=20&page=' + page
        code, data = gh_get(path, self.headers.get('X-GH-Token') or '')
        if code != 200:
            msg = data or ('HTTP %s' % code)
            if code in (403, 429):
                msg += '（匿名限速：搜索约 10 次/分钟；可在设置里填 GitHub Token 提升）'
            self._send(502, {'ok': False, 'error': 'GitHub API：' + msg})
            return
        items = []
        for it in data.get('items', []):
            items.append({'full_name': it.get('full_name', ''),
                          'description': it.get('description') or '',
                          'stars': it.get('stargazers_count', 0),
                          'updated': (it.get('updated_at') or '')[:10],
                          'url': it.get('html_url', '')})
        self._send(200, {'ok': True, 'total': data.get('total_count', len(items)),
                         'page': int(page), 'items': items})

    def _gh_releases(self):
        repo = self._qs('repo').strip().strip('/')
        if not RE_REPO.match(repo):
            self._send(400, {'ok': False, 'error': '仓库格式应为 owner/name'})
            return
        path = '/repos/%s/releases?per_page=15' % repo
        code, data = gh_get(path, self.headers.get('X-GH-Token') or '')
        if code == 404:
            self._send(404, {'ok': False, 'error': '仓库不存在，或没有任何 Release'})
            return
        if code != 200:
            msg = data or ('HTTP %s' % code)
            if code in (403, 429):
                msg += '（匿名限速：核心接口约 60 次/小时；可在设置里填 GitHub Token 提升）'
            self._send(502, {'ok': False, 'error': 'GitHub API：' + msg})
            return
        rels = []
        for r in data:
            assets = [{'name': a.get('name', ''), 'size': a.get('size', 0),
                       'url': a.get('browser_download_url', '')}
                      for a in r.get('assets', [])]
            rels.append({'tag': r.get('tag_name', ''),
                         'name': r.get('name') or r.get('tag_name', ''),
                         'published': (r.get('published_at') or '')[:10],
                         'assets': assets})
        self._send(200, {'ok': True, 'repo': repo, 'releases': rels})

    def _status(self):
        with LOCK:
            for t in list(TASKS.values()):
                reap(t)
            dead = [k for k, t in TASKS.items()
                    if t['status'] != 'running' and not os.path.exists(t['path'])]
            for k in dead:
                TASKS.pop(k, None)
            tasks = [self._view(t) for t in
                     sorted(TASKS.values(), key=lambda x: x['started'], reverse=True)]
            history = list(HISTORY)
        du = shutil.disk_usage(DL_DIR)
        self._send(200, {'ok': True, 'now': time.time(),
                         'disk': {'free_mb': round(du.free / 1048576),
                                  'total_mb': round(du.total / 1048576)},
                         'tasks': tasks,
                         'files': list_dir(DL_DIR),
                         'trash': list_dir(TRASH_DIR),
                         'history': history[:100]})

    def do_POST(self):
        if not self._authed():
            return
        try:
            n = int(self.headers.get('Content-Length') or 0)
            data = json.loads(self.rfile.read(n).decode('utf-8') or '{}')
        except Exception:
            self._send(400, {'ok': False, 'error': 'bad json'})
            return
        if self.path.startswith('/api/download'):
            self._do_download(data)
        elif self.path.startswith('/api/cancel'):
            self._do_cancel(data)
        elif self.path.startswith('/api/file-op'):
            self._do_fileop(data)
        else:
            self._send(404, {'ok': False, 'error': 'not found'})

    def _do_download(self, data):
        url = (data.get('url') or '').strip()
        engine = data.get('engine') or 'curl'
        if engine not in ('curl', 'aria2'):
            engine = 'curl'
        if not re.match(r'^https?://', url) or len(url) > 2048:
            self._send(400, {'ok': False, 'error': 'URL 必须以 http(s):// 开头'})
            return
        if not shutil.which(engine if engine == 'aria2' else 'curl'):
            self._send(400, {'ok': False, 'error': '容器内未安装 ' + engine})
            return
        with LOCK:
            running = sum(1 for t in TASKS.values() if t['status'] == 'running')
        if running >= MAX_RUNNING:
            self._send(429, {'ok': False, 'error': '同时下载任务已达上限（%d 个）' % MAX_RUNNING})
            return
        fn = safe_name(data.get('filename') or '') or filename_from_url(url)
        t = new_task(url, engine, fn)
        self._send(200, {'ok': True, 'task': self._view(t)})

    def _do_cancel(self, data):
        tid = data.get('id') or ''
        with LOCK:
            t = TASKS.get(tid)
        if not t:
            self._send(404, {'ok': False, 'error': '任务不存在'})
            return
        if t['status'] == 'running':
            try:
                t['proc'].terminate()
            except Exception:
                pass
            for _ in range(10):
                if t['proc'].poll() is not None:
                    break
                time.sleep(0.1)
            if t['proc'].poll() is None:
                try:
                    t['proc'].kill()
                except Exception:
                    pass
            reap(t)
            t['status'] = 'canceled'
            t['ended'] = time.time()
            append_history(t)
        self._send(200, {'ok': True, 'task': self._view(t)})

    def _do_fileop(self, data):
        action = data.get('action') or ''
        name = data.get('name') or ''
        if action == 'trash':
            ok, msg = do_trash(name)
        elif action == 'delete':
            ok, msg = do_delete(DL_DIR, name)
        elif action == 'trash-delete':
            ok, msg = do_delete(TRASH_DIR, name)
        elif action == 'trash-clear':
            n = 0
            try:
                for fn in os.listdir(TRASH_DIR):
                    p = os.path.join(TRASH_DIR, fn)
                    if os.path.isfile(p):
                        os.remove(p)
                        n += 1
            except OSError as e:
                self._send(500, {'ok': False, 'error': str(e)})
                return
            ok, msg = True, '已清空 %d 个文件' % n
        else:
            self._send(400, {'ok': False, 'error': '未知操作'})
            return
        if ok:
            self._send(200, {'ok': True, 'result': msg})
        else:
            self._send(400, {'ok': False, 'error': msg})

    def _view(self, t):
        size = 0
        try:
            size = os.path.getsize(t['path'])
        except OSError:
            pass
        return {'id': t['id'], 'url': t['url'], 'engine': t['engine'],
                'filename': t['filename'], 'status': t['status'],
                'size': size, 'started': t['started'], 'ended': t['ended'],
                'ret': t['ret'], 'err': t['err']}


class API(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def _listen_secondary():
    """v7.1: 平台网关实锤路由 5173，补第二个监听口（双口同一 handler）"""
    if LISTEN[1] == 5173:
        return
    time.sleep(0.5)  # 主口先起
    try:
        srv = API(('0.0.0.0', 5173), H)
        print('SECONDARY listening on 0.0.0.0:5173 (gateway route fix v7.1)', flush=True)
        srv.serve_forever()
    except OSError as e:
        print('SECONDARY 5173 bind failed: %s' % e, flush=True)


if __name__ == '__main__':
    load_history()
    threading.Thread(target=janitor, daemon=True).start()
    threading.Thread(target=_listen_secondary, daemon=True).start()
    print('DLAPI  v7.1-ab listening on %s:%s + secondary :5173 (single-port merge: /api/ + /tun/ mux + fetch/filler; fill_ratio=%s; web_dir=%s)'
          % (LISTEN[0], LISTEN[1], FILL_RATIO, WEB_DIR), flush=True)
    print('TUNNEL merged into main port: wss://<host>[:port]/tun/ (Basic dav:***, stacks=512K, idle-kill=15min, frag-reassembly=v6.3)', flush=True)
    API(LISTEN, H).serve_forever()
