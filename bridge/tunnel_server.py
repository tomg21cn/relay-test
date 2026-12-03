#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""浜戞ˉ闅ч亾鏈嶅姟绔?v1.2.0-gh锛圙itHub Codespaces 鐗堬級
v1.0.1: 涓荤嚎绋嬮樆濉炰慨澶嶏紙鍘熺増璇斁 daemon 绾跨▼瀵艰嚧杩涚▼绉掗€€锛?v1.1.0: 鏂板
  - HTTP 鍙?7922: GET /hb/ 蹇冭烦鍐欏叆锛坣ginx /hb/ 鍙嶄唬锛屽鎴风 15s 涓€娆★級
  - HTTP 鍙?7922: GET /quota/ 棰濆害鏌ヨ锛堝鍣ㄥ唴 GITHUB_TOKEN 璋?api.github.com/user/usage锛?  - watchdog: 60s 鏃犲績璺?鈫?GITHUB_TOKEN 璋?stop API 鍋滄満鑷瘉
v1.2.0: 鍥哄寲鐗堬紙鍏ヤ粨搴擄紝devcontainer 鑷姩鎷夎捣锛?  - BRIDGE_DIR 鏀逛负鐜鍙橀噺鍙厤锛堥粯璁?/workspaces/relay-test/bridge锛?  - 鍒犲惎鍔ㄥ嵆鍐?last_beat锛堝師鍧?14锛氭湇鍔′竴璧?watchdog 灏卞€掕鏃惰嚜鏉€锛?  - watchdog 棣栧績璺冲墠涓嶆瑁咃紱棣栧績璺冲悗瀹介檺 600s 鏃犲績璺虫墠鍋滄満
鍗忚锛歮ux 甯?[4B 娴両D BE][1B flag(0=DATA,2=CLOSE)][2B len BE][payload]
"""
import base64, gc, hashlib, json, os, queue, socket, socketserver, struct, threading, time, urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BRIDGE_DIR = os.environ.get('BRIDGE_DIR', '/workspaces/relay-test/bridge')
BEAT_FILE = os.path.join(BRIDGE_DIR, 'last_beat')
os.makedirs(os.path.join(BRIDGE_DIR, 'logs'), exist_ok=True)

TUN_PORT = 7921
HTTP_PORT = 7922
MAX_STREAMS = 32
IDLE_STREAM_KILL = 900
WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
MAX_HEAD = 65536
USER = 'dav'
CENT_PER_CORE_HOUR = 1.8   # GitHub 瀹氫环锛? core-hour = $0.018锛?鏍告満 $0.036/h锛?BEAT_TIMEOUT = 300        # 蹇冭烦瓒呮椂锛堢锛夆啋 棣栧績璺虫瑁呭悗瀹介檺 300s锛坴1.2.1锛?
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

def _ws_accept(key):
    return base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode('ascii')

def _is_private_ip(ip):
    if ip.startswith(('127.', '10.', '192.168.')):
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

TUNS = []
TUNS_LOCK = threading.Lock()
STREAM_COUNT = [0]
threading.stack_size(512 * 1024)

class TStream(object):
    def __init__(self, conn, sid):
        self.conn = conn
        self.sid = sid
        self.pending = bytearray()
        self.started = False
        self.alive = True
        self.up = None
        self.q = queue.Queue()
        self.last = time.time()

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
                if low.startswith(('proxy-connection:', 'proxy-authorization:', 'connection:', 'keep-alive:')):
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
    def __init__(self, sock):
        self.sock = sock
        self.wlock = threading.Lock()
        self.slock = threading.Lock()
        self.streams = {}
        self.dead_sids = set()
        with TUNS_LOCK:
            TUNS.append(self)

    def run(self):
        if not self._handshake():
            self._close_all()
            return
        try:
            frag = None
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
        auth = headers.get('authorization', '')
        if not check_auth(auth):
            try:
                self.sock.sendall(b'HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm="tunnel"\r\nContent-Length: 0\r\n\r\n')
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
        with TUNS_LOCK:
            if self in TUNS:
                TUNS.remove(self)
        try:
            self.sock.close()
        except OSError:
            pass


class TunnelHandler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            TunnelConn(self.request).run()
        except OSError:
            pass


class TunnelServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = True


def _stop_codespace():
    """watchdog: 璋?GitHub stop API 鍋滄満锛圙ITHUB_TOKEN 瀹瑰櫒鍐呰嚜甯︼級"""
    name = os.environ.get('CODESPACE_NAME', '')
    token = os.environ.get('GITHUB_TOKEN', '')
    if not name or not token:
        print('[watchdog] CODESPACE_NAME/GITHUB_TOKEN 缂哄け锛屾棤娉曞仠', flush=True)
        return False
    req = urllib.request.Request(
        'https://api.github.com/user/codespaces/' + name + '/stop',
        method='POST', data=b'{}',
        headers={'Authorization': 'Bearer ' + token,
                 'Accept': 'application/vnd.github+json',
                 'User-Agent': 'bridge-watchdog/1.0'})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            print('[watchdog] stop API -> %s' % r.status, flush=True)
            return True
    except urllib.error.HTTPError as e:
        print('[watchdog] stop API HTTP %s: %s' % (e.code, e.read()[:200]), flush=True)
        return False
    except Exception as e:
        print('[watchdog] stop API failed: %s' % e, flush=True)
        return False


def watchdog():
    """v1.2.0: 棣栧績璺冲墠涓嶆瑁咃紙鏈嶅姟鍒氳捣瀹㈡埛绔繕娌¤繛锛屼笉鑷潃锛夛紱
    棣栧績璺冲悗 600s 鏃犲績璺?鈫?stop API 鍋滄満鑷瘉"""
    armed = False
    while True:
        time.sleep(30)
        if not armed:
            if os.path.exists(BEAT_FILE):
                armed = True
                print('[watchdog] 宸叉瑁咃紙鏀跺埌棣栦釜蹇冭烦锛?, flush=True)
            continue
        try:
            last = float(open(BEAT_FILE).read().strip())
        except Exception:
            last = 0
        idle = time.time() - last
        if idle > BEAT_TIMEOUT:
            print('[watchdog] 蹇冭烦涓柇 %.0fs锛堣秴 %ds锛夆啋 鍋滄満' % (idle, BEAT_TIMEOUT), flush=True)
            if _stop_codespace():
                time.sleep(3)
                os._exit(0)
            else:
                print('[watchdog] 鍋滄満澶辫触锛?0s 鍚庨噸璇?, flush=True)
                time.sleep(30)


def janitor():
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
        print('MEM threads=%d streams=%d idle_killed=%d' % (
            threading.active_count(), STREAM_COUNT[0], killed), flush=True)


def _gh_usage():
    """璋?api.github.com/user/usage 鍙?codespaces 棰濆害锛堢編鍒嗭級鈥斺€斿畼鏂?2026-12 瀹炴祴 404锛?    淇濈暀浠ｇ爜澶囨煡锛氳嫢 GitHub 鏈潵寮€鏀炬绔偣鑷姩鐢熸晥銆?""
    token = os.environ.get('GITHUB_TOKEN', '')
    req = urllib.request.Request('https://api.github.com/user/usage',
                                 headers={'Authorization': 'Bearer ' + token,
                                          'Accept': 'application/vnd.github+json',
                                          'User-Agent': 'bridge-quota/1.0'})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            data = r.read().decode('utf-8')
        u = json.loads(data)
        cs = u.get('codespaces', {})
        return {'total_cents': cs.get('total_spend_in_cents', 0),
                'included_cents': cs.get('included_spend_in_cents', 0),
                'raw_ok': True}
    except Exception as e:
        return {'raw_ok': False, 'error': str(e)[:120]}


class HTTPHandler(BaseHTTPRequestHandler):
    server_version = 'BridgeHTTP/1.1'
    protocol_version = 'HTTP/1.1'

    def log_message(self, fmt, *args):
        pass

    def _authed(self):
        if check_auth(self.headers.get('Authorization')):
            return True
        self.send_response(401)
        self.send_header('WWW-Authenticate', 'Basic realm="bridge"')
        self.send_header('Content-Length', '0')
        self.end_headers()
        return False

    def do_GET(self):
        if not self._authed():
            return
        if self.path.startswith('/hb/'):
            try:
                open(BEAT_FILE, 'w').write(str(time.time()))
            except OSError:
                pass
            self.send_response(204)
            self.send_header('Content-Length', '0')
            self.end_headers()
        elif self.path.startswith('/quota/'):
            q = _gh_usage()
            if q.get('raw_ok'):
                total_h = q['total_cents'] / CENT_PER_CORE_HOUR
                incl_h = q['included_cents'] / CENT_PER_CORE_HOUR
                remain_h = max(0.0, incl_h - total_h)
                body = json.dumps({'ok': True,
                                   'total_core_hours': round(total_h, 2),
                                   'included_core_hours': round(incl_h, 2),
                                   'remaining_core_hours': round(remain_h, 2),
                                   'remaining_hours_2core': round(remain_h / 2, 1)},
                                  ensure_ascii=False).encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'application/json; charset=utf-8')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                body = json.dumps({'ok': False, 'error': q.get('error', 'unknown')},
                                  ensure_ascii=False).encode('utf-8')
                self.send_response(502)
                self.send_header('Content-Type', 'application/json; charset=utf-8')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
        else:
            self.send_response(404)
            self.send_header('Content-Length', '0')
            self.end_headers()


if __name__ == '__main__':
    threading.Thread(target=janitor, daemon=True).start()
    threading.Thread(target=watchdog, daemon=True).start()
    tun_srv = TunnelServer(('0.0.0.0', TUN_PORT), TunnelHandler)
    http_srv = ThreadingHTTPServer(('0.0.0.0', HTTP_PORT), HTTPHandler)
    threading.Thread(target=tun_srv.serve_forever, daemon=True).start()
    threading.Thread(target=http_srv.serve_forever, daemon=True).start()
    print('TUNNEL v1.2.0-gh 闅ч亾 :%d + HTTP :%d锛?hb/ 蹇冭烦 / /quota/ 棰濆害锛寃atchdog 棣栧績璺虫瑁?%ds锛? % (
        TUN_PORT, HTTP_PORT, BEAT_TIMEOUT), flush=True)
    # 涓荤嚎绋嬮樆濉烇細闅ч亾甯搁┗锛坴1.0.1 淇鐐癸級
    import signal
    def _term(sig, frame):
        print('TUNNEL 鏀跺埌閫€鍑轰俊鍙?, flush=True)
        os._exit(0)
    signal.signal(signal.SIGTERM, _term)
    signal.signal(signal.SIGINT, _term)
    while True:
        time.sleep(3600)
