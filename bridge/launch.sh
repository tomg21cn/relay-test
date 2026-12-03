#!/bin/bash
# GH缃戞ˉ瀹瑰櫒鍚姩鑴氭湰 v1.6锛坉evcontainer postStartCommand 璋冪敤锛?# 鏈嶅姟鑷惎锛歴upervisor 璧?tunnel_server + nginx锛屾浜嗚嚜鍔ㄩ噸鍚?# 绔彛鍙鎬ц嚜鎰堝湪 wake.ps1锛堢敤鎴蜂晶 gh.exe锛宼oken 涓嶈繘浠撳簱锛?cd /workspaces/relay-test/bridge || exit 1
BR=/workspaces/relay-test/bridge
mkdir -p $BR/logs

if ! pgrep -f bridge_supervisor.sh >/dev/null 2>&1; then
  cat > $BR/bridge_supervisor.sh <<'SUP_EOF'
#!/bin/bash
BR=/workspaces/relay-test/bridge
start_tunnel() {
  pkill -f tunnel_server.py 2>/dev/null
  for i in 1 2 3 4 5 6 7 8; do
    ss -tln 2>/dev/null | grep -q ':7921 ' || break
    sleep 1
  done
  nohup python3 -u $BR/tunnel_server.py </dev/null >> $BR/logs/tunnel.log 2>&1 &
  disown
}
start_nginx() {
  sudo nginx -c $BR/nginx.conf -s stop 2>/dev/null
  sleep 1
  sudo nginx -c $BR/nginx.conf
}
start_tunnel
start_nginx
sleep 3
while true; do
  if ! pgrep -f tunnel_server.py >/dev/null 2>&1; then
    echo "[sup] tunnel down -> restart" >> $BR/logs/supervisor.log
    start_tunnel
  fi
  if ! pgrep -x nginx >/dev/null 2>&1; then
    echo "[sup] nginx down -> restart" >> $BR/logs/supervisor.log
    start_nginx
  fi
  sleep 30
done
SUP_EOF
  chmod +x $BR/bridge_supervisor.sh
  setsid nohup bash $BR/bridge_supervisor.sh </dev/null >> $BR/logs/supervisor.log 2>&1 &
  disown
fi
echo launched
