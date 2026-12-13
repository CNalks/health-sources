#!/usr/bin/env bash
# 在服务器上以 root 运行：代码已放在 /opt/health-sources（root 所有；gh-dispatch 等脚本从这里执行）。
# 建用户、venv、数据目录和 systemd 单元；不碰 nginx、网站或其他服务。重复运行是安全的（只覆盖本仓库的单元文件）。
# 告警 / 服务器侧触发的令牌另放（见 deploy/ALERTS.md）：没有令牌时相关 timer 不启用，其余照常。
set -euo pipefail
APP=/opt/health-sources
DATA=/var/lib/health-sources
UNITS=/etc/systemd/system

id health-sources >/dev/null 2>&1 || useradd --system --no-create-home --home-dir "$DATA" --shell /usr/sbin/nologin health-sources
install -d -o health-sources -g health-sources -m 0755 "$DATA"
install -d -m 0755 /etc/health-sources

if [ ! -x "$APP/.venv/bin/python" ]; then
  python3 -m venv "$APP/.venv"
fi
"$APP/.venv/bin/pip" install --quiet --disable-pip-version-check -r "$APP/requirements.txt"

# 服务器侧脚本（DECISIONS.md D4）：仓库里也带可执行位，这里再保证一次
chmod 0755 "$APP/deploy/gh-dispatch" "$APP/deploy/notify/hs-notify" "$APP/deploy/inbox-trigger"

# 采集、收件箱到达即入库、告警、服务器 → Actions 派发；推送 / 对账模板也一并刷新（是否启用由订阅方配置决定）
for u in health-sources.service health-sources.timer \
         health-sources-inbox.path health-sources-inbox.service \
         gh-dispatch@.service fetch-blocked-dispatch.timer hs-alert@.service \
         hs-push@.service hs-push@.timer hs-reconcile@.service hs-reconcile@.timer; do
  install -m 0644 "$APP/deploy/$u" "$UNITS/$u"
done

# 可选 drop-in：订阅方 cdc 已配置时，采集成功后立即推送
if [ -f /etc/health-sources/subscribers/cdc.toml ]; then
  install -D -m 0644 "$APP/deploy/health-sources.service.d/push-cdc.conf" "$UNITS/health-sources.service.d/push-cdc.conf"
fi
# 可选 drop-in：同机装了 GHS 的事件刷新单元时，采集成功后立即刷新 GHS 事件页
if [ -f "$UNITS/ghs-events-refresh.service" ] || [ -f /lib/systemd/system/ghs-events-refresh.service ]; then
  install -D -m 0644 "$APP/deploy/health-sources.service.d/ghs-events.conf" "$UNITS/health-sources.service.d/ghs-events.conf"
fi
# 受限 SSH 接收脚本（新增只读目标 hs-status）：已装过才更新，首次安装见 deploy/intake/README.md
if [ -f /usr/local/bin/hs-intake ]; then
  install -m 0755 "$APP/deploy/intake/hs-intake" /usr/local/bin/hs-intake
fi

systemctl daemon-reload
systemctl enable --now health-sources.timer
systemctl enable --now health-sources-inbox.path
if [ -s /etc/health-sources/github-dispatch.token ]; then
  systemctl enable --now fetch-blocked-dispatch.timer
else
  echo "NOTE: /etc/health-sources/github-dispatch.token missing: alerts (hs-alert@) and the 09:50 fetch-blocked dispatch stay inactive (deploy/ALERTS.md)"
fi
if [ -f /etc/health-sources/subscribers/cdc.toml ]; then
  systemctl enable --now hs-push@cdc.timer hs-reconcile@cdc.timer
fi
systemctl list-timers 'health-sources*' 'fetch-blocked-dispatch*' 'hs-push@*' 'hs-reconcile@*' --no-pager || true
