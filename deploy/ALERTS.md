# 告警、重试与服务器侧触发（2026-12 审查后新增，命名以 audit/DECISIONS.md D4 为准）

背景（`audit/runtime-evidence.md`）：

- GitHub Actions 的 `schedule` 实测中位延迟 8.5–9 小时，最大近 24 小时，个别日子不跑。
  `fetch-blocked.yml`（设计 10:30）几乎总晚于 11:00 的日常采集，PAHO / TW CDC 实际晚一天进 hs；
- 12-04、12-05 服务器侧两天没有成功采集，没有任何告警，只在 12-05 14:42 UTC 被 `ghs-site.yml` 的 2 天阈值顺带发现；
- `ghs-site.yml` 的 SSH 没有重试，一次连接超时就整次失败。

## 组成

| 部件 | 作用 |
|---|---|
| `deploy/gh-dispatch` | `gh-dispatch <workflow-file> [key=value ...]`：`POST /repos/CNalks/health-sources/actions/workflows/<file>/dispatches`。令牌读 `/etc/health-sources/github-dispatch.token`（经 systemd `LoadCredential`），失败重试 3 次，同一工作流 10 分钟内去抖（`hs-alert.yml` 按单元区分），不打印令牌 |
| `deploy/gh-dispatch@.service` | `%i` = 工作流文件名，例如 `gh-dispatch@fetch-blocked.yml.service`、`gh-dispatch@ghs-site.yml.service`（带输入 `reason=server`） |
| `deploy/fetch-blocked-dispatch.timer` | 每天 09:50（Asia/Shanghai）启动 `gh-dispatch@fetch-blocked.yml.service`，给 Actions 留 70 分钟在 11:00 前送达收件箱；工作流里的 cron 只作兜底 |
| `deploy/health-sources-inbox.path` + `health-sources-inbox.service` + `deploy/inbox-trigger` | 收件箱文件被 hs-intake 原子替换后：合并 2 分钟内的多次投递 → 11:00 前 15 分钟内不另起 → 等正在跑的采集结束 → 若最近一次运行已晚于投递则跳过 → 否则启动一次 `health-sources.service`（成功后照常推送、刷新 GHS） |
| `deploy/hs-alert@.service` + `deploy/notify/hs-notify` | 各单元 `OnFailure=hs-alert@%n.service` → `gh-dispatch hs-alert.yml unit=… result=… exit_code=… exit_status=…` → `.github/workflows/hs-alert.yml` 用 `GITHUB_TOKEN` 在 `ops-alert` issue 上追加记录并让运行失败 → GitHub 给仓库所有者发邮件 |
| `deploy/health-sources.service.d/ghs-events.conf` | 采集成功后立即刷新 GHS 事件页（`ghs-events-refresh.service`，GHS 仓库提供；install.sh 只在该单元存在时安装） |
| GHS 仓库 `ops/aliyun/ghs-{events,pipeline}-refresh.service.d/dispatch-site.conf` | GHS 数据刷新成功后派发 `ghs-site.yml`：二选一——`OnSuccess=gh-dispatch@ghs-site.yml.service`（推荐，令牌经本仓库的单元读取），或 `ExecStartPost=/opt/health-sources/deploy/gh-dispatch ghs-site.yml reason=ghs-refresh`（此时该 GHS 单元自己要加 `LoadCredential=github-dispatch.token:/etc/health-sources/github-dispatch.token`） |
| `.github/workflows/hs-watchdog.yml` | 外部死人开关，每 3 小时：经 `hs-intake hs-status` 读 hs 的 `status.json`、经 HTTPS 读 GHS 的 `freshness.json`；连不上，或任一 `generated_at` 超过 30 小时 → 运行失败 + `ops-alert` issue。服务器整机宕机时服务器自己发不出告警，靠它兜底（cron 自身也会延迟，只是兜底） |

`health-sources.service` 的 ExecStart 包了 `flock /var/lib/health-sources/.run.lock`；手工跑 `backfill` / `enrich` 时也请用
`sudo -u health-sources flock /var/lib/health-sources/.run.lock /opt/health-sources/.venv/bin/python -m health_sources …`，避免两个写进程并发。

## 安装（root，一次性）

```bash
# 1. fine-grained PAT：Repository access 只选 CNalks/health-sources；Permissions 只给 Actions: Read and write
#    （workflow_dispatch 的最低要求；不能推代码、不能改 issue —— issue 由 Actions 里的 GITHUB_TOKEN 开）
install -d -m 0755 /etc/health-sources
( umask 077; read -rsp 'token: ' t; printf '%s\n' "$t" > /etc/health-sources/github-dispatch.token ); echo
chown root:root /etc/health-sources/github-dispatch.token; chmod 0600 /etc/health-sources/github-dispatch.token
# 2. 单元与脚本（install.sh 会刷新所有单元、启用 health-sources.timer / health-sources-inbox.path，
#    有令牌时启用 fetch-blocked-dispatch.timer）
bash /opt/health-sources/deploy/install.sh
# 3. 验证
systemctl start hs-alert@manual-test.service              # Actions 里应出现一次 hs-alert 运行和 ops-alert issue
systemctl start gh-dispatch@fetch-blocked.yml.service     # Actions 里应出现一次 workflow_dispatch 的 fetch-blocked
journalctl -u gh-dispatch@fetch-blocked.yml -n 20 --no-pager
systemctl list-timers fetch-blocked-dispatch.timer health-sources.timer --no-pager
systemd-analyze verify /etc/systemd/system/health-sources-inbox.path /etc/systemd/system/gh-dispatch@.service
```

撤销：`systemctl disable --now fetch-blocked-dispatch.timer health-sources-inbox.path`，删令牌文件，GitHub 上撤销 PAT。
令牌轮换：覆盖 `/etc/health-sources/github-dispatch.token` 即可（每次启动单元时重新读取）。
