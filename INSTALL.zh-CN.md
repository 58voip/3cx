# 3CX SBC 思科话机同步安装手册

适用范围为已上线的 Debian 12 amd64 版 3CX SBC。此包为 0.1.1 试点版，适配 Cisco CP‑3905、CP‑7821、CP‑8811 的企业 SIP 固件。建议先登记一台空闲话机。安装在现有 SBC 主机，原 3CX 隧道、配对以及其他品牌的话机继续使用现有设置。

## 1. 检查部署条件

- 在 3CX 中确认该 SBC 在线。确认 SBC 的固定 IPv4、网卡和语音网段，话机能够直接访问该 IPv4。
- 管理需要一位已有的 Debian 普通用户，能够用密码通过本机 Cockpit/PAM 登录。管理默认只监听回环地址，使用 SSH 转发。现场需要通过内网 IP 打开管理页时，可明确指定管理来源网段。
- 选择有 XAPI 权限的 3CX V20 PBX。当前版本要求可验证的公网 HTTPS PBX 域名，可使用 443 或 5001，分流 DNS 将域名解析至私有地址的环境需要另行适配。[3CX XAPI 配置](https://www.3cx.com/docs/configuration-rest-api/)
- 选用启用了 Web 诊断的 Cisco 测试话机。首次配置前，需通过诊断页核对真实型号、MAC 与空闲状态。若话机 Web 诊断已关闭，请先使用该型号当前管理方式开启。已有配置的话机先保存现用 SEP 与 DHCP 设置。
- 确认 UDP 69、5064、5066 与 TCP 8080、管理端口可用。现有 DHCP/VLAN 继续由路由器提供。TFTP 配置包含 SIP 凭据，应只允许可信语音网段访问。已有 TFTP 的 SBC 请先安排迁移，安装器会检测占用并退出。

设备信息可用以下命令核对。

~~~sh
dpkg --print-architecture
cat /etc/os-release
ip -br -4 address
systemctl is-active 3cxsbc.service
sudo ss -lntu
~~~

## 2. 安装适配服务

1. 下载并解压发布包。下面用文档示例地址展示参数，替换为现场值。
2. 安装所需 Debian 组件。

~~~sh
sudo apt-get update
sudo apt-get install python3 iproute2 ca-certificates dnsmasq-base cockpit-ws cockpit-bridge
~~~

3. 复制示例话机清单，删除暂不安装的行，将保留的 MAC 改成实际话机 MAC。用大写、12 位十六进制、不带分隔符。CP‑7821 和 CP‑8811 可设置 enhanced 启用 DND 和定时按键同步。directory 是公司通讯录开关，需同时开启 enhanced。CP‑8811 的 lineMode 可为 enhanced，CP‑3905 仅基本线路。首次安装以这份登记表为准。

~~~sh
cp phones.example.json phones.json
nano phones.json
~~~

4. 先执行只读预检，再执行安装。

~~~sh
sudo python3 install.py --interface ens18 --address 192.0.2.10 --cidr 192.0.2.0/24 --admin operator --phones phones.json --check
sudo python3 install.py --interface ens18 --address 192.0.2.10 --cidr 192.0.2.0/24 --admin operator --phones phones.json
~~~

如果需要从管理网段通过 HTTP IP 登录，在两条命令都追加 `--management-cidr 198.51.100.0/24` 并替换为实际管理网段。现场防火墙应限制相同的来源范围。默认使用以下 SSH 本地端口转发，再打开 `http://127.0.0.1:8081/`。

~~~sh
ssh -L 8081:127.0.0.1:8081 operator@192.0.2.10
~~~

## 3. 配置 3CX 与话机

1. 在 3CX 管理控制台导入 `templates/` 内要用的话机模板。使用模板原始文件名。确认该模板可用于 SBC。创建有 Configuration API 权限的服务主体，按需要授予所在部门与角色权限。
2. 登录本地管理页。在「3CX 配置」填入 PBX 的 HTTPS 域名、Client ID 与 API Key。保存，然后测试连接并同步分机。
3. 在现有 DHCP 配置里为 Cisco 试点话机提供 Option 66，类型为字符串，值为 SBC 的实际 IPv4 地址。多品牌网络优先使用专用测试 VLAN、独立 DHCP 范围或 DHCP 已有的厂商分类功能，保留 Yealink 等原有配置流程。
4. 将话机接入网络，确认 TFTP Server 1 为 SBC IPv4。在 3CX 的「即插即用话机」核对真实 MAC、型号和 SBC 路径，再分配目标分机。若当前 3CX 版本未在原生列表显示，在管理页看到已验证话机后，可使用「保存并应用」选择分机，或在 3CX 用户的话机页面手工关联同名模板和 MAC 后同步。
5. 配置任务约每分钟扫描一次。若 3CX 已分配而没有立即下载，可在管理页检查对应 MAC 的状态，按需要让空闲话机重新取配置。话机在线后，再配置 3CX 分机按键。启用增强适配的话机约每两分钟同步键位，空闲时应用变更。

## 4. 验收与排错

~~~sh
systemctl is-active 3cxsbc kickpi-tftp kickpi-manager-web kickpi-cisco3905 kickpi-cisco-directory
systemctl list-timers 'kickpi-*' --all
sudo journalctl -u kickpi-tftp -u kickpi-pnp-publish -u kickpi-cloud-keys --since '-10 minutes' --no-pager
~~~

- **发现**。TFTP 日志应出现该 MAC 的 SEP 请求。若没有，检查 Option 66、话机手动覆盖、VLAN 和 UDP 69。
- **分配**。只有同 MAC、同型号模板、同 SBC、地址吻合的云端分配才会自动下发。若显示型号未知，先核对电话 Web 状态与设备标签。
- **下载与注册**。查看 TFTP 日志发送成功和 3CX 话机注册状态。分别测试呼入、呼出、双向声音和挂机；在 CP‑7821／CP‑8811 上再核对已启用的 BLF、DND 和目录。
- **灯态**。先看 BLF 是否已写入正确键位，再用真实通话测试灯色及挂机恢复。键位轮询与通话时的灯态通知各自运行。
- **管理登录**。确认本机 `cockpit.socket` 正常，登陆名与安装参数一致。用 SSH 转发时，浏览器地址应为 `127.0.0.1`。

## 5. 可选启用 CP‑8811 盲转试点

0.1.1 包含 x86 现场验证的单机适配，默认关闭。先确认 CP‑8811 已在 phones.json 登记且 enhanced 为 true，已在 3CX 注册，用实体话机完成一次普通外拨。启用程序会重启本地 Cisco 兼容服务，请选无活动通话的维护窗口。

将示例 MAC、话机分机和目标分机替换为现场值，使用两个不同的内部分机号。

~~~sh
sudo python3 configure-transfer.py enable --mac 020000000002 --extension 300 --destination 301
~~~

在 CP‑8811 上发起呼叫并请对方接听，按 Transfer，拨目标分机并按 Dial。目标仍在响铃时，再按一次 Transfer。确认目标重新响铃，接听后原通话双方保持双向语音，CP‑8811 退出通话。重复一次咨询转接和 BLF 基本验证。

试点限定一台 CP‑8811、由该话机发起的对话及一个指定内部分机目标。目标接听前转接方主动挂机、来电方向和其他目标仍待验收。

已安装公开 0.1.0 且桥接程序保持原版的站点，可直接用 0.1.1 解压目录里的同一条命令更新本地桥接并启用试点。程序保留原文件并核对服务状态。已有私有改造的桥接服务需先验证兼容。停用试点时，在无活动通话的窗口运行以下命令。既有基础呼叫和 BLF 配置继续运行。

~~~sh
sudo python3 configure-transfer.py disable
~~~

## 6. 停用与回退

在维护窗口先停止自动任务，再恢复原 DHCP 引导和试点话机配置。让试点话机在原路由完成重新注册和通话后，再关闭本应用的 TFTP、管理与 SIP 兼容服务。仍指向本应用兼容端口的话机需要先恢复原配置。

~~~sh
sudo systemctl disable --now kickpi-pnp-publish.timer kickpi-cloud-keys.timer kickpi-cisco-directory-sync.timer
sudo systemctl stop kickpi-pnp-publish.service kickpi-cloud-keys.service kickpi-cisco-directory-sync.service
# 恢复原话机配置和 DHCP，核对原线路已恢复后再执行
sudo systemctl disable --now kickpi-manager-web.service kickpi-tftp.service kickpi-cisco3905.service kickpi-cisco-directory.service
~~~

3CX SBC 的现有配对和 `3cxsbc.service` 继续运行。站点目录、电话配置及回退备份应由管理员按本地策略保管。此次试点安装器提供首次安装和预检。现有公开 0.1.0 可按第 5 节单独更新桥接。

## 验证范围

当前公开包使用经现场验证的适配组件，并将站点参数改为可配置。安装器、模板、服务入口和盲转信令经隔离检查。盲转也已在 CP‑8811 实机 x86 环境验证。客户站点应按本手册完成端到端试点，尤其是原生 PnP、语音和回退。CP‑8811 的 Recents 第四软键和中文语言包仍需另行验证。
