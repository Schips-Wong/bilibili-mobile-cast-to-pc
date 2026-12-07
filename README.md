# BiliCast Sniffer — B站投屏信号截获

iPad / 手机上 B 站 App 点「投屏」，电脑自动截获投屏信号，解析出视频 ID，
用 mpv 以**全画质**（4K/8K，不受 DLNA 720P 限制）自动播放。零手操。

## 原理

B 站 App 投屏给通用 DLNA 设备时，推给渲染器的是一个**被服务端限速 720P** 的签名流 URL。
但该 URL 的 `nva_ext` 参数里带着完整的视频元数据（aid/cid/epid/seasonId/contentType）。

本项目自建一个**纯 DLNA MediaRenderer**（SSDP 发现 + AVTransport SOAP），
收到 `SetAVTransportURI` 后解析 URL 中的视频 ID，绕过限速 URL，
直接用 B 站开放 API 拉取全画质直链（dash 分离流）交给 mpv 播放。

```
iPad B站App ──DLNA/SSDP──> cast_receiver.py ──B站API──> 4K直链 ──> mpv 全屏播放
                              │  ▲
                              └──SOAP 轮询（GetPositionInfo/GetTransportInfo）
                                  iPad 控制面板（进度条/播放/暂停/快进/停止）
```

- **iPad 控制面板**：标准 DLNA SOAP 轮询驱动（iPad 每秒钟轮询 GetPositionInfo / GetTransportInfo），
  服务端从 mpv 读取真实进度/状态回填，因此面板上的进度条、播放/暂停按钮、快进/停止全部可用。
- **画质**：面板固定显示 720P 是 B 站投屏的固定行为（DLNA 无清晰度切换机制），
  实际播放走 aid/cid 拉全画质，不受限。
- **NVA 通道**（云视听小电视私有协议，`SETUP/RESTORE /projection NVA/1.0` + 二进制帧）代码保留，
  兼容旧客户端；新版 iPad App 不消费 NVA 推送，面板只走 DLNA SOAP。

## 依赖

### 1. Python 3.10+

仅使用标准库即可运行，无需安装任何第三方包。Windows 上命令通常为 `python`，Linux/macOS 为 `python3`。

### 2. mpv（必需）

程序调用 mpv 全屏播放，**必须能从命令行找到 `mpv`**（或安装在常见目录，程序会自动探测）。

**Windows**

```powershell
winget install shinchiro.mpv
```

- 默认安装到 `C:\Program Files\MPV Player\mpv.exe`；
- 程序会先查 PATH，再自动探测该目录及 `C:\Program Files\mpv\mpv.exe`，所以不必手动配置 PATH；
- 如果装在自定义位置，把所在目录加入系统 PATH，或确认 `mpv --version` 能在终端直接执行。

**Linux**

```bash
sudo apt install mpv        # Debian / Ubuntu
sudo dnf install mpv        # Fedora
sudo pacman -S mpv          # Arch
```

**macOS**

```bash
brew install mpv
```

安装后自检：

```bash
mpv --version
```

若启动投屏时报“启动播放器失败”，基本都是这一步没就绪。日志中正常应出现 `播放器 PID=xxxx（全屏 + IPC 控制）`。

### 3. 登录 cookie（可选，用于 1080P 以上画质）

B 站取流接口按**请求者身份**发放清晰度，与播放器无关：

| 身份 | 可用最高画质 |
|---|---|
| 游客（无 cookie） | 720P（qn=64） |
| 已登录普通账号 | 1080P（qn=80） |
| 大会员 | 1080P+ / 4K（qn=120）/ 8K（qn=125）、HDR、杜比等 |
| 付费番剧 | 还需对应购买/会员权限 |

因此不配 cookie 也能正常投屏，只是画质封顶 720P；日志会显示 `画质: 64 (cookie=无)`。

**cookie 文件位置**（程序固定读取这个路径）：

- Windows：`%APPDATA%\biliplay\cookies.txt`（即 `C:\Users\<用户名>\AppData\Roaming\biliplay\cookies.txt`）
- Linux / macOS：`~/.config/biliplay/cookies.txt`

**方式 A：自动从 Edge 提取（推荐）**

1. 在电脑 Edge 中登录 <https://www.bilibili.com>；
2. 安装提取依赖（仅这一步需要第三方包）：

   ```bash
   pip install browser_cookie3
   ```

3. 正常启动/投屏。程序检测到没有 cookie 或已过期时，会自动从 Edge 读取并写入上述 `cookies.txt`，日志出现：

   ```
   ✅ 已自动从 Edge 重新提取 B 站 cookie（N 条）
   画质: 120 (cookie=有)
   ```

说明：
- 只支持从 **Edge** 自动提取；
- 提取失败后每 1 小时最多重试一次，不会反复刷日志；
- `SESSDATA` 过期会自动重新提取；若 Edge 正在运行导致读取失败，关闭 Edge 后重启服务再试。

**方式 B：手动导出**

1. 用浏览器扩展（如 “Get cookies.txt LOCALLY”）在已登录的 bilibili.com 页面导出 Netscape 格式文件，保存为 `cookies.txt` 放到上面的目录；
2. 或手工创建，每行 7 个字段、用 **Tab** 分隔：

   ```
   # Netscape HTTP Cookie File
   .bilibili.com	TRUE	/	FALSE	1799999999	SESSDATA	你的SESSDATA值
   ```

   字段依次为：域名、是否含子域、路径、是否仅 HTTPS、过期时间（Unix 秒，0 表示会话）、名称、值。
   最少需要 `SESSDATA`（可从 Edge F12 → Application → Cookies → `https://www.bilibili.com` 复制），建议把 `bili_jct`、`DedeUserID` 一并导出。

配置成功后，投屏日志会从 `cookie=无` 变为 `cookie=有`，画质从 64 升到 80/120/125；此时通过 NVA `SwitchQn` 切画质也才能切到 1080P 以上。

> 安全提示：cookie 等同于账号登录凭证，`cookies.txt` 只保存在本机配置目录，不要提交到仓库或发送给他人。

## 运行

```bash
python3 src/cast_receiver.py
```

投屏前确保：

1. 本机与 iPad 在同一局域网；
2. iPad 上完全杀掉 B 站 App 后台（上滑），再重新打开，确保设备缓存刷新；
3. 在 B 站 App 内点「投屏」，选择设备 **我的小电视**。

不配 cookie 也能投屏，但画质封顶 720P；登录普通账号可到 1080P，大会员才解锁 4K/8K（详见上方「依赖 → 登录 cookie」）。

## 已验证功能（真机 iPad，2026-08-02）

- [x] SSDP 设备发现（iPad 能看到「我的小电视」）
- [x] SetAVTransportURI → nva_ext 解析 → API 直链 → mpv 全屏播放（起播 ~0.9s）
- [x] iPad 面板读数（total duration 显示正常）
- [x] 播放 / 暂停 / 快进 / 停止控制（SOAP → mpv IPC）
- [x] 新投屏自动关闭旧播放器；播完自动退出
- [x] cookie 自动续期（过期自动从 Edge 提取，失败桌面通知）
- [x] NVA 通道（SETUP/RESTORE + 0xe0/0xc0/0xe4 帧 + 心跳）兼容保留

## 项目结构

```
src/cast_receiver.py   # 主程序：SSDP + DLNA HTTP + NVA TCP + mpv 控制
src/DESCRIPTION.xml    # DLNA 设备描述（纯化：标准 MediaRenderer，无 NirvanaControl 宣告）
src/SCDP.xml           # AVTransport SCPD 服务描述
docs/方案.md           # 逆向调研笔记（云视听小电视 APK 解包、双通道投屏机制）
ref/                   # 逆向参考 APK（体积/版权原因未入库）
```

## 已知限制

- 面板显示 720P 是 B 站固定行为，无法通过 DLNA 切换清晰度（实际播放不受限）；
- 安卓端 App 进后台/息屏后系统冻结 SOAP 轮询，恢复前台后需重新投屏（DLNA 无服务端推送通道）；
- 未实现 GENA 事件订阅（`do_SUBSCRIBE` 返回 501），iPad 不依赖订阅故不受影响。

## License

未指定。如需开源请补充 LICENSE。
