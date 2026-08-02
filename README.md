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

- Python 3.10+（仅标准库）
- [mpv](https://mpv.io/)（播放器）
- 大会员 4K/8K 需要登录 cookie：`~/.config/biliplay/cookies.txt`
  （Netscape 格式，可用 `browser_cookie3` 从 Edge 自动提取，或手动导出）

## 运行

```bash
python3 src/cast_receiver.py
```

投屏前确保：

1. 本机与 iPad 在同一局域网；
2. iPad 上完全杀掉 B 站 App 后台（上滑），再重新打开，确保设备缓存刷新；
3. 在 B 站 App 内点「投屏」，选择设备 **我的小电视**。

首次运行需要大会员 cookie 才能解锁 4K/8K（免费账号 1080P 无需 cookie）。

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
