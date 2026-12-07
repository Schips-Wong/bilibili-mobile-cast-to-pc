#!/usr/bin/env python3
"""
BiliCast Receiver — B站 NVA 投屏接收器
模拟云视听小电视，接收 iPad B站 App 投屏指令，提取 aid/cid 后全画质播放。

架构: SSDP (UDP多播) + DLNA HTTP + NVA TCP 长连接
"""
import os, re, sys, json, time, struct, socket, shutil, tempfile, uuid, logging, threading, subprocess, urllib.parse, urllib.request, email.utils, signal
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
from xml.etree import ElementTree as ET
from pathlib import Path

HERE = Path(__file__).resolve().parent

logging.basicConfig(level=logging.INFO, format='[%(levelname)s] %(message)s')
logger = logging.getLogger("BiliCast")

# ─── 配置 ──────────────────────────────────────
LISTEN_HOST, LISTEN_PORT = "0.0.0.0", 1068
SSDP_PORT, SSDP_MULTICAST = 1900, "239.255.255.250"
UUID = "bilicast-sniffer-v2"
FRIENDLY_NAME = "我的小电视"
APP_KEY, APP_SEC = '4ebafd7c4951b366', '8cb98205e9b2ad3669aad0fce12a4c13'
SERVER_HEADER = f"{'Windows' if sys.platform.startswith('win') else 'Linux'} UPnP/1.0 BiliCast/1.0"
# ConnectionManager.GetProtocolInfo 上报的可接收格式
PROTOCOL_SINK = ','.join(f'http-get:*:{t}:*' for t in [
    'video/mp4', 'video/x-flv', 'video/x-matroska',
    'application/vnd.apple.mpegurl', 'application/x-mpegURL',
    'audio/mpeg', 'audio/mp4', '*'])

# ─── NVA 协议常量（参考 Macast nirvana 实现）──────────────────
# 帧头: 1字节标记 + 1字节类型 + 4字节counter(大端)
NVA_SEND_CMD = 0xE0   # 命令帧: 0xe0 + all_l(2=无参/3=带参) + counter + 1,7,"Command",cmd名[,len,json]
NVA_RET_CMD = 0xC0    # 响应帧: 0xc0 + all_l(0=空/1=带数据) + counter [,len,json]
NVA_PING = 0xE4       # 心跳帧: 0xe4 + 0 + counter (6字节)
NVA_COMMAND = b'Command'  # 命令帧内嵌的 7 字节常量

IS_WIN = sys.platform.startswith('win')
# mpv JSON-RPC IPC 端点：Windows 用命名管道，类 Unix 用临时目录下的 unix socket
MPV_SOCK = (r'\\.\pipe\bilicast-mpv' if IS_WIN
            else os.path.join(tempfile.gettempdir(), 'bilicast-mpv.sock'))


def _mpv_ipc(request: dict, timeout=1):
    """向 mpv IPC 发送一条 JSON-RPC 请求，返回解析后的响应 dict；失败返回 None"""
    payload = json.dumps(request).encode() + b'\n'
    try:
        if IS_WIN:
            # Windows 的 mpv IPC 是命名管道，按文件方式读写
            fd = os.open(MPV_SOCK, os.O_RDWR)
            try:
                os.write(fd, payload)
                raw = os.read(fd, 4096)
            finally:
                os.close(fd)
        else:
            if not os.path.exists(MPV_SOCK):
                return None
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                s.settimeout(timeout)
                s.connect(MPV_SOCK)
                s.sendall(payload)
                raw = s.recv(4096)
            finally:
                s.close()
        return json.loads(raw.decode()) if raw and raw.strip() else None
    except Exception:
        return None


def mpv_control(*args) -> bool:
    """向 mpv IPC 发送 JSON-RPC 命令（如 set pause / seek / quit），失败静默返回 False"""
    reply = _mpv_ipc({"command": list(args)})
    if reply is None:
        logger.warning(f"mpv IPC 不可用: {MPV_SOCK}")
        return False
    logger.info(f"mpv IPC: {' '.join(map(str, args))} -> {str(reply)[:100]}")
    return True


def build_nva_res(counter, data=None) -> bytes:
    """构建响应帧 (0xc0)"""
    if data is None:
        return struct.pack('>cBI', bytes([NVA_RET_CMD]), 0, counter)
    payload = json.dumps(data, separators=(',', ':')).encode()
    return struct.pack(f'>cBII{len(payload)}s', bytes([NVA_RET_CMD]), 1, counter, len(payload), payload)


def build_nva_ping(counter) -> bytes:
    """构建心跳帧 (0xe4)"""
    return struct.pack('>cBI', bytes([NVA_PING]), 0, counter)


def build_nva_cmd(counter, cmd, data=None) -> bytes:
    """构建服务端→客户端的命令帧 (0xe0)：如 OnProgress / OnPlayState 等状态推送"""
    cmd = cmd.encode()
    cmd_length = len(cmd)
    if data is None:
        return struct.pack(f'>cBI2B7sB{cmd_length}s', bytes([NVA_SEND_CMD]), 2, counter, 1, 7, NVA_COMMAND, cmd_length, cmd)
    payload = json.dumps(data, separators=(',', ':')).encode()
    return struct.pack(f'>cBI2B7sB{cmd_length}sI{len(payload)}s',
                       bytes([NVA_SEND_CMD]), 3, counter, 1, 7, NVA_COMMAND, cmd_length, cmd, len(payload), payload)


def send_nva_cmd(sock, counter, cmd, data=None):
    """发送状态命令帧，失败静默"""
    try:
        sock.sendall(build_nva_cmd(counter, cmd, data))
    except Exception:
        pass


# ─── 活跃 NVA 连接 + 状态上报 ──────────────────
CURRENT_NVA = {'sock': None, 'counter': 0, 'lock': threading.Lock()}
MPV_STATUS = {'pos': 0.0, 'duration': 0.0, 'paused': False, 'playing': False, 'last_play_state': None, 'last_pos': -1}


def nva_broadcast(cmd, data=None):
    """向当前活跃 NVA 连接推送状态命令（Macast 的 nva-broadcast 对应）"""
    with CURRENT_NVA['lock']:
        sock = CURRENT_NVA['sock']
        if sock is None:
            return
        CURRENT_NVA['counter'] += 1
        c = CURRENT_NVA['counter']
    send_nva_cmd(sock, c, cmd, data)
    logger.info(f"📤 NVA 推送: {cmd}")


def mpv_get_prop(prop):
    """从 mpv IPC 读属性；失败返回 None"""
    reply = _mpv_ipc({"command": ["get_property", prop]})
    return reply.get('data') if isinstance(reply, dict) else None


def _get_mpv_volume() -> int:
    """当前 mpv 音量（0-100）；播放器不存在时返回 100（避免手机音量条显示 0）"""
    try:
        return max(0, min(100, int(round(float(mpv_get_prop('volume'))))))
    except (TypeError, ValueError):
        return 100


def _set_mpv_volume(vol: int):
    """设置 mpv 音量（0-100）"""
    vol = max(0, min(100, int(vol)))
    mpv_control('set', 'volume', str(vol))


def _mpv_running() -> bool:
    """当前投屏播放器进程是否还活着"""
    proc = CURRENT_MPV_PROC
    return proc is not None and proc.poll() is None


def _broadcast_play_start(aid, cid, epid=0):
    """投屏开始推送（对齐 TV 端 onPlayerStateChanged 反编译序列）：
    state==3(开始): OnPlayState(3) → OnEpisodeSwitch(qnDesc=真实画质列表)
    state==4(播放): OnPlayState(4) → PLAY_SUCCESS(4) 由状态线程在检测到播放时发"""
    MPV_STATUS['playing'] = False
    MPV_STATUS['last_play_state'] = None
    MPV_STATUS['last_pos'] = -1
    qn = CURRENT_QN or {"curQn": 0, "userDesireQn": 0, "supportQnList": []}
    nva_broadcast('OnPlayState', {'playState': 3})  # 3=开始/加载中
    nva_broadcast('OnEpisodeSwitch', {
        # TV 端 PlayItem 结构（APK 反编译）：aid/cid 为数值(long)，含 roomId
        'playItem': {'aid': int(aid or 0), 'cid': int(cid or 0), 'contentType': 1,
                     'epId': int(epid or 0), 'roomId': 0, 'seasonId': 0},
        'qnDesc': qn, 'title': CURRENT_TITLE})


def status_pusher_loop():
    """状态上报线程：每秒从 mpv 采集播放状态，推送给 iPad（OnProgress / OnPlayState）"""
    logger.info("状态上报线程已启动 (1s 周期)")
    while True:
        time.sleep(1)
        pos = mpv_get_prop('time-pos')
        duration = mpv_get_prop('duration')
        paused = mpv_get_prop('pause')
        if pos is None and duration is None and paused is None:
            continue  # mpv 未运行
        pos = float(pos) if pos is not None else 0.0
        duration = float(duration) if duration else 0.0
        paused = bool(paused)

        # 播放状态变化 → OnPlayState (4=播放中 / 5=暂停 / 3=加载中)
        play_state = 5 if paused else 4
        if not MPV_STATUS['playing'] and pos > 0.05:
            MPV_STATUS['playing'] = True
            # Macast 顺序：先 OnPlayState(4) 播放中，再 PLAY_SUCCESS 播放成功
            if MPV_STATUS['last_play_state'] != play_state:
                MPV_STATUS['last_play_state'] = play_state
                nva_broadcast('OnPlayState', {'playState': play_state})
            # TV 端 PLAY_SUCCESS 带 PlayerStateInfo payload（APK 反编译确认）
            nva_broadcast('PLAY_SUCCESS', {'playState': 4})
            continue
        if MPV_STATUS['last_play_state'] != play_state:
            MPV_STATUS['last_play_state'] = play_state
            nva_broadcast('OnPlayState', {'playState': play_state})

        # 进度变化 → OnProgress（Macast 只在 duration>0 时发，否则 iPad 拒绝进度更新）
        if duration <= 0:
            continue
        if abs(pos - MPV_STATUS['last_pos']) >= 1.0 or MPV_STATUS['last_pos'] < 0:
            MPV_STATUS['last_pos'] = pos
            nva_broadcast('OnProgress', {'duration': int(duration), 'position': int(pos)})

        # 播放结束检测（mpv 退出后 pos 不可用，重置状态）
        if pos == 0.0 and duration == 0.0 and MPV_STATUS['playing']:
            MPV_STATUS['playing'] = False
            MPV_STATUS['last_play_state'] = None
            MPV_STATUS['last_pos'] = -1


class NVAFrameParser:
    """NVA 二进制帧解析器（支持粘包缓存），逻辑对齐 Macast nirvana.parse_request"""

    def __init__(self, on_cmd, on_res):
        self.cache = b''
        self.on_cmd = on_cmd  # (method, counter, params)
        self.on_res = on_res  # (counter, params)

    def feed(self, data: bytes):
        self.cache += data
        index = 0
        length = len(self.cache)
        while index < length:
            if length - index < 6:  # 最小整帧 6 字节
                break
            b = self.cache[index]
            if b not in (NVA_SEND_CMD, NVA_RET_CMD):
                # PING(0xe4) 等帧：凑齐 6 字节则整帧跳过，否则等待后续数据
                if b == NVA_PING and length - index >= 6:
                    index += 6
                else:
                    index += 1
                continue
            try:
                marker, all_l, counter = struct.unpack('>cBI', self.cache[index:index + 6])
                if marker == bytes([NVA_SEND_CMD]):
                    if all_l == 0:
                        # 客户端 ACK/心跳帧（0xe0 + 0 + counter）：整帧跳过，防止缓存污染
                        index += 6
                        continue
                    assert all_l in (2, 3)
                    if length - index - 6 < 10:
                        break
                    n, cmd_l, cmd_str, method_l = struct.unpack('>BB7sB', self.cache[index + 6:index + 16])
                    assert n == 1 and cmd_l == 7 and cmd_str == NVA_COMMAND
                    if all_l == 2:
                        # 无参数命令
                        if length - index - 16 < method_l:
                            break
                        method = self.cache[index + 16:index + 16 + method_l].decode()
                        self.on_cmd(method, counter, None)
                        index += 16 + method_l
                    else:
                        # 带参数命令
                        if length - index - 16 < method_l + 4:
                            break
                        method = self.cache[index + 16:index + 16 + method_l].decode()
                        param_l = struct.unpack('>I', self.cache[index + 16 + method_l:index + 16 + method_l + 4])[0]
                        if length - index - 16 - method_l - 4 < param_l:
                            break
                        raw = self.cache[index + 16 + method_l + 4:index + 16 + method_l + 4 + param_l]
                        try:
                            params = json.loads(raw)
                        except Exception:
                            params = None
                        self.on_cmd(method, counter, params)
                        index += 16 + method_l + 4 + param_l
                else:  # RET_CMD (0xc0)
                    assert all_l in (0, 1)
                    if all_l == 0:
                        self.on_res(counter, None)
                        index += 6
                    else:
                        if length - index - 6 < 4:
                            break
                        param_l = struct.unpack('>I', self.cache[index + 6:index + 10])[0]
                        if length - index - 10 < param_l:
                            break
                        raw = self.cache[index + 10:index + 10 + param_l]
                        try:
                            params = json.loads(raw)
                        except Exception:
                            params = None
                        self.on_res(counter, params)
                        index += 10 + param_l
            except Exception:
                index += 1
        self.cache = self.cache[index:]


def send_nva_res(sock, counter, data=None):
    """发送响应帧 (0xc0)"""
    try:
        sock.sendall(build_nva_res(counter, data))
    except Exception:
        pass


def _nva_number(params, keys):
    """从 NVA 命令参数里取数值（兼容 params 直接是数字/字符串/键值对象）"""
    if isinstance(params, bool):
        return None
    if isinstance(params, (int, float)):
        return float(params)
    if isinstance(params, dict):
        for key in keys:
            v = params.get(key)
            if isinstance(v, bool):
                continue
            if isinstance(v, (int, float)):
                return float(v)
            if isinstance(v, str):
                try:
                    return float(v)
                except ValueError:
                    pass
    return None


def handle_nva_cmd(sock, method, counter, params):
    """处理客户端命令并回响应帧"""
    logger.info(f"NVA cmd: {method} params={json.dumps(params, ensure_ascii=False)[:200] if params else None}")

    if method == 'Play' and params:
        aid = params.get('aid', '')
        cid = params.get('cid', '')
        epid = params.get('epId', 0)
        logger.info(f"✅ 收到投屏(Play): aid={aid}, cid={cid}, epId={epid}")
        launch_biliplay(aid, cid, epid)
        _broadcast_play_start(aid, cid, epid)
    elif method == 'PlayUrl' and params:
        # DLNA 降级路径的 NVA 版本：url 内嵌 nva_ext
        url = params.get('url', '')
        logger.info(f"  URL: {url[:200]}")
        if 'nva_ext' in url:
            parsed = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
            nva_ext = parsed.get('nva_ext', [''])[0]
            info = json.loads(nva_ext).get('content', {})
            aid, cid = info.get('aid', ''), info.get('cid', '')
            logger.info(f"✅ 收到投屏(PlayUrl): aid={aid}, cid={cid}")
            launch_biliplay(aid, cid)
            _broadcast_play_start(aid, cid, 0)
    elif method == 'GetVolume':
        send_nva_res(sock, counter, {'volume': _get_mpv_volume()})
        return
    elif method == 'SetVolume':
        vol = (params or {}).get('volume')
        if vol is not None:
            try:
                _set_mpv_volume(int(float(vol)))
            except (TypeError, ValueError):
                pass
    elif method == 'Pause':
        mpv_control('set', 'pause', 'yes')
    elif method == 'Resume':
        mpv_control('set', 'pause', 'no')
    elif method == 'Seek':
        ts = (params or {}).get('seekTs', 0)
        logger.info(f"  seekTs={ts}s")
        mpv_control('seek', ts, 'absolute')
    elif method == 'SwitchSpeed':
        speed = _nva_number(params, ('speed', 'playSpeed', 'rate'))
        if speed is not None:
            speed = max(0.25, min(4.0, float(speed)))
            logger.info(f"  倍速: {speed:g}x")
            mpv_control('set', 'speed', f'{speed:g}')
    elif method == 'SwitchQn':
        qn = _nva_number(params, ('qn', 'quality', 'curQn'))
        if qn is not None:
            switch_quality(int(qn))
    elif method == 'Stop':
        mpv_control('quit')
    send_nva_res(sock, counter)


def handle_nva_session(sock, addr):
    """NVA TCP 长连接主循环：心跳线程 + 读帧解析"""
    logger.info(f"NVA session start: {addr}")
    sock.settimeout(None)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass

    # 注册为当前活跃连接（状态上报的目标）
    with CURRENT_NVA['lock']:
        CURRENT_NVA['sock'] = sock
        CURRENT_NVA['counter'] = 0

    ping_running = [True]
    ping_counter = [0]
    ping_lock = threading.Lock()

    def send_ping_loop():
        """服务端主动心跳：每秒发一帧 0xe4 PING（客户端靠它判断连接存活）"""
        while ping_running[0]:
            time.sleep(1)
            with ping_lock:
                ping_counter[0] += 1
                c = ping_counter[0]
            try:
                sock.sendall(build_nva_ping(c))
            except Exception:
                break

    threading.Thread(target=send_ping_loop, daemon=True).start()

    parser = NVAFrameParser(
        on_cmd=lambda method, counter, params: handle_nva_cmd(sock, method, counter, params),
        on_res=lambda counter, params: None,
    )

    try:
        while True:
            data = sock.recv(2048)
            if not data:
                break
            parser.feed(data)
    except Exception as e:
        logger.error(f"NVA session error: {e}")
    finally:
        # 注销活跃连接
        with CURRENT_NVA['lock']:
            if CURRENT_NVA['sock'] is sock:
                CURRENT_NVA['sock'] = None
        ping_running[0] = False
        try:
            sock.close()
        except Exception:
            pass
        logger.info(f"NVA session closed: {addr}")


def _get_local_ip() -> str:
    """探测本机局域网 IP"""
    try:
        # 连接一个外部地址来获取本机出口 IP
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(2)
            s.connect(('114.114.114.114', 53))
            return s.getsockname()[0]
    except Exception:
        pass
    # 备用方案：遍历网络接口
    try:
        for ip in socket.gethostbyname_ex(socket.gethostname())[2]:
            if not ip.startswith('127.'):
                return ip
    except Exception:
        pass
    return '127.0.0.1'


LOCAL_IP = _get_local_ip()

logger.info(f"本机 IP: {LOCAL_IP}")

# ─── 设备描述 ──────────────────────────────────
with open(HERE / 'DESCRIPTION.xml', 'r', encoding='utf-8') as _f:
    _template = _f.read()
DESCRIPTION_XML = _template.format(FRIENDLY_NAME=FRIENDLY_NAME, UUID=UUID)

# ─── SSDP ──────────────────────────────────────
SSDP_DEVICE_TYPE = "urn:schemas-upnp-org:device:MediaRenderer:1"
SSDP_SERVICE_TYPES = [
    "urn:schemas-upnp-org:service:AVTransport:1",
    "urn:schemas-upnp-org:service:RenderingControl:1",
    "urn:schemas-upnp-org:service:ConnectionManager:1",
    # 不再宣告 NirvanaControl：iPad 走标准 DLNA 通道（SetAVTransportURI + SOAP 轮询），
    # 面板控制依赖 GetPositionInfo/GetTransportInfo（NVA 推送新版 iPad 不认）
]
# SSDP NOTIFY 宣告的 NT/USN 条目
SSDP_NT_LIST = [
    (f"uuid:{UUID}", f"uuid:{UUID}"),                    # 根设备
    ("upnp:rootdevice", f"uuid:{UUID}::upnp:rootdevice"),     # 根设备搜索目标
    (SSDP_DEVICE_TYPE, f"uuid:{UUID}::{SSDP_DEVICE_TYPE}"),  # 设备类型
] + [(st, f"uuid:{UUID}::{st}") for st in SSDP_SERVICE_TYPES]  # 各服务类型
# M-SEARCH 可应答的 ST（大小写不敏感）
SSDP_SEARCH_TARGETS = {nt.lower(): nt for nt, _ in SSDP_NT_LIST}


def _ssdp_date() -> str:
    """RFC 1123 格式的日期头"""
    return email.utils.formatdate(timeval=None, localtime=False, usegmt=True)


def _create_ssdp_socket() -> socket.socket:
    """创建绑定到组播组的 UDP socket"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # Windows 不提供 SO_REUSEPORT
    if hasattr(socket, 'SO_REUSEPORT'):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    # 组播 TTL（至少 4，确保穿一层路由）
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 4)
    # Windows 要求先绑定再加入组播组
    sock.bind(('', SSDP_PORT))
    # 加入组播组，优先绑定到检测到的局域网接口
    try:
        mreq = struct.pack("4s4s", socket.inet_aton(SSDP_MULTICAST), socket.inet_aton(LOCAL_IP))
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    except OSError as e:
        # 多网卡/虚拟网卡环境下指定接口可能无效，回退到默认接口
        logger.warning(f"指定接口加入组播失败({e})，改用默认接口")
        mreq = struct.pack("4s4s", socket.inet_aton(SSDP_MULTICAST), socket.inet_aton('0.0.0.0'))
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    return sock


def _ssdp_send_socket() -> socket.socket:
    """创建用于发送 NOTIFY 的 UDP socket（指定出口网卡，避免多网卡走错接口）"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 4)
    try:
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(LOCAL_IP))
    except OSError:
        pass
    return sock


def ssdp_notify(sock: socket.socket, nts: str, with_location: bool = True):
    """发送一轮 ssdp:alive / ssdp:byebye 宣告"""
    for nt, usn in SSDP_NT_LIST:
        msg = (
            "NOTIFY * HTTP/1.1\r\n"
            f"HOST: {SSDP_MULTICAST}:{SSDP_PORT}\r\n"
            "CACHE-CONTROL: max-age=1800\r\n"
            + (f"LOCATION: http://{LOCAL_IP}:{LISTEN_PORT}/description.xml\r\n" if with_location else "")
            + f"NT: {nt}\r\n"
            f"NTS: {nts}\r\n"
            f"SERVER: {SERVER_HEADER}\r\n"
            f"USN: {usn}\r\n"
            f"DATE: {_ssdp_date()}\r\n\r\n"
        )
        try:
            sock.sendto(msg.encode(), (SSDP_MULTICAST, SSDP_PORT))
        except OSError:
            pass


def ssdp_notify_loop():
    """周期性发送 ssdp:alive 宣告 (每 30 秒)"""
    sock = _ssdp_send_socket()
    logger.info(f"SSDP NOTIFY 广播已启动 (周期 30s, {len(SSDP_NT_LIST)} 条)")

    while True:
        ssdp_notify(sock, "ssdp:alive")
        time.sleep(30)


def ssdp_byebye():
    """退出时发 ssdp:byebye，避免手机投屏列表残留设备"""
    try:
        sock = _ssdp_send_socket()
        ssdp_notify(sock, "ssdp:byebye", with_location=False)
        sock.close()
        logger.info("已发送 ssdp:byebye")
    except Exception as e:
        logger.error(f"ssdp:byebye 发送失败: {e}")


def ssdp_responder():
    """监听 M-SEARCH 并回复"""
    sock = _create_ssdp_socket()
    logger.info(f"SSDP 监听 {SSDP_PORT} (组播 {SSDP_MULTICAST})")

    while True:
        try:
            data, addr = sock.recvfrom(4096)
            data_str = data.decode('utf-8', errors='ignore')
            # 必须锚定行首，否则 HOST: 239.255.255.250:1900 里的 "ST: " 会被误匹配
            st = re.search(r'(?m)^ST:\s*(.+)', data_str, re.IGNORECASE)
            st_value = st.group(1).strip() if st else ''
            man = re.search(r'(?m)^MAN:\s*"(.+)"', data_str, re.IGNORECASE)
            man_value = man.group(1).strip() if man else ''

            if 'M-SEARCH' not in data_str or man_value != 'ssdp:discover':
                continue

            # 只应答自己支持的搜索目标；ssdp:all 按规范逐目标回复
            if st_value.lower() == 'ssdp:all':
                targets = [nt for nt, _ in SSDP_NT_LIST]
            else:
                matched = SSDP_SEARCH_TARGETS.get(st_value.lower())
                if not matched:
                    continue
                targets = [matched]
            logger.info(f"SSDP M-SEARCH from {addr[0]}, ST={st_value[:80]}")

            for target in targets:
                usn = f"uuid:{UUID}" if target.lower() == f"uuid:{UUID}".lower() else f"uuid:{UUID}::{target}"
                response = (
                    "HTTP/1.1 200 OK\r\n"
                    f"CACHE-CONTROL: max-age=1800\r\n"
                    f"DATE: {_ssdp_date()}\r\n"
                    "EXT:\r\n"
                    f"LOCATION: http://{LOCAL_IP}:{LISTEN_PORT}/description.xml\r\n"
                    f"SERVER: {SERVER_HEADER}\r\n"
                    f"ST: {target}\r\n"
                    f"USN: {usn}\r\n"
                    "Content-Length: 0\r\n\r\n"
                )
                sock.sendto(response.encode(), addr)
        except Exception as e:
            # Windows 上 UDP 对端关闭后继续收/发会报 WSAECONNRESET(10054)，忽略
            if getattr(e, 'winerror', None) == 10054:
                continue
            logger.error(f"SSDP error: {e}")

def _get_gui_env() -> dict:
    """探测并注入用户图形会话(GNOME Wayland)的显示环境变量。
    cast_receiver 常驻后台启动，环境里没有 WAYLAND_DISPLAY/DISPLAY，
    不注入的话 mpv 无法创建视频窗口（只有音频）。
    Windows 无此问题，直接继承当前环境。"""
    env = os.environ.copy()
    if IS_WIN or not os.path.exists('/run/user'):
        return env
    runtime = env.get('XDG_RUNTIME_DIR', f'/run/user/{os.getuid()}')
    env.setdefault('XDG_RUNTIME_DIR', runtime)
    # Wayland socket 探测（GNOME 标准 wayland-0）
    for i in range(8):
        if os.path.exists(f'{runtime}/wayland-{i}'):
            env.setdefault('WAYLAND_DISPLAY', f'wayland-{i}')
            break
    # Xwayland socket 探测
    for i in range(8):
        if os.path.exists(f'/tmp/.X11-unix/X{i}'):
            env.setdefault('DISPLAY', f':{i}')
            break
    return env


CURRENT_MPV_PID = None  # 当前投屏播放器 PID（新投屏前先关闭旧的）
CURRENT_AID = ''
CURRENT_CID = ''
CURRENT_EPID = 0  # 当前投屏的 aid/cid/epId（倍速/画质切换需要重新解析直链）
CURRENT_MPV_PROC = None  # 当前投屏播放器 Popen（terminate 后 wait 回收，避免僵尸/句柄泄漏）
CURRENT_TITLE = ''  # 当前视频标题（用于 OnEpisodeSwitch 推送）
CURRENT_QN = None  # 当前视频可用画质列表（QnDescription 结构，来自 playurl API）
CURRENT_URI = ''  # 当前投屏 URL（SetAVTransportURI 传入，DLNA TrackURI/元数据用）
BILI_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36'
# 配置目录：Windows 用 %APPDATA%\biliplay，类 Unix 沿用 ~/.config/biliplay
if IS_WIN:
    _CONFIG_DIR = os.path.join(os.environ.get('APPDATA', os.path.expanduser('~')), 'biliplay')
else:
    _CONFIG_DIR = os.path.expanduser('~/.config/biliplay')
COOKIE_FILE = os.path.join(_CONFIG_DIR, 'cookies.txt')  # Netscape 格式，无则游客画质
COOKIE_STATE_FILE = os.path.join(_CONFIG_DIR, 'cookie_state.json')
COOKIE_CHECK_INTERVAL = 30 * 24 * 3600  # API 深度检测周期：30 天
COOKIE_RETRY_INTERVAL = 3600  # 提取失败后重试间隔：1 小时
COOKIE_NOTIFY_INTERVAL = 6 * 3600  # 失败弹窗限频：6 小时


def _load_cookie_state() -> dict:
    try:
        with open(COOKIE_STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def _save_cookie_state(state: dict):
    try:
        os.makedirs(os.path.dirname(COOKIE_STATE_FILE), exist_ok=True)
        with open(COOKIE_STATE_FILE, 'w') as f:
            json.dump(state, f)
    except Exception as e:
        logger.error(f"cookie 状态保存失败: {e}")


def _sessdata_expired() -> bool:
    """本地检查 cookies.txt 里 SESSDATA 的过期时间（零成本，无网络）"""
    try:
        with open(COOKIE_FILE) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                fields = line.split('\t')
                if len(fields) >= 7 and fields[5] == 'SESSDATA':
                    expires = int(fields[4])
                    if expires <= 0:  # 会话 cookie（无过期时间）视为未过期
                        return False
                    return expires < time.time()
        return True  # 找不到 SESSDATA → 视为过期
    except FileNotFoundError:
        return True


def _cookie_api_valid() -> bool:
    """调 B 站 nav API 验证 cookie 登录态是否有效（~0.2s）"""
    cookie = _load_bili_cookie()
    if not cookie:
        return False
    try:
        req = urllib.request.Request('https://api.bilibili.com/x/web-interface/nav',
                                     headers={'User-Agent': BILI_UA, 'Referer': 'https://www.bilibili.com/',
                                              'Cookie': cookie})
        with urllib.request.urlopen(req, timeout=8) as r:
            data = json.loads(r.read().decode())
        return bool(data.get('data', {}).get('isLogin'))
    except Exception:
        return False


def _notify_bili_relogin():
    """桌面通知提醒重新登录 B 站（无 notify-send 的环境写日志兜底）"""
    notify_send = shutil.which('notify-send')
    if not notify_send:
        logger.warning("B站 Cookie 失效，请重新登录 bilibili.com 后重试投屏")
        return
    try:
        subprocess.Popen([notify_send, '-u', 'critical', 'B站投屏 - Cookie 失效',
                          '无法自动获取 B 站登录状态，请在 Edge 浏览器重新登录 bilibili.com 后重试投屏'],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as e:
        logger.error(f"桌面通知失败: {e}")


def _refresh_bili_cookie() -> bool:
    """从 Edge 浏览器自动提取 B 站 cookie 并写入文件。成功返回 True"""
    try:
        import browser_cookie3 as bc  # 延迟导入，避免拖慢服务启动
        cj = bc.edge(domain_name='bilibili.com')
        lines = ['# Netscape HTTP Cookie File']
        for c in cj:
            domain = c.domain
            if not domain.startswith('.'):
                domain = '.' + domain
            secure = 'TRUE' if c.secure else 'FALSE'
            expires = str(int(c.expires)) if c.expires else '0'
            lines.append(f'{domain}\tTRUE\t{c.path}\t{secure}\t{expires}\t{c.name}\t{c.value}')
        os.makedirs(os.path.dirname(COOKIE_FILE), exist_ok=True)
        with open(COOKIE_FILE, 'w') as f:
            f.write('\n'.join(lines) + '\n')
        logger.info(f"✅ 已自动从 Edge 重新提取 B 站 cookie（{len(cj)} 条）")
        return True
    except Exception as e:
        logger.error(f"Edge cookie 提取失败: {e}")
        return False


def ensure_bili_cookie() -> str:
    """确保 B 站 cookie 有效（供取流 API 使用）。每次起视频调用：
    1) 本地检查 SESSDATA 过期时间（零成本）
    2) 超过 30 天调 API 深度验证
    3) 过期/无效 → 自动从 Edge 提取；失败 → 桌面通知（限频）+ 状态标记重试
    返回 cookie 头字符串（可能为空串=游客）"""
    state = _load_cookie_state()
    now = time.time()
    cookie = _load_bili_cookie()

    # 需要重新提取的条件
    need_refresh = False
    if not cookie or _sessdata_expired():
        need_refresh = True
        reason = '本地检查过期'
    elif now - state.get('last_api_check', 0) > COOKIE_CHECK_INTERVAL:
        # 超过 30 天，API 深度验证
        if not _cookie_api_valid():
            need_refresh = True
            reason = 'API 验证无效'
        else:
            state['last_api_check'] = now
            _save_cookie_state(state)

    if need_refresh:
        # 重试限频：上次尝试距今超过 1 小时才再试
        if now - state.get('last_attempt', 0) > COOKIE_RETRY_INTERVAL:
            logger.info(f"cookie {reason}，尝试从 Edge 重新提取")
            state['last_attempt'] = now
            if _refresh_bili_cookie():
                state.pop('expired', None)
                state['last_api_check'] = now
                _save_cookie_state(state)
                return _load_bili_cookie()
            else:
                state['expired'] = True
                _save_cookie_state(state)
                # 弹窗限频：6 小时内不重复
                if now - state.get('last_notify', 0) > COOKIE_NOTIFY_INTERVAL:
                    state['last_notify'] = now
                    _save_cookie_state(state)
                    _notify_bili_relogin()
        else:
            logger.info("cookie 失效，距上次尝试不足 1 小时，跳过")
    return _load_bili_cookie()


def _load_bili_cookie() -> str:
    """读取 Netscape 格式 cookie 文件，拼成 Cookie 头字符串；无文件返回空串（游客画质）"""
    try:
        with open(COOKIE_FILE) as f:
            parts = []
            for line in f:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                fields = line.split('\t')
                if len(fields) >= 7:
                    parts.append(f'{fields[5]}={fields[6]}')
            return '; '.join(parts)
    except FileNotFoundError:
        return ''


def get_bili_direct_link(aid, cid, qn=None):
    """B 站 API 直链解析（替代 yt-dlp 的页面解析，~0.3s vs 1.2s）。
    有 cookie 时按账号权限拿高画质（大会员 4K/8K），无 cookie 游客 480P。
    qn 指定目标画质（如 80=1080P/120=4K），None 时自动取最高可用。
    返回 (video_url, audio_url) dash 直链；失败返回 None（由调用方兜底）"""
    cookie = ensure_bili_cookie()  # 自动检测/续期/提取
    headers = {'User-Agent': BILI_UA, 'Referer': 'https://www.bilibili.com/'}
    if cookie:
        headers['Cookie'] = cookie

    def _get(url):
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=8) as r:
            return json.loads(r.read().decode())

    try:
        view = _get(f'https://api.bilibili.com/x/web-interface/view?aid={aid}')
        if view.get('code') != 0:
            logger.error(f"直链 view API 失败: {view.get('message')}")
            return None
        bvid = view['data']['bvid']
        global CURRENT_TITLE
        CURRENT_TITLE = view['data'].get('title', '')
        # qn: 125=8K / 120=4K / 80=1080P；无 cookie 时 64 由服务器降级
        qn = int(qn) if qn else (125 if cookie else 64)
        fnval = 4048 if cookie else 16  # 4048 = dash+4K+8K+杜比等全特性
        play = _get(f'https://api.bilibili.com/x/player/playurl?bvid={bvid}&cid={cid}&qn={qn}&fnval={fnval}&fourk=1')
        if play.get('code') != 0 or not play.get('data', {}).get('dash'):
            logger.error(f"直链 playurl API 失败: {play.get('message')}")
            return None
        dash = play['data']['dash']
        # 保存真实画质列表（QnDescription 结构，对齐 TV 端 QnItem 字段）
        global CURRENT_QN
        try:
            fmts = play['data'].get('support_formats', [])
            qn_list = []
            for f in fmts:
                qn_list.append({
                    'quality': f.get('quality', 0),
                    'description': f.get('description', ''),
                    'displayDesc': f.get('new_description', f.get('display_desc', '')),
                    'needLogin': f.get('need_login', False),
                    'needVip': f.get('need_vip', False),
                    'superscript': f.get('superscript', ''),
                })
            CURRENT_QN = {'curQn': play['data'].get('quality', 0),
                          'userDesireQn': qn,
                          'supportQnList': qn_list}
        except Exception as e:
            logger.error(f"画质列表解析失败: {e}")
        vlist = dash['video']
        # 取最高画质流（video 列表按画质从高到低排序）
        vurl = vlist[0]['base_url']
        # 音频取最佳（flac > 320k > 192k）；flac 可能为 null
        flac = dash.get('flac') or {}
        alist = flac.get('audio') or dash['audio']
        aurl = alist[0]['base_url'] if alist else ''
        quality = play['data'].get('quality', '?')
        logger.info(f"  画质: {quality} (cookie={'有' if cookie else '无'})")
        return vurl, aurl
    except Exception as e:
        logger.error(f"直链解析异常: {e}")
        return None


def _mpv_pids_with_ipc() -> set:
    """扫描系统中命令行带本系统 mpv IPC 特征的进程 PID"""
    pids = set()
    if IS_WIN:
        try:
            script = (
                "Get-CimInstance Win32_Process -Filter \"Name='mpv.exe'\" | "
                "Where-Object { $_.CommandLine -like '*bilicast-mpv*' } | "
                "ForEach-Object { $_.ProcessId }"
            )
            out = subprocess.run(['powershell', '-NoProfile', '-NonInteractive', '-Command', script],
                                 capture_output=True, text=True, timeout=10).stdout
            pids.update(int(x) for x in out.split() if x.isdigit())
        except Exception:
            pass
    else:
        try:
            # 精确匹配进程名为 mpv 的（避免 -f 模式误匹配命令行含字面量的 shell）
            out = subprocess.run(['pgrep', '-x', 'mpv'],
                                 capture_output=True, text=True, timeout=3).stdout
            for line in out.split():
                pid = line.strip()
                if not pid.isdigit():
                    continue
                try:
                    with open(f'/proc/{pid}/cmdline', 'rb') as f:
                        cmd = f.read().decode(errors='ignore')
                    # 只关闭带本系统投屏 socket 特征的 mpv（手动开的 mpv 不受影响）
                    if MPV_SOCK in cmd:
                        pids.add(int(pid))
                except Exception:
                    pass
        except Exception:
            pass
    return pids


def _close_old_players():
    """关闭所有投屏 mpv（含服务重启后遗留的孤儿进程）。

    用 IPC 端点(bilicast-mpv)特征识别——只有本系统启动的投屏播放器带这个参数，
    用户手动开的 mpv 不受影响。
    修复：服务重启后 CURRENT_MPV_PID 归零，旧服务启动的 mpv 变孤儿，
    按 PID 关闭失效；特征扫描能兜底清理。"""
    global CURRENT_MPV_PID, CURRENT_MPV_PROC
    # 1) 本进程启动的播放器：持有 Popen 句柄 → terminate 后 wait 回收
    #    POSIX 回收僵尸必须 wait；Windows 无僵尸概念，wait 用于释放进程句柄
    proc, CURRENT_MPV_PROC = CURRENT_MPV_PROC, None
    CURRENT_MPV_PID = None
    if proc is not None:
        try:
            proc.terminate()  # POSIX=SIGTERM，Windows=TerminateProcess
            proc.wait(timeout=5)
            logger.info(f"  已关闭旧播放器 PID={proc.pid}")
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=5)
            except Exception:
                pass
    # 2) 扫描残留孤儿 mpv（服务重启后 PID 记录丢失，没有 Popen 句柄可 wait）
    for pid in _mpv_pids_with_ipc():
        if proc is not None and pid == proc.pid:
            continue
        try:
            os.kill(pid, signal.SIGTERM)
            logger.info(f"  已关闭旧播放器 PID={pid}")
        except OSError:
            continue
        # POSIX 下若是本进程的子进程则必须 waitpid 回收；非子进程抛 ECHILD 忽略
        # （Windows 没有 WNOHANG，且进程句柄由系统/Popen 管理，无需此步）
        if not IS_WIN:
            try:
                os.waitpid(pid, os.WNOHANG)
            except OSError:
                pass


def _find_biliplay():
    """定位 biliplay 脚本（Linux 常规安装位置或 PATH）"""
    for path in (os.path.expanduser('~/.local/bin/biliplay'),
                 os.path.expanduser('~/bin/biliplay')):
        if os.path.isfile(path):
            return path
    return shutil.which('biliplay')


def _find_mpv():
    """定位 mpv 可执行文件：优先 PATH，其次 Windows 常见安装目录"""
    exe = shutil.which('mpv')
    if exe:
        return exe
    if IS_WIN:
        for path in (r'C:\Program Files\MPV Player\mpv.exe',
                     r'C:\Program Files\mpv\mpv.exe',
                     r'C:\Program Files (x86)\mpv\mpv.exe'):
            if os.path.isfile(path):
                return path
    return None


def launch_biliplay(aid='', cid='', epid='', qn=None, start_pos=0.0, paused=False):
    """启动投屏播放；qn 指定画质，start_pos/paused 用于切画质时保留进度与暂停状态。
    返回是否成功启动播放器。"""
    global CURRENT_MPV_PID, CURRENT_MPV_PROC, CURRENT_AID, CURRENT_CID, CURRENT_EPID
    CURRENT_AID, CURRENT_CID, CURRENT_EPID = aid, cid, epid
    url = f"https://www.bilibili.com/video/av{aid}"
    logger.info(f"🎬 启动播放: {url}"
                + (f" @ {start_pos:.1f}s 画质={qn}" if qn or start_pos else ""))
    # 1. 关闭旧的投屏播放器（PID 记录 + IPC 特征双保险，避免多个 mpv 同时播放/窗口堆积）
    #    清理属于尽力而为，失败也不能挡住新一集的播放
    try:
        _close_old_players()
    except Exception as e:
        logger.error(f"清理旧播放器失败（继续启动新播放器）: {e}")
    # 2. 清理旧的 mpv IPC 端点（Windows 命名管道随进程消失，无需清理）
    if not IS_WIN:
        try:
            os.remove(MPV_SOCK)
        except FileNotFoundError:
            pass
    # 3. 启动新 mpv：全屏 + IPC 控制；播完自动退出(mpv 默认)
    #    优先直链方案（~0.3s 解析，起播快），失败回退 biliplay/yt-dlp 路径
    mpv = _find_mpv() or 'mpv'
    link = get_bili_direct_link(aid, cid, qn)
    if link:
        vurl, aurl = link
        logger.info("  使用 B 站 API 直链（快速起播）")
        cmd = [mpv, '--force-window=yes', '--fs',
               f'--input-ipc-server={MPV_SOCK}',
               '--title=Bilibili',
               # B 站 CDN 防盗链：必须带浏览器 UA + Referer，否则 403
               f'--http-header-fields=User-Agent:{BILI_UA}',
               '--http-header-fields=Referer:https://www.bilibili.com/',
               # 抗音频卡顿：dash 分离流的音频是独立 CDN 流，
               # 网络抖动会断音。大缓存 + cache-pause（缓存不足时暂停等缓冲，
               # 而不是断音）+ 高音频缓冲 + 300s 预读。
               '--audio-buffer=8', '--demuxer-max-bytes=256MiB',
               '--demuxer-max-back-bytes=64MiB',
               '--demuxer-readahead-secs=300', '--cache-pause=yes']
        if start_pos and start_pos > 1:
            cmd.append(f'--start={start_pos:.3f}')
        if paused:
            cmd.append('--pause=yes')
        cmd += [vurl, f'--audio-file={aurl}']
    else:
        if qn or start_pos:
            logger.warning("  直链失败，无法按指定画质/进度切换（回退页面播放）")
        biliplay = _find_biliplay()
        if biliplay:
            logger.info("  直链失败，回退 biliplay/yt-dlp 路径")
            cmd = [biliplay, url, '--', '--fs', f'--input-ipc-server={MPV_SOCK}']
        else:
            logger.info("  直链失败且未找到 biliplay，改用 mpv 直接打开页面（需 PATH 中有 yt-dlp）")
            cmd = [mpv, '--fs', f'--input-ipc-server={MPV_SOCK}', url]
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             env=_get_gui_env())
    except OSError as e:
        logger.error(f"启动播放器失败（请确认已安装 mpv 并加入 PATH，找不到可执行文件: {cmd[0]}）: {e}")
        return False
    CURRENT_MPV_PID = p.pid
    CURRENT_MPV_PROC = p
    logger.info(f"  播放器 PID={p.pid}（全屏 + IPC 控制）")
    return True


def switch_quality(qn):
    """按指定画质重新解析直链并重开播放器，保留进度与暂停状态。"""
    if not (CURRENT_AID and CURRENT_CID):
        logger.warning("SwitchQn: 当前没有投屏记录，忽略")
        return
    cur_qn = (CURRENT_QN or {}).get('curQn')
    if cur_qn == qn:
        logger.info(f"SwitchQn: 已经是画质 {qn}，无需切换")
        return
    pos = mpv_get_prop('time-pos')
    pos = float(pos) if pos is not None else 0.0
    paused = bool(mpv_get_prop('pause'))
    logger.info(f"SwitchQn: {cur_qn} -> {qn} @ {pos:.1f}s (paused={paused})")
    if launch_biliplay(CURRENT_AID, CURRENT_CID, CURRENT_EPID, qn=qn, start_pos=pos, paused=paused):
        # 推送新画质列表（qnDesc 已由 get_bili_direct_link 更新）
        _broadcast_play_start(CURRENT_AID, CURRENT_CID, CURRENT_EPID)

# ─── DLNA HTTP 服务 ────────────────────────────
class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    """多线程 HTTP 服务器"""
    daemon_threads = True
    nva_transferred = set()  # 已转移给 NVA 线程的 socket fd（不再由框架关闭）

    def shutdown_request(self, request):
        """跳过已转移连接的关闭：NVA 长连接由 NVA 线程全权管理"""
        if request.fileno() in self.nva_transferred:
            self.nva_transferred.discard(request.fileno())
            return
        super().shutdown_request(request)

class DLNAHandler(BaseHTTPRequestHandler):
    
    def log_message(self, format, *args):
        pass
    
    def do_GET(self):
        if self.path == '/description.xml':
            self.send_response(200)
            self.send_header('Content-Type', 'text/xml; charset="utf-8"')
            self.end_headers()
            self.wfile.write(DESCRIPTION_XML.encode())
        elif '/dlna/' in self.path:
            xml_file = self.path.split('/')[-1]
            scpd = SCPD_XML.get(xml_file, '')
            self.send_response(200)
            self.send_header('Content-Type', 'text/xml; charset="utf-8"')
            self.end_headers()
            self.wfile.write(scpd.encode())
        else:
            self.send_response(404); self.end_headers()
    
    def do_POST(self):
        content_len = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(content_len)
        logger.info(f"POST {self.path} (len={content_len})")
        
        if '/action' in self.path:
            # /AVTransport/action、/RenderingControl/action、/ConnectionManager/action
            service = self.path.strip('/').split('/')[0]
            if service not in ('AVTransport', 'RenderingControl', 'ConnectionManager'):
                service = 'AVTransport'
            response = handle_soap_action(body.decode(), service)
            self.send_response(200)
            self.send_header('Content-Type', 'text/xml; charset="utf-8"')
            self.send_header('EXT', '')
            self.end_headers()
            self.wfile.write(response.encode())
        else:
            self.send_response(404); self.end_headers()

    # ─── UPnP 事件订阅（接受订阅但不推送 LastChange，客户端轮询即可）───
    def do_SUBSCRIBE(self):
        sid = self.headers.get('SID') or f'uuid:{uuid.uuid4()}'
        self.send_response(200)
        self.send_header('SID', sid)
        self.send_header('TIMEOUT', self.headers.get('TIMEOUT', 'Second-1800'))
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_UNSUBSCRIBE(self):
        self.send_response(200)
        self.send_header('Content-Length', '0')
        self.end_headers()
    
    # ─── NVA SETUP 拦截 ─────────────────────
    def handle_one_request(self):
        """拦截 SETUP NVA/1.0，其余交给标准流程"""
        raw = self.rfile.readline(65537)
        if not raw:
            self.close_connection = True
            return
        
        requestline = raw.decode('iso-8859-1').rstrip('\r\n')
        self.requestline = requestline  # BaseHTTPRequestHandler 依赖此属性(log_request)
        
        # SETUP / RESTORE / STARTRESTORE → NVA 二进制帧模式
        # （RESTORE=恢复上次投屏会话，STARTRESTORE=边播边恢复；都按连接升级处理）
        if requestline.startswith(('SETUP', 'RESTORE', 'STARTRESTORE')):
            self._do_nva_setup(requestline)
            return
        
        # 否则走标准 HTTP 处理
        words = requestline.split()
        if len(words) >= 3:
            self.command, self.path, self.request_version = words
        elif len(words) == 2:
            self.command, self.path = words
            self.request_version = 'HTTP/0.9'
        else:
            self.close_connection = True; return
        
        # 解析标准 HTTP 头
        self.headers = {}
        while True:
            line = self.rfile.readline(65537).decode('iso-8859-1').rstrip('\r\n')
            if not line: break
            if ':' in line:
                k, v = line.split(':', 1)
                self.headers[k.strip()] = v.strip()
        
        # 分发
        mname = 'do_' + self.command
        if hasattr(self, mname):
            getattr(self, mname)()
        else:
            self.send_error(501, f"Unsupported method ({self.command})")
        self.wfile.flush()
    
    def _do_nva_setup(self, requestline):
        """处理 SETUP NVA/1.0 → 升级到 NVA 二进制帧长连接"""
        logger.info(f"SETUP: {requestline}")
        
        # 解析请求头（客户端会带 Session/UUID）
        headers = {}
        while True:
            line = self.rfile.readline(65537)
            if not line or line in (b'\r\n', b'\n'):
                break
            if b':' in line:
                k, v = line.split(b':', 1)
                headers[k.strip().decode('iso-8859-1').lower()] = v.strip().decode('iso-8859-1')
        session = headers.get('session', '')
        logger.info(f"  Session={session[-8:] if session else '(空)'} UUID={headers.get('uuid', '')[-8:]}")
        
        # 发送 200 响应（NVA 握手头：回显 Session + 设备 UUID + NvaVersion）
        resp = (
            "HTTP/1.1 200 OK\r\n"
            "Connection: keep-alive\r\n"
            "Server: BiliCast/1.0\r\n"
            f"Session: {session}\r\n"
            f"UUID: uuid:{UUID}\r\n"
            "NvaVersion: 1\r\n"
            "\r\n"
        )
        self.wfile.write(resp.encode())
        self.wfile.flush()
        
        # 转移连接：注册 fd 阻止框架关闭，socket 直接交给 NVA 线程
        self.server.nva_transferred.add(self.connection.fileno())
        sock = self.connection
        self.close_connection = True
        threading.Thread(target=handle_nva_session, args=(sock, self.client_address), daemon=True).start()

# ─── SOAP 处理 ─────────────────────────────────
def _fmt_time(seconds) -> str:
    """秒 → HH:MM:SS（DLNA 时间格式）"""
    seconds = max(0, int(seconds))
    return f'{seconds // 3600:02d}:{(seconds % 3600) // 60:02d}:{seconds % 60:02d}'


def _didl_metadata() -> str:
    """构造 DIDL-Lite 元数据（DLNA TrackMetaData），含标题与分辨率（实际播放画质）"""
    from xml.sax.saxutils import escape
    title = escape(CURRENT_TITLE or 'Bilibili')
    uri = escape(CURRENT_URI)
    # 分辨率按实际画质上报（curQn: 120=4K 125=8K 80=1080P 64=720P 32=480P）
    qn = (CURRENT_QN or {}).get('curQn', 0)
    res_map = {125: '7680x4320', 120: '3840x2160', 112: '1920x1080', 80: '1920x1080', 64: '1280x720', 32: '854x480'}
    res = res_map.get(qn, '1920x1080')
    return (f'<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" '
            f'xmlns:dc="http://purl.org/dc/elements/1.1/" '
            f'xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/" '
            f'xmlns:dlna="urn:schemas-dlna-org:metadata-1-0/">'
            f'<item id="0" parentID="0" restricted="1">'
            f'<dc:title>{title}</dc:title>'
            f'<res protocolInfo="http-get:*:video/mp4:DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01700000000000000000000000000000" '
            f'resolution="{res}">{uri}</res>'
            f'<upnp:class>object.item.videoItem</upnp:class>'
            f'</item></DIDL-Lite>')


def _parse_dlna_time(t: str) -> int:
    """HH:MM:SS → 秒"""
    try:
        parts = t.split(':')
        if len(parts) == 3:
            return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
        if len(parts) == 2:
            return int(parts[0]) * 60 + int(parts[1])
        return int(parts[0])
    except Exception:
        return 0


def handle_soap_action(body: str, service: str = 'AVTransport') -> str:
    try:
        root = ET.fromstring(body)
        soap_body = root.find('.//{http://schemas.xmlsoap.org/soap/envelope/}Body')
        if soap_body is None: return soap_response("")
        action_elem = list(soap_body)[0]
        action_name = action_elem.tag.split('}')[1]
        logger.info(f"SOAP[{service}]: {action_name}")

        # 响应必须使用请求所属服务的命名空间
        NS = f'urn:schemas-upnp-org:service:{service}:1'

        def arg(name):
            for child in action_elem:
                if child.tag.split('}')[-1] == name:
                    return (child.text or '').strip()
            return ''

        # SetAVTransportURI — 投屏入口（URL 带 nva_ext → aid/cid → 全画质直链）
        if action_name == 'SetAVTransportURI':
            uri = arg('CurrentURI')
            logger.info(f"  URL: {uri[:120]}...")
            global CURRENT_URI
            CURRENT_URI = uri
            if 'nva_ext' in uri:
                try:
                    parsed = urllib.parse.parse_qs(urllib.parse.urlparse(uri).query)
                    nva_ext = parsed.get('nva_ext', [''])[0]
                    info = json.loads(nva_ext).get('content', {})
                    aid, cid = info.get('aid', ''), info.get('cid', '')
                except Exception as e:
                    logger.error(f"nva_ext 解析失败: {e}")
                else:
                    logger.info(f"  ✅ nva_ext: aid={aid}, cid={cid}")
                    launch_biliplay(aid, cid)
            return soap_response(f'<u:SetAVTransportURIResponse xmlns:u="{NS}"/>')

        # GetPositionInfo — 进度查询（iPad 面板每秒轮询）
        elif action_name == 'GetPositionInfo':
            pos = mpv_get_prop('time-pos')
            duration = mpv_get_prop('duration')
            pos_s = float(pos) if pos is not None else 0.0
            dur_s = float(duration) if duration else 0.0
            from xml.sax.saxutils import escape
            meta = escape(_didl_metadata())
            return soap_response(f"""<u:GetPositionInfoResponse xmlns:u="{NS}">
              <Track>1</Track>
              <TrackDuration>{_fmt_time(dur_s)}</TrackDuration>
              <TrackMetaData>{meta}</TrackMetaData>
              <TrackURI>{escape(CURRENT_URI)}</TrackURI>
              <RelTime>{_fmt_time(pos_s)}</RelTime>
              <AbsTime>{_fmt_time(pos_s)}</AbsTime>
              <RelCount>2147483647</RelCount>
              <AbsCount>2147483647</AbsCount>
            </u:GetPositionInfoResponse>""")

        # GetTransportInfo — 播放状态查询（iPad 面板每秒轮询）
        elif action_name == 'GetTransportInfo':
            paused = mpv_get_prop('pause')
            pos = mpv_get_prop('time-pos')
            buffering = mpv_get_prop('paused-for-cache')
            if not _mpv_running():
                # 播放器已退出：有投屏记录报 STOPPED，否则无媒体
                state = 'STOPPED' if (CURRENT_URI or CURRENT_MPV_PID) else 'NO_MEDIA_PRESENT'
            elif paused:
                state = 'PAUSED_PLAYBACK'
            elif pos is None or buffering:
                # 已启动但还没拿到时长/正在缓冲 → 过渡态（手机端显示加载动画）
                state = 'TRANSITIONING'
            else:
                state = 'PLAYING'
            speed = mpv_get_prop('speed')
            if not isinstance(speed, (int, float)) or speed <= 0:
                speed = 1
            return soap_response(f"""<u:GetTransportInfoResponse xmlns:u="{NS}">
              <CurrentTransportState>{state}</CurrentTransportState>
              <CurrentTransportStatus>OK</CurrentTransportStatus>
              <CurrentSpeed>{speed:g}</CurrentSpeed>
            </u:GetTransportInfoResponse>""")

        # GetMediaInfo — 媒体信息（时长/标题）
        elif action_name == 'GetMediaInfo':
            duration = mpv_get_prop('duration')
            dur_s = float(duration) if duration else 0.0
            from xml.sax.saxutils import escape
            meta = escape(_didl_metadata())
            return soap_response(f"""<u:GetMediaInfoResponse xmlns:u="{NS}">
              <NrTracks>{1 if _mpv_running() else 0}</NrTracks>
              <MediaDuration>{_fmt_time(dur_s)}</MediaDuration>
              <CurrentURI>{escape(CURRENT_URI)}</CurrentURI>
              <CurrentURIMetaData>{meta}</CurrentURIMetaData>
              <NextURI></NextURI>
              <NextURIMetaData></NextURIMetaData>
              <PlayMedium>NETWORK</PlayMedium>
              <RecordMedium>NOT_IMPLEMENTED</RecordMedium>
              <WriteStatus>NOT_IMPLEMENTED</WriteStatus>
            </u:GetMediaInfoResponse>""")

        # ─── 能力/连接查询 ─────────────────────
        elif action_name == 'GetTransportSettings':
            return soap_response(f"""<u:GetTransportSettingsResponse xmlns:u="{NS}">
              <PlayMode>NORMAL</PlayMode>
              <RecQualityMode>NOT_IMPLEMENTED</RecQualityMode>
            </u:GetTransportSettingsResponse>""")
        elif action_name == 'GetDeviceCapabilities':
            return soap_response(f"""<u:GetDeviceCapabilitiesResponse xmlns:u="{NS}">
              <PlayMedia>NETWORK</PlayMedia>
              <RecMedia>NOT_IMPLEMENTED</RecMedia>
              <RecQualityModes>NOT_IMPLEMENTED</RecQualityModes>
            </u:GetDeviceCapabilitiesResponse>""")
        elif action_name == 'GetCurrentTransportActions':
            return soap_response(f"""<u:GetCurrentTransportActionsResponse xmlns:u="{NS}">
              <Actions>Play,Pause,Stop,Seek</Actions>
            </u:GetCurrentTransportActionsResponse>""")
        elif action_name == 'GetProtocolInfo':
            return soap_response(f"""<u:GetProtocolInfoResponse xmlns:u="{NS}">
              <Source></Source><Sink>{PROTOCOL_SINK}</Sink>
            </u:GetProtocolInfoResponse>""")
        elif action_name == 'GetCurrentConnectionIDs':
            return soap_response(f"""<u:GetCurrentConnectionIDsResponse xmlns:u="{NS}">
              <ConnectionIDs>0</ConnectionIDs>
            </u:GetCurrentConnectionIDsResponse>""")
        elif action_name == 'GetCurrentConnectionInfo':
            return soap_response(f"""<u:GetCurrentConnectionInfoResponse xmlns:u="{NS}">
              <RcsID>0</RcsID><AVTransportID>0</AVTransportID>
              <ProtocolInfo></ProtocolInfo><PeerConnectionManager></PeerConnectionManager>
              <PeerConnectionID>-1</PeerConnectionID><Direction>Input</Direction><Status>OK</Status>
            </u:GetCurrentConnectionInfoResponse>""")

        # ─── 音量 / 静音（RenderingControl，映射 mpv）───
        elif action_name == 'GetVolume':
            return soap_response(f"""<u:GetVolumeResponse xmlns:u="{NS}">
              <CurrentVolume>{_get_mpv_volume()}</CurrentVolume>
            </u:GetVolumeResponse>""")
        elif action_name == 'SetVolume':
            try:
                _set_mpv_volume(int(float(arg('DesiredVolume'))))
            except (TypeError, ValueError):
                pass
            return soap_response(f'<u:SetVolumeResponse xmlns:u="{NS}"/>')
        elif action_name == 'GetMute':
            return soap_response(f"""<u:GetMuteResponse xmlns:u="{NS}">
              <CurrentMute>{1 if mpv_get_prop('mute') else 0}</CurrentMute>
            </u:GetMuteResponse>""")
        elif action_name == 'SetMute':
            mute = arg('DesiredMute').lower() in ('1', 'true', 'yes')
            mpv_control('set', 'mute', 'yes' if mute else 'no')
            return soap_response(f'<u:SetMuteResponse xmlns:u="{NS}"/>')

        # Play / Pause / Stop / Seek — 控制命令（映射 mpv）
        elif action_name == 'Play':
            speed = arg('Speed')
            if speed:
                try:
                    sp = float(speed)
                    if sp > 0 and abs(sp - 1.0) > 1e-6:
                        logger.info(f"  倍速: {sp:g}x")
                        mpv_control('set', 'speed', f'{sp:g}')
                except ValueError:
                    pass
            mpv_control('set', 'pause', 'no')
            return soap_response(f'<u:PlayResponse xmlns:u="{NS}"/>')
        elif action_name == 'Pause':
            mpv_control('set', 'pause', 'yes')
            return soap_response(f'<u:PauseResponse xmlns:u="{NS}"/>')
        elif action_name == 'Stop':
            mpv_control('quit')
            return soap_response(f'<u:StopResponse xmlns:u="{NS}"/>')
        elif action_name == 'Seek':
            target = arg('Target')
            ts = _parse_dlna_time(target)
            logger.info(f"  Seek: {target} -> {ts}s")
            mpv_control('seek', ts, 'absolute')
            return soap_response(f'<u:SeekResponse xmlns:u="{NS}"/>')

        # GetAppInfo — NVA 协议握手（保留，兼容走 NVA 通道的客户端）
        elif action_name == 'GetAppInfo':
            return soap_response("""
            <u:GetAppInfoResponse xmlns:u="urn:app-bilibili-com:service:NirvanaControl:3">
              <PackageName>com.xiaodianshi.tv.yst</PackageName>
              <AppKey>0000000000000000</AppKey>
              <Signature>0000000000000000</Signature>
              <CurrentSignedIn>1</CurrentSignedIn>
            </u:GetAppInfoResponse>""")

        return soap_response("")
    except Exception as e:
        logger.error(f"SOAP error: {e}")
        return soap_response("")

def soap_response(inner: str) -> str:
    return f"""<?xml version="1.0"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"
            s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">
  <s:Body>{inner}</s:Body>
</s:Envelope>"""

# ─── SCPD ──────────────────────────────────────
_scpd_root = ET.parse(HERE / 'SCDP.xml').getroot()
SCPD_XML = {}
for _svc in _scpd_root.findall('service'):
    _name = _svc.get('name')
    _scpd_elem = _svc.find('{*}scpd')
    if _name and _scpd_elem is not None:
        SCPD_XML[_name] = ET.tostring(_scpd_elem, encoding='unicode')

# ─── 启动 ──────────────────────────────────────
def main():
    # 播放器依赖检查：没有 mpv 时投屏能收到但无法播放，提前给出明确提示
    if not _find_mpv():
        logger.warning("未在 PATH 中找到 mpv，投屏将无法播放。"
                       + ("Windows 可执行: winget install shinchiro.mpv"
                          if IS_WIN else "请用系统包管理器安装 mpv"))
    # 启动 SSDP 响应 + 主动 NOTIFY 广播
    threading.Thread(target=ssdp_responder, daemon=True).start()
    threading.Thread(target=ssdp_notify_loop, daemon=True).start()
    # 播放状态上报线程（推送给 iPad 进度条/播放按钮）
    threading.Thread(target=status_pusher_loop, daemon=True).start()

    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), DLNAHandler)
    logger.info(f"DLNA 服务: http://{LOCAL_IP}:{LISTEN_PORT}")
    logger.info(f"设备名: {FRIENDLY_NAME}")
    logger.info("=" * 50)
    logger.info("等待投屏...")
    logger.info("=" * 50)
    
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("退出")
        ssdp_byebye()
        server.shutdown()

if __name__ == '__main__':
    main()
