"""SR 协议双向传输服务器 - 实验内容5：Selective Repeat

SR 协议与 GBN 的主要区别：
1. 选择性重传：只重传超时的特定数据包，而不是整个窗口
2. 独立计时器：每个数据包有独立的超时计时器
3. 窗口管理：发送窗口可以在收到乱序ACK时移动

使用方法：
    python3 server.py --port 9003 --storage server_files
"""
from __future__ import annotations

import argparse
import socket
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.append(str(ROOT))

from utils import (  # noqa: E402
    build_ack_packet,
    build_data_packet,
    chunk_bytes,
    log_event,
    parse_ack_packet,
    parse_data_packet,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bidirectional SR file transfer server")
    parser.add_argument("--host", default="127.0.0.1", help="local bind address")
    parser.add_argument("--port", type=int, default=9003, help="local bind port")
    parser.add_argument("--window", type=int, default=4, help="SR window size")
    parser.add_argument("--segment", type=int, default=512, help="bytes per segment")
    parser.add_argument("--timeout", type=float, default=0.5, help="retransmission timeout")
    parser.add_argument("--storage", type=Path, default=Path("server_files"), help="file storage directory")
    return parser.parse_args()


def send_file(sock: socket.socket, filepath: Path, client_addr, args) -> bool:
    """使用 SR 协议发送文件
    
    SR 关键特性：
    1. 每个包有独立的计时器（in_flight_times）
    2. 只重传超时的特定包，不重传整个窗口
    3. 收到 ACK 时标记该包已确认（acked）
    4. base 移动到第一个未确认的包
    """
    try:
        payload = filepath.read_bytes()
    except FileNotFoundError:
        log_event("SERVER", f"File not found: {filepath}")
        return False

    segments = list(chunk_bytes(payload, args.segment)) or [b""]
    packets = [
        build_data_packet(idx, chunk, final=(idx == len(segments) - 1))
        for idx, chunk in enumerate(segments)
    ]

    log_event("SERVER", f"[SR] Sending {filepath.name} ({len(payload)} bytes, {len(packets)} packets)")
    log_event("SERVER", f"[SR] Window size = {args.window}")

    base = 0
    next_seq = 0
    total = len(packets)
    
    # SR 特性：独立跟踪每个包的状态
    in_flight_times: dict[int, float] = {}  # 每个包的发送时间
    acked: set[int] = set()  # 已确认的包集合

    while base < total:
        current_time = time.time()
        
        # SR 特性1：检查窗口内每个包是否超时（而不是只检查 base）
        for seq in range(base, min(next_seq, base + args.window)):
            if seq not in acked and seq in in_flight_times:
                if current_time - in_flight_times[seq] > args.timeout:
                    # SR 选择性重传：只重传这一个超时的包
                    sock.sendto(packets[seq], client_addr)
                    in_flight_times[seq] = current_time
                    log_event("SERVER", f"[SR] Timeout & Resend seq={seq} (selective)")

        # 发送窗口内的新包
        while next_seq < total and next_seq < base + args.window:
            if next_seq not in acked:
                sock.sendto(packets[next_seq], client_addr)
                in_flight_times[next_seq] = current_time
                log_event("SERVER", f"[SR] Send seq={next_seq} [window: {base}..{base+args.window-1}]")
            next_seq += 1

        # 接收 ACK
        sock.settimeout(0.1)  # 短超时以便快速检查重传
        try:
            data, _ = sock.recvfrom(4096)
        except socket.timeout:
            continue

        try:
            ack_seq = parse_ack_packet(data)
        except ValueError:
            continue

        # SR 特性2：收到任何窗口内的 ACK 都标记为已确认
        if base <= ack_seq < base + args.window:
            if ack_seq not in acked:
                acked.add(ack_seq)
                rtt = current_time - in_flight_times.get(ack_seq, current_time)
                log_event("SERVER", f"[SR] ACK seq={ack_seq} (RTT={rtt:.3f}s)")
                
                # SR 特性3：窗口滑动到第一个未确认的包
                old_base = base
                while base < total and base in acked:
                    base += 1
                
                if base != old_base:
                    log_event("SERVER", f"[SR] Window slides: {old_base} -> {base}")
        else:
            log_event("SERVER", f"[SR] ACK seq={ack_seq} out of window [{base}..{base+args.window-1}]")

    sock.sendto(b"DONE", client_addr)
    log_event("SERVER", f"[SR] Completed sending {filepath.name}")
    return True


def receive_file(sock: socket.socket, filepath: Path, client_addr, args) -> bool:
    """使用 SR 协议接收文件
    
    SR 接收端特性：
    1. 缓存乱序到达的包（buffer）
    2. 对每个收到的包都发送独立 ACK
    3. 按序写入文件
    """
    log_event("SERVER", f"[SR] Receiving file to {filepath}")

    expected_seq = 0
    final_seq = None
    
    # SR 特性：使用缓冲区存储乱序到达的包
    buffer: dict[int, bytes] = {}  # {seq: payload}
    received_final = False

    with filepath.open("wb") as dest:
        while True:
            try:
                packet, _ = sock.recvfrom(65535)
            except socket.timeout:
                # SR：超时时不需要重发 ACK，因为发送端会自动重传
                continue

            if packet == b"DONE" and received_final and expected_seq == final_seq + 1:
                log_event("SERVER", f"[SR] Completed receiving {filepath.name}")
                return True

            try:
                seq, final, payload = parse_data_packet(packet)
            except ValueError:
                continue

            if final:
                final_seq = seq
                received_final = True

            # SR 特性1：对收到的每个包都发送 ACK（无论是否按序）
            sock.sendto(build_ack_packet(seq), client_addr)
            
            if seq == expected_seq:
                # 按序到达，直接写入
                dest.write(payload)
                dest.flush()
                log_event("SERVER", f"[SR] Received seq={seq} (in-order), ACK sent")
                expected_seq += 1
                
                # SR 特性2：检查缓冲区中是否有后续的连续包
                while expected_seq in buffer:
                    dest.write(buffer[expected_seq])
                    dest.flush()
                    log_event("SERVER", f"[SR] Write buffered seq={expected_seq}")
                    buffer.pop(expected_seq)
                    expected_seq += 1
                    
            elif seq > expected_seq:
                # SR 特性3：乱序到达，缓存起来
                if seq not in buffer:
                    buffer[seq] = payload
                    log_event("SERVER", f"[SR] Received seq={seq} (out-of-order, exp={expected_seq}), buffered & ACK sent")
                else:
                    log_event("SERVER", f"[SR] Duplicate seq={seq}, re-ACK")
            else:
                # 已接收过的包，重发 ACK
                log_event("SERVER", f"[SR] Old seq={seq} (exp={expected_seq}), re-ACK")

            # 收到所有包后等待 DONE
            if received_final and expected_seq == final_seq + 1:
                # 多次发送最后的 ACK
                for _ in range(2):
                    sock.sendto(build_ack_packet(final_seq), client_addr)
                
                wait_start = time.time()
                sock.settimeout(0.5)
                while time.time() - wait_start < 3.0:
                    try:
                        packet, _ = sock.recvfrom(4096)
                        if packet == b"DONE":
                            log_event("SERVER", f"[SR] Completed receiving {filepath.name}")
                            return True
                    except socket.timeout:
                        sock.sendto(build_ack_packet(final_seq), client_addr)
                        continue
                log_event("SERVER", f"[SR] Completed (timeout waiting DONE)")
                return True

    return False


def main() -> None:
    args = parse_args()
    args.storage.mkdir(exist_ok=True)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((args.host, args.port))
    sock.settimeout(args.timeout)
    log_event("SERVER", f"SR protocol server listening on {args.host}:{args.port}")
    log_event("SERVER", f"Storage directory: {args.storage.absolute()}")
    log_event("SERVER", f"Window size: {args.window}")

    try:
        while True:
            try:
                data, client_addr = sock.recvfrom(4096)
            except socket.timeout:
                continue

            msg = data.decode("utf-8", "ignore")
            log_event("SERVER", f"Command from {client_addr}: {msg}")

            if msg.startswith("UPLOAD:"):
                filename = msg.split(":", 1)[1]
                filepath = args.storage / filename
                sock.sendto(b"READY", client_addr)
                receive_file(sock, filepath, client_addr, args)

            elif msg.startswith("DOWNLOAD:"):
                filename = msg.split(":", 1)[1]
                filepath = args.storage / filename
                if filepath.exists():
                    sock.sendto(b"READY", client_addr)
                    send_file(sock, filepath, client_addr, args)
                else:
                    sock.sendto(b"ERROR:File not found", client_addr)
                    log_event("SERVER", f"File not found: {filename}")

            else:
                log_event("SERVER", f"Unknown command: {msg}")

    except KeyboardInterrupt:
        log_event("SERVER", "Server stopped by user")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
