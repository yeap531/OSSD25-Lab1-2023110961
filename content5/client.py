"""SR 协议双向传输客户端 - 实验内容5：Selective Repeat

客户端功能：
1. 上传文件到服务器：upload <本地文件路径> <远程文件名>
2. 下载服务器文件：download <远程文件名> <本地文件路径>
3. 退出：quit

使用示例：
    python3 client.py --port 9003
    > upload client_files/test.txt uploaded.txt
    > download server_file.txt downloaded.txt
    > quit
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
    parser = argparse.ArgumentParser(description="Bidirectional SR file transfer client")
    parser.add_argument("--host", default="127.0.0.1", help="server address")
    parser.add_argument("--port", type=int, default=9003, help="server port")
    parser.add_argument("--window", type=int, default=4, help="SR window size")
    parser.add_argument("--segment", type=int, default=512, help="bytes per segment")
    parser.add_argument("--timeout", type=float, default=0.5, help="retransmission timeout")
    parser.add_argument("--storage", type=Path, default=Path("client_files"), help="file storage directory")
    return parser.parse_args()


def send_file(sock: socket.socket, filepath: Path, server_addr, args) -> bool:
    """使用 SR 协议发送文件
    
    与 GBN 的区别：
    1. 选择性重传：只重传超时的包
    2. 独立计时器：每个包独立超时
    3. 灵活窗口：收到任何 ACK 都更新状态
    """
    try:
        payload = filepath.read_bytes()
    except FileNotFoundError:
        log_event("CLIENT", f"File not found: {filepath}")
        return False

    segments = list(chunk_bytes(payload, args.segment)) or [b""]
    packets = [
        build_data_packet(idx, chunk, final=(idx == len(segments) - 1))
        for idx, chunk in enumerate(segments)
    ]

    log_event("CLIENT", f"[SR] Sending {filepath.name} ({len(payload)} bytes, {len(packets)} packets)")
    log_event("CLIENT", f"[SR] Window size = {args.window}")

    base = 0
    next_seq = 0
    total = len(packets)
    in_flight_times: dict[int, float] = {}
    acked: set[int] = set()

    while base < total:
        current_time = time.time()
        
        # SR 选择性重传：检查每个包是否超时
        for seq in range(base, min(next_seq, base + args.window)):
            if seq not in acked and seq in in_flight_times:
                if current_time - in_flight_times[seq] > args.timeout:
                    sock.sendto(packets[seq], server_addr)
                    in_flight_times[seq] = current_time
                    log_event("CLIENT", f"[SR] Timeout & Resend seq={seq} (selective)")

        # 发送新包
        while next_seq < total and next_seq < base + args.window:
            if next_seq not in acked:
                sock.sendto(packets[next_seq], server_addr)
                in_flight_times[next_seq] = current_time
                log_event("CLIENT", f"[SR] Send seq={next_seq} [window: {base}..{base+args.window-1}]")
            next_seq += 1

        # 接收 ACK
        sock.settimeout(0.1)
        try:
            data, _ = sock.recvfrom(4096)
        except socket.timeout:
            continue

        try:
            ack_seq = parse_ack_packet(data)
        except ValueError:
            continue

        # SR：接收窗口内的任何 ACK
        if base <= ack_seq < base + args.window:
            if ack_seq not in acked:
                acked.add(ack_seq)
                rtt = current_time - in_flight_times.get(ack_seq, current_time)
                log_event("CLIENT", f"[SR] ACK seq={ack_seq} (RTT={rtt:.3f}s)")
                
                # 窗口滑动
                old_base = base
                while base < total and base in acked:
                    base += 1
                
                if base != old_base:
                    log_event("CLIENT", f"[SR] Window slides: {old_base} -> {base}")
        else:
            log_event("CLIENT", f"[SR] ACK seq={ack_seq} out of window [{base}..{base+args.window-1}]")

    sock.sendto(b"DONE", server_addr)
    log_event("CLIENT", f"[SR] Completed sending {filepath.name}")
    return True


def receive_file(sock: socket.socket, filepath: Path, server_addr, args) -> bool:
    """使用 SR 协议接收文件
    
    SR 接收端特性：
    1. 缓存所有乱序到达的包
    2. 对每个包立即发送 ACK
    3. 按序写入文件
    """
    log_event("CLIENT", f"[SR] Receiving file to {filepath}")

    expected_seq = 0
    final_seq = None
    buffer: dict[int, bytes] = {}
    received_final = False

    with filepath.open("wb") as dest:
        while True:
            try:
                packet, _ = sock.recvfrom(65535)
            except socket.timeout:
                continue

            if packet == b"DONE" and received_final and expected_seq == final_seq + 1:
                log_event("CLIENT", f"[SR] Completed receiving {filepath.name}")
                return True

            try:
                seq, final, payload = parse_data_packet(packet)
            except ValueError:
                continue

            if final:
                final_seq = seq
                received_final = True

            # SR：立即 ACK 每个收到的包
            sock.sendto(build_ack_packet(seq), server_addr)
            
            if seq == expected_seq:
                dest.write(payload)
                dest.flush()
                log_event("CLIENT", f"[SR] Received seq={seq} (in-order), ACK sent")
                expected_seq += 1
                
                # 检查缓冲区
                while expected_seq in buffer:
                    dest.write(buffer[expected_seq])
                    dest.flush()
                    log_event("CLIENT", f"[SR] Write buffered seq={expected_seq}")
                    buffer.pop(expected_seq)
                    expected_seq += 1
                    
            elif seq > expected_seq:
                if seq not in buffer:
                    buffer[seq] = payload
                    log_event("CLIENT", f"[SR] Received seq={seq} (out-of-order, exp={expected_seq}), buffered & ACK sent")
                else:
                    log_event("CLIENT", f"[SR] Duplicate seq={seq}, re-ACK")
            else:
                log_event("CLIENT", f"[SR] Old seq={seq} (exp={expected_seq}), re-ACK")

            if received_final and expected_seq == final_seq + 1:
                for _ in range(2):
                    sock.sendto(build_ack_packet(final_seq), server_addr)
                
                wait_start = time.time()
                sock.settimeout(0.5)
                while time.time() - wait_start < 3.0:
                    try:
                        packet, _ = sock.recvfrom(4096)
                        if packet == b"DONE":
                            log_event("CLIENT", f"[SR] Completed receiving {filepath.name}")
                            return True
                    except socket.timeout:
                        sock.sendto(build_ack_packet(final_seq), server_addr)
                        continue
                log_event("CLIENT", f"[SR] Completed (timeout waiting DONE)")
                return True

    return False


def main() -> None:
    args = parse_args()
    args.storage.mkdir(exist_ok=True)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(args.timeout)
    server_addr = (args.host, args.port)

    log_event("CLIENT", f"Connected to SR server {args.host}:{args.port}")
    log_event("CLIENT", f"Storage directory: {args.storage.absolute()}")
    log_event("CLIENT", f"Window size: {args.window}")
    print("\nSR 协议双向文件传输客户端命令：")
    print("  upload <本地文件路径> <远程文件名>")
    print("  download <远程文件名> <本地文件路径>")
    print("  quit\n")

    try:
        while True:
            try:
                command = input("> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break

            if not command:
                continue

            if command == "quit":
                break

            parts = command.split(maxsplit=2)
            if len(parts) < 2:
                print("错误：命令格式不正确")
                continue

            cmd_type = parts[0].lower()

            if cmd_type == "upload":
                if len(parts) != 3:
                    print("用法: upload <本地文件路径> <远程文件名>")
                    continue
                local_path = Path(parts[1])
                remote_name = parts[2]

                sock.sendto(f"UPLOAD:{remote_name}".encode("utf-8"), server_addr)
                try:
                    response, _ = sock.recvfrom(4096)
                except socket.timeout:
                    log_event("CLIENT", "Server not responding")
                    continue

                if response == b"READY":
                    send_file(sock, local_path, server_addr, args)
                else:
                    log_event("CLIENT", f"Server error: {response.decode('utf-8', 'ignore')}")

            elif cmd_type == "download":
                if len(parts) != 3:
                    print("用法: download <远程文件名> <本地文件路径>")
                    continue
                remote_name = parts[1]
                local_path = args.storage / parts[2]

                sock.sendto(f"DOWNLOAD:{remote_name}".encode("utf-8"), server_addr)
                try:
                    response, _ = sock.recvfrom(4096)
                except socket.timeout:
                    log_event("CLIENT", "Server not responding")
                    continue

                if response == b"READY":
                    receive_file(sock, local_path, server_addr, args)
                elif response.startswith(b"ERROR:"):
                    log_event("CLIENT", response.decode("utf-8", "ignore"))
                else:
                    log_event("CLIENT", f"Unknown response: {response}")

            else:
                print(f"未知命令: {cmd_type}")

    except KeyboardInterrupt:
        print("\nClient stopped by user")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
