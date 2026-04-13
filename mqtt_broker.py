"""
mqtt_broker.py
MQTT broker thuần socket TCP — không asyncio, không hbmqtt/amqtt.
Tương thích Windows + Python 3.12 + gevent.
"""

import socket
import threading
import struct
import time
import logging

logging.basicConfig(level=logging.WARNING)

_clients = {}
_lock    = threading.Lock()


def _encode_remaining(n):
    buf = []
    while True:
        byte = n % 128
        n //= 128
        if n > 0:
            byte |= 0x80
        buf.append(byte)
        if n == 0:
            break
    return bytes(buf)


def _read_utf8(data, offset):
    length = struct.unpack('!H', data[offset:offset+2])[0]
    return data[offset+2:offset+2+length].decode('utf-8', errors='replace'), offset+2+length


def _send_connack(conn):
    conn.sendall(b'\x20\x02\x00\x00')


def _send_suback(conn, packet_id, return_codes):
    payload = struct.pack('!H', packet_id) + bytes(return_codes)
    conn.sendall(b'\x90' + _encode_remaining(len(payload)) + payload)


def _send_pingresp(conn):
    conn.sendall(b'\xd0\x00')


def _build_publish(topic, payload_bytes):
    topic_bytes = topic.encode('utf-8')
    body        = struct.pack('!H', len(topic_bytes)) + topic_bytes + payload_bytes
    return b'\x30' + _encode_remaining(len(body)) + body


def _recv_exact(conn, n):
    buf = b''
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("disconnected")
        buf += chunk
    return buf


def _handle_client(conn, addr):
    with _lock:
        _clients[conn] = {'topics': set()}
    try:
        while True:
            header = _recv_exact(conn, 1)
            ptype  = (header[0] & 0xF0) >> 4

            rem, mult = 0, 1
            while True:
                b = _recv_exact(conn, 1)[0]
                rem  += (b & 0x7F) * mult
                mult *= 128
                if not (b & 0x80):
                    break

            data = _recv_exact(conn, rem) if rem > 0 else b''

            if ptype == 1:       # CONNECT
                _send_connack(conn)

            elif ptype == 3:     # PUBLISH
                qos             = (header[0] & 0x06) >> 1
                topic, offset   = _read_utf8(data, 0)
                if qos > 0:
                    offset += 2
                payload_bytes   = data[offset:]
                pkt             = _build_publish(topic, payload_bytes)
                with _lock:
                    targets = [c for c, info in _clients.items()
                               if c != conn and _matches(topic, info['topics'])]
                for c in targets:
                    try:
                        c.sendall(pkt)
                    except Exception:
                        pass

            elif ptype == 8:     # SUBSCRIBE
                packet_id = struct.unpack('!H', data[0:2])[0]
                offset, codes = 2, []
                while offset < len(data):
                    tf, offset = _read_utf8(data, offset)
                    offset += 1  # QoS byte
                    with _lock:
                        _clients[conn]['topics'].add(tf)
                    codes.append(0)
                _send_suback(conn, packet_id, codes)

            elif ptype == 12:    # PINGREQ
                _send_pingresp(conn)

            elif ptype == 14:    # DISCONNECT
                break

    except Exception:
        pass
    finally:
        with _lock:
            _clients.pop(conn, None)
        try:
            conn.close()
        except Exception:
            pass


def _matches(topic, subs):
    for s in subs:
        if s == topic or s == '#':
            return True
        if s.endswith('/#') and topic.startswith(s[:-2]):
            return True
        tp, sp = topic.split('/'), s.split('/')
        if len(tp) == len(sp) and all(a == b or b == '+' for a, b in zip(tp, sp)):
            return True
    return False


_server_sock = None


def _run_server():
    global _server_sock
    _server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    _server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        _server_sock.bind(('0.0.0.0', 1883))
        _server_sock.listen(50)
        print("[MQTT Broker] Đang chạy tại port 1883 ✓")
        while True:
            try:
                conn, addr = _server_sock.accept()
                threading.Thread(target=_handle_client, args=(conn, addr), daemon=True).start()
            except OSError:
                break
    except OSError as e:
        print(f"[MQTT Broker] Lỗi bind port 1883: {e}")


def start():
    threading.Thread(target=_run_server, daemon=True).start()
    time.sleep(1.0)
    print("[MQTT Broker] Sẵn sàng nhận kết nối.")


if __name__ == "__main__":
    _run_server()