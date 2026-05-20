#!/usr/bin/env python3
import socket
import hashlib
import base64
import json
import threading
import struct
import ssl
from urllib.parse import urlparse, parse_qs

MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

rooms = {}
rooms_lock = threading.Lock()


def compute_accept_key(key):
    combined = key + MAGIC_GUID
    sha1 = hashlib.sha1(combined.encode('utf-8')).digest()
    return base64.b64encode(sha1).decode('utf-8')


def recv_http_request(conn):
    data = b''
    while True:
        chunk = conn.recv(4096)
        if not chunk:
            break
        data += chunk
        if b'\r\n\r\n' in data:
            break
    return data.decode('utf-8', errors='replace')


def parse_http_headers(request):
    lines = request.split('\r\n')
    first_line = lines[0]
    headers = {}
    for line in lines[1:]:
        if not line:
            break
        if ':' in line:
            key, value = line.split(':', 1)
            headers[key.strip()] = value.strip()
    return first_line, headers


def send_http_response(conn, status, headers, body=b''):
    response = f"HTTP/1.1 {status}\r\n"
    for key, value in headers.items():
        response += f"{key}: {value}\r\n"
    response += "\r\n"
    conn.sendall(response.encode('utf-8') + body)


def parse_ws_frame(data):
    if len(data) < 2:
        return None, None, None
    first_byte = data[0]
    fin = (first_byte & 0x80) != 0
    opcode = first_byte & 0x0F
    second_byte = data[1]
    masked = (second_byte & 0x80) != 0
    payload_len = second_byte & 0x7F
    offset = 2
    if payload_len == 126:
        if len(data) < 4:
            return None, None, None
        payload_len = struct.unpack('!H', data[2:4])[0]
        offset = 4
    elif payload_len == 127:
        if len(data) < 10:
            return None, None, None
        payload_len = struct.unpack('!Q', data[2:10])[0]
        offset = 10
    if masked:
        if len(data) < offset + 4:
            return None, None, None
        mask_key = data[offset:offset + 4]
        offset += 4
    total_len = offset + payload_len
    if len(data) < total_len:
        return None, None, None
    payload = data[offset:total_len]
    if masked:
        payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    return fin, opcode, payload, data[total_len:]


def build_ws_frame(payload, opcode=1, fin=True):
    if isinstance(payload, str):
        payload = payload.encode('utf-8')
    frame = bytearray()
    first_byte = 0
    if fin:
        first_byte |= 0x80
    first_byte |= opcode
    frame.append(first_byte)
    payload_len = len(payload)
    if payload_len < 126:
        frame.append(payload_len)
    elif payload_len < 65536:
        frame.append(126)
        frame.extend(struct.pack('!H', payload_len))
    else:
        frame.append(127)
        frame.extend(struct.pack('!Q', payload_len))
    frame.extend(payload)
    return bytes(frame)


def send_ws_message(conn, message):
    frame = build_ws_frame(message)
    try:
        conn.sendall(frame)
    except Exception:
        pass


def recv_ws_message(conn):
    data = b''
    fragment_buffer = bytearray()
    fragmented_opcode = None
    while True:
        try:
            chunk = conn.recv(4096)
            if not chunk:
                return None
            data += chunk
            while True:
                result = parse_ws_frame(data)
                if result is None:
                    break
                fin, opcode, payload, remaining = result
                data = remaining
                if opcode == 0x08:
                    return None
                if not fin:
                    if opcode != 0x00:
                        fragmented_opcode = opcode
                    fragment_buffer.extend(payload)
                else:
                    if opcode == 0x00:
                        fragment_buffer.extend(payload)
                        full_payload = bytes(fragment_buffer)
                        fragment_buffer = bytearray()
                        opcode = fragmented_opcode
                        fragmented_opcode = None
                    else:
                        full_payload = payload
                    if opcode == 0x01 or opcode == 0x02:
                        return full_payload.decode('utf-8', errors='replace')
        except Exception:
            return None


def handle_client(conn, addr):
    print(f"New connection from {addr}")
    try:
        request = recv_http_request(conn)
        if not request:
            conn.close()
            return
        first_line, headers = parse_http_headers(request)
        if 'GET' not in first_line:
            send_http_response(conn, '400 Bad Request', {})
            conn.close()
            return
        upgrade = headers.get('Upgrade', '').lower()
        connection = headers.get('Connection', '').lower()
        ws_key = headers.get('Sec-WebSocket-Key', '')
        ws_version = headers.get('Sec-WebSocket-Version', '')
        if upgrade != 'websocket' or 'upgrade' not in connection or not ws_key or ws_version != '13':
            send_http_response(conn, '400 Bad Request', {})
            conn.close()
            return
        accept_key = compute_accept_key(ws_key)
        response_headers = {
            'Upgrade': 'websocket',
            'Connection': 'Upgrade',
            'Sec-WebSocket-Accept': accept_key
        }
        send_http_response(conn, '101 Switching Protocols', response_headers)
        path = first_line.split(' ')[1]
        parsed = urlparse(path)
        query = parse_qs(parsed.query)
        room = query.get('room', [''])[0]
        if not room:
            send_ws_message(conn, json.dumps({'type': 'error', 'message': 'Room required'}))
            conn.close()
            return
        with rooms_lock:
            if room not in rooms:
                rooms[room] = {'sender': None, 'receiver': None, 'role': 'sender'}
            if rooms[room]['sender'] is None:
                role = 'sender'
                rooms[room]['sender'] = conn
            elif rooms[room]['receiver'] is None:
                role = 'receiver'
                rooms[room]['receiver'] = conn
                other = rooms[room]['sender']
                if other:
                    send_ws_message(other, json.dumps({'type': 'peer_connected'}))
            else:
                send_ws_message(conn, json.dumps({'type': 'error', 'message': 'Room full'}))
                conn.close()
                return
        print(f"Client {addr} joined room {room} as {role}")
        while True:
            msg = recv_ws_message(conn)
            if msg is None:
                break
            try:
                data = json.loads(msg)
            except json.JSONDecodeError:
                continue
            with rooms_lock:
                room_data = rooms.get(room)
                if not room_data:
                    break
                target = None
                if role == 'sender' and room_data['receiver']:
                    target = room_data['receiver']
                elif role == 'receiver' and room_data['sender']:
                    target = room_data['sender']
            if target:
                send_ws_message(target, msg)
    finally:
        print(f"Client {addr} disconnected")
        with rooms_lock:
            if room in rooms:
                if role == 'sender':
                    rooms[room]['sender'] = None
                    other = rooms[room]['receiver']
                else:
                    rooms[room]['receiver'] = None
                    other = rooms[room]['sender']
                if other:
                    send_ws_message(other, json.dumps({'type': 'peer_disconnected'}))
                if rooms[room]['sender'] is None and rooms[room]['receiver'] is None:
                    del rooms[room]
        try:
            conn.close()
        except Exception:
            pass


def main():
    host = '0.0.0.0'
    port = 8765
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((host, port))
    server_sock.listen(32)
    print(f"Signaling server running on ws://{host}:{port}")
    try:
        while True:
            conn, addr = server_sock.accept()
            thread = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            thread.start()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server_sock.close()


if __name__ == '__main__':
    main()
