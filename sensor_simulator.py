"""
sensor_simulator.py -
"""

import paho.mqtt.client as mqtt
import json
import time
import random
import threading
from datetime import datetime

BROKER   = 'localhost'
PORT     = 1883
INTERVAL = 2

TOPICS = {
    'vitals': 'hospital/patient/vitals',
    'alert':  'hospital/patient/alert',
}


PATIENT = {
    'id': 'PT002',
    'name': 'Trần Thị Bình',
    'age': 52,
    'room': 'ICU-02',
    'condition': 'Suy hô hấp nhẹ',
    'baseline': {
        'heart_rate':        80,
        'systolic_bp':      118,
        'diastolic_bp':      75,
        'spo2':            95.0,
        'temperature':     37.1,
        'respiratory_rate': 18,
    }
}

THRESHOLDS = {
    'heart_rate':        {'warn': (60, 100),  'crit': (50, 120)},
    'systolic_bp':       {'warn': (90, 130),  'crit': (80, 160)},
    'diastolic_bp':      {'warn': (60, 85),   'crit': (50, 100)},
    'spo2':              {'warn': (95, 100),  'crit': (90, 100)},
    'temperature':       {'warn': (36.1, 37.2), 'crit': (35, 39)},
    'respiratory_rate':  {'warn': (12, 20),   'crit': (8, 30)},
}

class SimState:
    def __init__(self):
        self.mode    = 'normal'
        self.running = True
        self.tick    = 0
        self.auto_cycle_enabled = True
        self.manual_override_until = 0.0

sim = SimState()

def _clamp(v, lo, hi):
    return max(lo, min(hi, v))

_currents = dict(PATIENT['baseline'])

FAULT_TARGET = {
    'heart_rate': 132, 'systolic_bp': 158, 'diastolic_bp': 97,
    'spo2': 87.0, 'temperature': 39.0, 'respiratory_rate': 29,
}
NOISE_LEVEL = {
    'heart_rate': 1.5, 'systolic_bp': 1.2, 'diastolic_bp': 0.8,
    'spo2': 0.25, 'temperature': 0.04, 'respiratory_rate': 0.5,
}
BOUNDS = {
    'heart_rate':       (25, 200),
    'systolic_bp':      (60, 220),
    'diastolic_bp':     (30, 130),
    'spo2':             (70, 100),
    'temperature':      (34,  42),
    'respiratory_rate': (4,   50),
}

def generate_vitals():
    for key in _currents:
        lo, hi = BOUNDS[key]
        step   = NOISE_LEVEL[key]
        cur    = _currents[key]
        base   = PATIENT['baseline'][key]

        # Tốc độ thay đổi chỉ số khi có kịch bản
        if sim.mode == 'critical':
            target = FAULT_TARGET[key]
            drift  = (target - cur) * 0.4
        elif sim.mode == 'warning':
            target = (THRESHOLDS[key]['warn'][0] + THRESHOLDS[key]['warn'][1]) / 2
            if key == 'spo2':
                target = 93.5
            drift = (target - cur) * 0.3
        elif sim.mode == 'recover':
            drift = (base - cur) * 0.3
        else:
            drift = (base - cur) * 0.05

        _currents[key] = _clamp(cur + drift + random.gauss(0, step), lo, hi)

    return {k: round(v, 1) for k, v in _currents.items()}

def evaluate_status(vitals):
    statuses = {}
    for key, val in vitals.items():
        th = THRESHOLDS.get(key)
        if not th:
            statuses[key] = 'normal'
            continue
        c_lo, c_hi = th['crit']
        w_lo, w_hi = th['warn']
        if val < c_lo or val > c_hi:
            statuses[key] = 'critical'
        elif val < w_lo or val > w_hi:
            statuses[key] = 'warning'
        else:
            statuses[key] = 'normal'
    prio    = {'normal': 0, 'warning': 1, 'critical': 2}
    overall = max(statuses.values(), key=lambda s: prio[s])
    return statuses, overall

# ── MQTT CLIENT ─────────────────────────────────────────
client     = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="sensor_simulator")
_connected = False

def on_connect(c, userdata, flags, reason_code, properties):
    global _connected
    if reason_code == 0:
        _connected = True
        print("[Simulator] Kết nối MQTT broker thành công ✓")
        c.subscribe('hospital/control/mode')
    else:
        print(f"[Simulator] Lỗi kết nối: {reason_code}")

def on_message(c, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode())
        mode = payload.get('mode')
        if mode in ('normal', 'warning', 'critical', 'recover'):
            sim.mode = mode
            sim.manual_override_until = time.time() + 30
            print(f"[Simulator] Kịch bản thủ công → {mode.upper()} (khóa auto-cycle 30s)")

        if 'auto_cycle' in payload:
            sim.auto_cycle_enabled = bool(payload.get('auto_cycle'))
            print(f"[Simulator] Auto-cycle {'ON' if sim.auto_cycle_enabled else 'OFF'}")
    except Exception:
        pass

client.on_connect = on_connect
client.on_message = on_message

def publish_loop():
    while sim.running:
        sim.tick += 1

        vitals            = generate_vitals()
        statuses, overall = evaluate_status(vitals)

        client.publish(TOPICS['vitals'], json.dumps({
            'tick':         sim.tick,
            'timestamp':    datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'patient_id':   PATIENT['id'],
            'patient_name': PATIENT['name'],
            'age':          PATIENT['age'],
            'room':         PATIENT['room'],
            'condition':    PATIENT['condition'],
            'mode':         sim.mode,
            'vitals':       vitals,
            'statuses':     statuses,
            'overall':      overall,
        }))

        if overall != 'normal':
            alerts = [
                {'key': k, 'value': vitals[k], 'status': s}
                for k, s in statuses.items() if s != 'normal'
            ]
            client.publish(TOPICS['alert'], json.dumps({
                'timestamp':  datetime.now().strftime('%H:%M:%S'),
                'patient_id': PATIENT['id'],
                'overall':    overall,
                'alerts':     alerts,
            }))

        icon = '✓' if sim.mode == 'normal' else '⚠'
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {PATIENT['id']} {icon} HR:{vitals['heart_rate']:.0f} SpO2:{vitals['spo2']:.1f}% Temp:{vitals['temperature']:.1f}°C")

        time.sleep(INTERVAL)

# ── AUTO CYCLE ──────────────────────────────────────────
def auto_cycle():
    cycle = [
        ('normal',   40, 'Tự động: bình thường'),
        ('warning',  20, 'Tự động: cảnh báo nhẹ'),
        ('critical', 25, 'Tự động: SỰ CỐ — Twin phát hiện!'),
        ('recover',  30, 'Tự động: phục hồi dần'),
    ]
    print("[Auto Cycle] Bắt đầu chu kỳ tự động...")
    while sim.running:
        for mode, duration, label in cycle:
            if not sim.running:
                break

            if not sim.auto_cycle_enabled:
                time.sleep(1)
                continue

            if time.time() < sim.manual_override_until:
                time.sleep(1)
                continue

            sim.mode = mode

            print(f"[Auto Cycle] {label} (giữ {duration}s)")
            for _ in range(duration):
                if not sim.running:
                    break
                time.sleep(1)

def start():
    print("=" * 50)
    print("  Digital Twin Hospital — Sensor Simulator")
    print("  Publish DUY NHẤT 1 bệnh nhân: Trần Thị Bình")
    print("=" * 50)

    try:
        client.connect(BROKER, PORT, keepalive=60)
        client.loop_start()
        time.sleep(0.8)

        if not _connected:
            print("[Simulator] Chưa kết nối được — chạy dashboard.py trước!")
            return

        print("[Simulator] Bắt đầu publish mỗi 2 giây...")
        print("[Simulator] Auto cycle đang chạy ngầm...")
        print("  Ctrl+C để dừng\n")
        threading.Thread(target=auto_cycle, daemon=True).start()
        publish_loop()

    except KeyboardInterrupt:
        print("\n[Simulator] Đã dừng.")
        sim.running = False
        client.loop_stop()
    except ConnectionRefusedError:
        print("[Simulator] Không kết nối được broker — chạy dashboard.py trước!")

if __name__ == '__main__':
    start()