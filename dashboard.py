"""
dashboard.py — CHẠY FILE NÀY TRƯỚC
Mở trình duyệt: http://localhost:5000
Sau đó chạy sensor_simulator.py
"""

import json
import threading
import time

from flask import Flask, render_template
from flask_socketio import SocketIO
import paho.mqtt.client as mqtt

from patient_twin import PatientTwin
import mqtt_broker

# ── KHỞI ĐỘNG BROKER ───────────────────────────────────
print("=" * 55)
print("  Digital Twin Hospital — Dashboard Server")
print("=" * 55)
mqtt_broker.start()

# ── FLASK + SOCKETIO ────────────────────────────────────
app = Flask(__name__)
app.config['SECRET_KEY'] = 'digital_twin_hospital_2025'
socketio = SocketIO(app, cors_allowed_origins='*', async_mode='threading')

# ── DIGITAL TWIN ────────────────────────────────────────
# ĐÃ SỬA: Đồng bộ ID bệnh nhân PT002 (Trần Thị Bình)
twin = PatientTwin(patient_id='PT002')

# ── MQTT SUBSCRIBER ─────────────────────────────────────
sub_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='twin_subscriber')
ctrl_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='twin_autocontrol')
last_auto_action_ts = None
auto_intervention_enabled = True
last_escalation_event_id = None

def on_connect(c, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("[Subscriber] Kết nối broker thành công ✓")
        # Chỉ subscribe các topic liên quan đến bệnh nhân
        c.subscribe('hospital/patient/vitals')
        c.subscribe('hospital/patient/alert')
    else:
        print(f"[Subscriber] Lỗi kết nối: {reason_code}")

def on_message(c, userdata, msg):
    global last_auto_action_ts, last_escalation_event_id
    try:
        payload = json.loads(msg.payload.decode())
        topic   = msg.topic
        if topic == 'hospital/patient/vitals':
            twin.update(payload)
            state = twin.to_dict()
            state['real_snapshot'] = payload.get('vitals', {})
            state['auto_intervention_enabled'] = auto_intervention_enabled
            socketio.emit('twin_update', state)

            auto_action = state.get('auto_action')
            if auto_intervention_enabled and auto_action and auto_action.get('ts') != last_auto_action_ts:
                ctrl_client.connect('localhost', 1883)
                ctrl_client.publish('hospital/control/mode', json.dumps({'mode': 'recover', 'source': 'digital_twin_auto'}))
                ctrl_client.disconnect()
                last_auto_action_ts = auto_action.get('ts')
                socketio.emit('auto_action', auto_action)
                print("[Twin AutoControl] Critical kéo dài -> gửi lệnh RECOVER")

            escalation = state.get('escalation', {})
            events = escalation.get('events', [])
            if events:
                latest_event = events[0]
                if latest_event.get('id') != last_escalation_event_id:
                    last_escalation_event_id = latest_event.get('id')
                    socketio.emit('escalation_event', latest_event)
                    if auto_intervention_enabled:
                        ctrl_client.connect('localhost', 1883)
                        if latest_event.get('level') == 2:
                            ctrl_client.publish('hospital/control/notify', json.dumps({
                                'channel': 'doctor_on_call',
                                'message': 'Auto-Escalation L2: 15s không hồi phục, đề nghị bác sĩ trưởng ca kiểm tra ngay',
                            }))
                        elif latest_event.get('level') == 3:
                            ctrl_client.publish('hospital/control/code_blue', json.dumps({
                                'message': 'CODE BLUE kích hoạt tự động bởi Digital Twin',
                                'priority': 'critical',
                            }))
                        ctrl_client.disconnect()
        elif topic == 'hospital/patient/alert':
            socketio.emit('alert', payload)
    except Exception as e:
        print(f"[Subscriber] Lỗi: {e}")

sub_client.on_connect = on_connect
sub_client.on_message = on_message

def start_subscriber():
    try:
        sub_client.connect('localhost', 1883, keepalive=60)
        sub_client.loop_forever()
    except Exception as e:
        print(f"[Subscriber] Không kết nối được: {e}")

threading.Thread(target=start_subscriber, daemon=True).start()
time.sleep(0.8)

# ── ROUTES ──────────────────────────────────────────────
@app.route('/')
def index():
    return render_template('index.html')

# ── SOCKETIO EVENTS ─────────────────────────────────────
@socketio.on('connect')
def on_ws_connect():
    print("[Dashboard] Browser kết nối ✓")
    state = twin.to_dict()
    state['auto_intervention_enabled'] = auto_intervention_enabled
    socketio.emit('twin_update', state)

@socketio.on('set_mode')
def on_set_mode(data):
    mode = data.get('mode', 'normal')
    ctrl = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='dashboard_ctrl')
    try:
        ctrl.connect('localhost', 1883)
        # Gửi lệnh thẳng xuống MQTT, simulator hiện tại sẽ nhận và áp dụng ngay lập tức
        ctrl.publish('hospital/control/mode', json.dumps({'mode': mode}))
        ctrl.disconnect()
        print(f"[Dashboard] Kịch bản → {mode.upper()}")
    except Exception as e:
        print(f"[Dashboard] Lỗi gửi lệnh: {e}")

@socketio.on('toggle_auto_intervention')
def on_toggle_auto_intervention(data):
    global auto_intervention_enabled
    enabled = bool(data.get('enabled', True))
    auto_intervention_enabled = enabled
    socketio.emit('auto_intervention_state', {'enabled': auto_intervention_enabled})
    print(f"[Dashboard] Auto-Intervention: {'ON' if enabled else 'OFF'}")

@socketio.on('toggle_auto_cycle')
def on_toggle_auto_cycle(data):
    enabled = bool(data.get('enabled', True))
    ctrl = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='dashboard_cycle_ctrl')
    try:
        ctrl.connect('localhost', 1883)
        ctrl.publish('hospital/control/mode', json.dumps({'auto_cycle': enabled}))
        ctrl.disconnect()
        socketio.emit('auto_cycle_state', {'enabled': enabled})
        print(f"[Dashboard] Simulator Auto-cycle: {'ON' if enabled else 'OFF'}")
    except Exception as e:
        print(f"[Dashboard] Lỗi toggle auto-cycle: {e}")

# ── MAIN ────────────────────────────────────────────────
if __name__ == '__main__':
    print("\n  Mở trình duyệt: http://localhost:5000")
    print("  Sau đó chạy sensor_simulator.py\n")
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, use_reloader=False, allow_unsafe_werkzeug=True)