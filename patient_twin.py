"""
patient_twin.py
Digital Twin model — nhận dữ liệu từ MQTT, phân tích, dự đoán.
"""

from collections import deque
from datetime import datetime
import json
import time

# ── NGƯỠNG ─────────────────────────────────────────────
LABELS = {
    'heart_rate':       ('Nhịp tim',       'bpm'),
    'systolic_bp':      ('HA tâm thu',     'mmHg'),
    'diastolic_bp':     ('HA tâm trương',  'mmHg'),
    'spo2':             ('SpO2',           '%'),
    'temperature':      ('Nhiệt độ',       '°C'),
    'respiratory_rate': ('Nhịp thở',       'lần/phút'),
}

NORMAL_RANGE = {
    'heart_rate':       (60,  100),
    'systolic_bp':      (90,  130),
    'diastolic_bp':     (60,   85),
    'spo2':             (95,  100),
    'temperature':      (36.1, 37.2),
    'respiratory_rate': (12,   20),
}

PHYSIO_LIMITS = {
    'heart_rate':       (30, 220),
    'systolic_bp':      (70, 220),
    'diastolic_bp':     (35, 140),
    'spo2':             (70, 100),
    'temperature':      (34.0, 41.5),
    'respiratory_rate': (5,  45),
}


class PatientTwin:
    def __init__(self, patient_id: str, history_size: int = 60):
        self.patient_id   = patient_id
        self.patient_info = {}
        self.latest       = {}
        self.statuses     = {}
        self.overall      = 'normal'
        self.alerts       = []
        self.mode         = 'normal'

        # Lịch sử theo key
        self.history = {k: deque(maxlen=history_size) for k in LABELS}
        self.timestamps = deque(maxlen=history_size)
        self.overall_history = deque(maxlen=history_size)

        # Log sự kiện
        self.event_log = deque(maxlen=50)
        self.consecutive_critical = 0
        self.last_auto_action = None
        self.sample_interval_seconds = 2
        self.escalation_started_at = None
        self.escalation_level = 0
        self.escalation_events = deque(maxlen=10)
        self._last_level1_beep_at = 0.0
        self._add_event('info', 'Digital Twin khởi tạo — sẵn sàng nhận dữ liệu')

    # ── CẬP NHẬT TỪ MQTT ───────────────────────────────
    def update(self, payload: dict):
        self.patient_info = {
            'name':      payload.get('patient_name', ''),
            'age':       payload.get('age', 0),
            'room':      payload.get('room', ''),
            'condition': payload.get('condition', ''),
        }
        vitals   = payload.get('vitals', {})
        statuses = payload.get('statuses', {})
        overall  = payload.get('overall', 'normal')
        mode     = payload.get('mode', 'normal')
        ts       = payload.get('timestamp', datetime.now().strftime('%H:%M:%S'))

        self.latest   = vitals
        self.statuses = statuses
        self.mode     = mode

        self.timestamps.append(ts[11:19] if len(ts) > 8 else ts)
        for key in LABELS:
            if key in vitals:
                self.history[key].append(vitals[key])

        prev = self.overall
        self.overall = overall
        self.overall_history.append(overall)
        self._track_auto_action_state()
        self._update_escalation_protocol()

        if overall != prev:
            msg_map = {
                'warning':  f"⚠ Cảnh báo: {self._alert_summary(statuses)}",
                'critical': f"✖ NGUY HIỂM: {self._alert_summary(statuses)}",
                'normal':   '✓ Trở về bình thường',
            }
            self._add_event(overall, msg_map.get(overall, ''))

        self.alerts = [
            {
                'key':    k,
                'label':  LABELS[k][0],
                'value':  vitals.get(k, 0),
                'unit':   LABELS[k][1],
                'status': s,
                'normal': NORMAL_RANGE.get(k, (0, 999)),
            }
            for k, s in statuses.items() if s != 'normal'
        ]

    # ── PHÂN TÍCH ───────────────────────────────────────
    def get_trend(self, key: str, window: int = 10) -> float:
        hist = list(self.history[key])
        if len(hist) < 3:
            return 0.0
        recent = hist[-min(window, len(hist)):]
        if len(recent) < 2:
            return 0.0
        return (recent[-1] - recent[0]) / len(recent)

    def predict_next(self, key: str, steps: int = 5) -> float:
        trend = self.get_trend(key)
        current = self.latest.get(key, 0)
        raw = current + trend * steps
        lo, hi = PHYSIO_LIMITS.get(key, (None, None))
        if lo is not None:
            raw = max(lo, raw)
        if hi is not None:
            raw = min(hi, raw)
        return round(raw, 1)

    def predict_time_to_threshold(self, key: str, horizon_sec: int = 120):
        if key not in self.latest or key not in NORMAL_RANGE:
            return None
        trend_per_sample = self.get_trend(key)
        if abs(trend_per_sample) < 1e-6:
            return None
        trend_per_sec = trend_per_sample / self.sample_interval_seconds
        if abs(trend_per_sec) < 1e-6:
            return None

        val = self.latest[key]
        lo, hi = NORMAL_RANGE[key]
        if val < lo or val > hi:
            return 0
        candidates = []

        if trend_per_sec > 0 and val < hi:
            candidates.append((hi - val) / trend_per_sec)
        if trend_per_sec < 0 and val > lo:
            candidates.append((lo - val) / abs(trend_per_sec))

        if not candidates:
            return None

        sec = min(candidates)
        if sec <= 0 or sec > horizon_sec:
            return None
        return int(round(sec))

    def get_risk_score(self) -> int:
        score = 0
        prio  = {'normal': 0, 'warning': 15, 'critical': 40}
        for s in self.statuses.values():
            score += prio.get(s, 0)
        return min(100, score)

    def get_recommendation(self) -> str:
        score = self.get_risk_score()
        if score >= 40:
            return "Cần can thiệp y tế ngay lập tức"
        elif score >= 15:
            return "Tăng tần suất theo dõi — gọi y tá trực"
        else:
            return "Tiếp tục theo dõi định kỳ"

    # ── SERIALISE ──────────────────────────────────────
    def to_dict(self) -> dict:
        predictions = {k: self.predict_next(k, steps=5) for k in LABELS}
        long_predictions = {k: self.predict_next(k, steps=60) for k in LABELS}
        trends      = {k: round(self.get_trend(k), 3) for k in LABELS}
        history_out = {k: list(self.history[k]) for k in LABELS}
        early_warnings = self._build_early_warnings()

        return {
            'patient_info':     self.patient_info,
            'patient_id':       self.patient_id,
            'latest':           self.latest,
            'statuses':         self.statuses,
            'overall':          self.overall,
            'alerts':           self.alerts,
            'mode':             self.mode,
            'risk_score':       self.get_risk_score(),
            'recommendation':   self.get_recommendation(),
            'predictions':      predictions,
            'predictions_2m':   long_predictions,
            'trends':           trends,
            'early_warnings':   early_warnings,
            'history':          history_out,
            'timestamps':       list(self.timestamps),
            'event_log':        list(self.event_log),
            'auto_action':      self.last_auto_action,
            'escalation':       self._get_escalation_state(),
        }

    # ── PRIVATE ─────────────────────────────────────────
    def _add_event(self, level: str, msg: str):
        ts = datetime.now().strftime('%H:%M:%S')
        self.event_log.appendleft({'ts': ts, 'level': level, 'msg': msg})

    def _alert_summary(self, statuses: dict) -> str:
        parts = []
        for k, s in statuses.items():
            if s != 'normal' and k in LABELS:
                val = self.latest.get(k, '?')
                parts.append(f"{LABELS[k][0]}={val}{LABELS[k][1]}")
        return ', '.join(parts) if parts else 'bất thường phát hiện'

    def _build_early_warnings(self):
        warnings = []
        for key in LABELS:
            seconds = self.predict_time_to_threshold(key, horizon_sec=120)
            if seconds is None:
                continue
            warnings.append({
                'key': key,
                'label': LABELS[key][0],
                'eta_sec': seconds,
                'already_outside': seconds == 0,
                'current': self.latest.get(key),
                'pred_2m': self.predict_next(key, steps=60),
                'unit': LABELS[key][1],
            })
        warnings.sort(key=lambda item: item['eta_sec'])
        return warnings[:3]

    def _track_auto_action_state(self):
        if self.overall == 'critical':
            self.consecutive_critical += 1
            if self.consecutive_critical >= 2 and self.last_auto_action is None:
                self.last_auto_action = {
                    'command': 'hospital/control/mode -> recover',
                    'reason': 'critical kéo dài, Twin chủ động yêu cầu phục hồi',
                    'ts': datetime.now().strftime('%H:%M:%S'),
                }
                self._add_event('critical', 'AUTO ACTION: gửi lệnh RECOVER xuống hệ thống thật')
        else:
            self.consecutive_critical = 0
            self.last_auto_action = None

    def _escalation_condition_active(self):
        if self.overall in ('warning', 'critical'):
            return True
        return len(self._build_early_warnings()) > 0

    def _update_escalation_protocol(self):
        now = time.time()
        if not self._escalation_condition_active():
            if self.escalation_level > 0:
                self._add_event('info', 'AUTO-ESCALATION reset: trạng thái đã ổn định')
            self.escalation_started_at = None
            self.escalation_level = 0
            self.escalation_events.clear()
            return

        if self.escalation_started_at is None:
            self.escalation_started_at = now

        elapsed = now - self.escalation_started_at
        spo2 = self.latest.get('spo2', 100)

        if self.escalation_level < 1:
            self.escalation_level = 1
            self._push_escalation_event(
                level=1,
                action='Dashboard đỏ + còi web',
                reason='Dự báo xấu hoặc cảnh báo đã xuất hiện',
            )

        if elapsed >= 15 and self.escalation_level < 2:
            self.escalation_level = 2
            self._push_escalation_event(
                level=2,
                action='Gửi thông báo cho bác sĩ trưởng ca',
                reason='15s chưa hồi phục',
            )

        if (elapsed >= 45 or spo2 < 85) and self.escalation_level < 3:
            self.escalation_level = 3
            why = 'SpO2 < 85' if spo2 < 85 else '45s vẫn chưa hồi phục'
            self._push_escalation_event(
                level=3,
                action='Kích hoạt CODE BLUE',
                reason=why,
            )

    def _push_escalation_event(self, level: int, action: str, reason: str):
        ts = datetime.now().strftime('%H:%M:%S')
        event = {
            'id': f"{ts}-L{level}",
            'ts': ts,
            'level': level,
            'action': action,
            'reason': reason,
        }
        self.escalation_events.appendleft(event)
        self._add_event('critical' if level >= 2 else 'warning', f"AUTO-ESCALATION L{level}: {action} ({reason})")

    def _get_escalation_state(self):
        elapsed = 0
        if self.escalation_started_at is not None:
            elapsed = int(time.time() - self.escalation_started_at)
        return {
            'level': self.escalation_level,
            'elapsed_sec': elapsed,
            'events': list(self.escalation_events),
        }