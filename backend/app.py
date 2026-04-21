"""
SMART PACKAGE HUB — BACKEND BRAIN
==================================
The "central brain" of the delivery hub.

Responsibilities:
  - Maintain the global building state machine
  - Verify PIN codes (Zone 1) and route locker commands
  - Apply priority override logic (Zone 3 breach > Zone 2 climate > Zone 1 access)
  - Track temporal events (Zone 2 sustained temperature)
  - Log all events to events.json
  - Push real-time state to dashboard via MQTT

Global States (priority lowest → highest):
  normal         → all systems running
  climate_warning→ Zone 2 sustained heat anomaly
  night_locked   → after-hours, motion triggers alert
  security_breach→ ABSOLUTE PRIORITY – overrides everything

MQTT Broker: broker.emqx.io:1883
"""

import json
import time
import random
import threading
import logging
from datetime import datetime
from pathlib import Path
import paho.mqtt.client as mqtt

# ── Logging Setup ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [BRAIN] %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ── MQTT Config ────────────────────────────────────────────────────────────────
# YOUR unique prefix — your friend must use a DIFFERENT prefix (e.g. "hub_friend")
# This means you will never interfere with each other
MY_PREFIX   = "hub_seth"
BROKER_HOST = "broker.emqx.io"
BROKER_PORT = 1883
CLIENT_ID   = f"{MY_PREFIX}-brain-{random.randint(10000, 99999)}"

# ── Topic Map (all topics use YOUR prefix) ─────────────────────────────────────
T_Z1_KEYPAD          = f"{MY_PREFIX}/zone1/keypad"
T_Z2_SENSORS         = f"{MY_PREFIX}/zone2/sensors"
T_Z2_CLIMATE_STATE   = f"{MY_PREFIX}/zone2/climate/state"
T_Z2_ALERT           = f"{MY_PREFIX}/zone2/alert"
T_Z2_FAN_CMD         = f"{MY_PREFIX}/zone2/fan/cmd"
T_Z3_MOTION          = f"{MY_PREFIX}/zone3/motion"
T_Z3_ALERT           = f"{MY_PREFIX}/zone3/alert"
T_Z3_ALARM_CMD       = f"{MY_PREFIX}/zone3/alarm/cmd"
T_ADMIN_CMD          = f"{MY_PREFIX}/admin/cmd"
T_Z1_LOCKER_CMD      = f"{MY_PREFIX}/zone1/locker/cmd"
T_BUILDING_STATE     = f"{MY_PREFIX}/building/state"
T_DASH_ZONE2         = f"{MY_PREFIX}/dashboard/zone2"
T_DASH_ZONE3         = f"{MY_PREFIX}/dashboard/zone3"
T_DASH_BUILDING      = f"{MY_PREFIX}/dashboard/building_state"
T_DASH_HEARTBEAT     = f"{MY_PREFIX}/dashboard/heartbeat"
T_DASH_ALERT         = f"{MY_PREFIX}/dashboard/alert"
T_DASH_INFO          = f"{MY_PREFIX}/dashboard/info"
T_DASH_EVENTS        = f"{MY_PREFIX}/dashboard/events"
T_EVENTS             = f"{MY_PREFIX}/events"

# ── PIN Database ───────────────────────────────────────────────────────────────
PINS_FILE = Path(__file__).parent / "pins.json"

def load_pins() -> dict:
    if PINS_FILE.exists():
        with open(PINS_FILE) as f:
            return json.load(f)
    default = {
        "1234": {"name": "Alice Johnson",  "locker": 1, "expires": None},
        "5678": {"name": "Bob Martinez",   "locker": 2, "expires": None},
        "9012": {"name": "Carol Chen",     "locker": 3, "expires": None},
        "4321": {"name": "Admin Override", "locker": 0, "is_admin": True},
    }
    with open(PINS_FILE, "w") as f:
        json.dump(default, f, indent=2)
    return default

# ── Events Log ────────────────────────────────────────────────────────────────
EVENTS_FILE = Path(__file__).parent / "events.json"
events_list = []

def log_event(zone: int, event_type: str, payload: dict):
    entry = {
        "timestamp": datetime.now().isoformat(),
        "zone":      zone,
        "type":      event_type,
        "data":      payload,
    }
    events_list.append(entry)
    if len(events_list) > 500:
        events_list.pop(0)
    with open(EVENTS_FILE, "w") as f:
        json.dump(events_list[-100:], f, indent=2)
    log.info(f"EVENT zone={zone} type={event_type} {payload}")

# ── State Machine ─────────────────────────────────────────────────────────────
STATE_PRIORITY = {
    "normal":          0,
    "climate_warning": 1,
    "night_locked":    2,
    "security_breach": 3,
}

class BuildingStateMachine:
    def __init__(self):
        self.state = "normal"
        self._lock = threading.Lock()
        self.night_mode_schedule = {
            "start_hour": 22,  # 10 PM
            "end_hour":   7,   # 7 AM
        }

    def get_state(self) -> str:
        return self.state

    def try_set_state(self, new_state: str, source: str) -> bool:
        """Only upgrades to higher-priority state, never downgrades mid-alert."""
        with self._lock:
            new_pri = STATE_PRIORITY.get(new_state, 0)
            cur_pri = STATE_PRIORITY.get(self.state, 0)
            if new_pri >= cur_pri:
                old = self.state
                self.state = new_state
                log.warning(f"STATE: {old} -> {new_state}  (from {source})")
                return True
            log.debug(f"STATE: Ignored downgrade {self.state} -> {new_state}")
            return False

    def admin_reset(self, target: str = "normal") -> bool:
        """Admin can explicitly reset from any state."""
        with self._lock:
            old = self.state
            self.state = target
            log.warning(f"STATE: ADMIN RESET {old} -> {target}")
            return True

    def check_schedule(self) -> str:
        """Determine if current time is within night hours."""
        hour  = datetime.now().hour
        start = self.night_mode_schedule["start_hour"]
        end   = self.night_mode_schedule["end_hour"]
        if start > end:  # spans midnight
            in_night = hour >= start or hour < end
        else:
            in_night = start <= hour < end
        return "night_locked" if in_night else "normal"

# ── Backend Brain ─────────────────────────────────────────────────────────────
class HubBrain:
    def __init__(self):
        self.pins          = load_pins()
        self.state_machine = BuildingStateMachine()
        self.client        = mqtt.Client(client_id=CLIENT_ID, protocol=mqtt.MQTTv311)
        self._setup_mqtt()
        self._last_building_state = None

        # Temporal tracking for Zone 2
        self._danger_start: float | None = None
        self._warning_acked = False

    # ── MQTT Setup ────────────────────────────────────────────────────────────
    def _setup_mqtt(self):
        self.client.on_connect    = self._on_connect
        self.client.on_message    = self._on_message
        self.client.on_disconnect = self._on_disconnect

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            log.info(f"Connected to EMQX broker  (client_id={CLIENT_ID})")
            log.info(f"Using topic prefix: {MY_PREFIX}/")
            topics = [
                T_Z1_KEYPAD,
                T_Z2_SENSORS,
                T_Z2_CLIMATE_STATE,
                T_Z2_ALERT,
                T_Z3_MOTION,
                T_Z3_ALERT,
                T_ADMIN_CMD,
            ]
            for t in topics:
                client.subscribe(t)
                log.info(f"  Subscribed: {t}")
        else:
            log.error(f"MQTT connect failed: rc={rc}")

    def _on_disconnect(self, client, userdata, rc):
        log.warning(f"Disconnected from broker (rc={rc}), reconnecting...")

    def _on_message(self, client, userdata, msg):
        topic   = msg.topic
        payload = msg.payload.decode("utf-8", errors="ignore")
        log.debug(f"RECV {topic} -> {payload[:120]}")
        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            data = {"raw": payload}

        handlers = {
            T_Z1_KEYPAD:        self._handle_pin,
            T_Z2_SENSORS:       self._handle_sensors,
            T_Z2_CLIMATE_STATE: self._handle_climate_state,
            T_Z2_ALERT:         self._handle_climate_alert,
            T_Z3_MOTION:        self._handle_motion,
            T_Z3_ALERT:         self._handle_intrusion,
            T_ADMIN_CMD:        self._handle_admin,
        }
        handler = handlers.get(topic)
        if handler:
            handler(data)

    # ── Zone 1: PIN Verification ──────────────────────────────────────────────
    def _handle_pin(self, data: dict):
        pin   = str(data.get("pin", "")).strip()
        state = self.state_machine.get_state()

        log_event(1, "pin_attempt", {"pin_masked": "*" * len(pin)})

        if state in ("security_breach", "night_locked"):
            log.warning(f"PIN rejected - system in state '{state}'")
            self._pub(T_Z1_LOCKER_CMD, {"action": "deny", "reason": state})
            return

        if pin in self.pins:
            record = self.pins[pin]
            locker = record["locker"]
            name   = record["name"]
            log.info(f"PIN VALID -> {name}, locker {locker}")
            log_event(1, "pin_valid", {"name": name, "locker": locker})
            self._pub(T_Z1_LOCKER_CMD, {"action": "open", "locker": locker})
            self._pub(T_EVENTS, {
                "zone": 1, "type": "pickup", "name": name,
                "locker": locker, "timestamp": datetime.now().isoformat()
            })
        else:
            log.warning(f"PIN INVALID: {pin}")
            log_event(1, "pin_invalid", {"pin_masked": "*" * len(pin)})
            self._pub(T_Z1_LOCKER_CMD, {"action": "deny", "reason": "invalid_pin"})

    # ── Zone 2: Sensor Data ───────────────────────────────────────────────────
    def _handle_sensors(self, data: dict):
        temp     = data.get("temp", 0)
        humidity = data.get("humidity", 0)
        door     = data.get("doorOpen", False)

        log.info(f"ZONE2 SENSORS: temp={temp}C humidity={humidity}% door={'OPEN' if door else 'CLOSED'}")

        self._pub(T_DASH_ZONE2, {
            "temp":     temp,
            "humidity": humidity,
            "doorOpen": door,
            "state":    self.state_machine.get_state(),
        })

    def _handle_climate_state(self, data):
        state = data.get("raw", str(data))
        if state == "warning":
            changed = self.state_machine.try_set_state("climate_warning", "zone2")
            if changed:
                self._broadcast_state()
                log_event(2, "climate_warning", {"state": "climate_warning"})

    def _handle_climate_alert(self, data: dict):
        alert_type = data.get("type", "")
        if alert_type == "climate_warning":
            temp = data.get("temp", 0)
            log.warning(f"CLIMATE ALERT: sustained danger temp={temp}C")
            changed = self.state_machine.try_set_state("climate_warning", "zone2_alert")
            if changed:
                self._broadcast_state()
                log_event(2, "climate_alert", data)

    # ── Zone 3: Motion / Intrusion ────────────────────────────────────────────
    def _handle_motion(self, data: dict):
        critical = data.get("critical", False)
        if not critical:
            log_event(3, "motion_normal", data)
            self._pub(T_DASH_ZONE3, {"type": "motion", "critical": False})

    def _handle_intrusion(self, data: dict):
        log.critical("INTRUSION ALERT RECEIVED FROM ZONE 3 - PRIORITY OVERRIDE")
        log_event(3, "intrusion_alert", data)

        self.state_machine.admin_reset("security_breach")
        self._broadcast_state()

        self._pub(T_Z2_FAN_CMD,      {"speed": 0})
        self._pub(T_Z1_LOCKER_CMD,   {"action": "deny", "reason": "security_breach"})
        self._pub(T_Z3_ALARM_CMD,    {"active": True})
        self._pub(T_DASH_ALERT, {
            "level":     "critical",
            "message":   "INTRUSION DETECTED - ZONE 3 LOADING BAY",
            "zone":      3,
            "timestamp": datetime.now().isoformat(),
        })

    # ── Admin Commands ────────────────────────────────────────────────────────
    def _handle_admin(self, data: dict):
        action = data.get("action", "")
        log.info(f"ADMIN CMD: {action} {data}")
        log_event(0, "admin_cmd", data)

        if action == "clear_alert":
            self.state_machine.admin_reset("normal")
            self._pub(T_Z3_ALARM_CMD, {"active": False})
            self._pub(T_ADMIN_CMD,    {"action": "clear_alert", "zone": 3})
            self._broadcast_state()

        elif action == "set_night_mode":
            self.state_machine.try_set_state("night_locked", "admin")
            self._broadcast_state()

        elif action == "set_normal":
            self.state_machine.admin_reset("normal")
            self._broadcast_state()

        elif action == "open_locker":
            locker = data.get("locker", 1)
            self._pub(T_Z1_LOCKER_CMD, {"action": "open", "locker": locker})

        elif action == "close_locker":
            locker = data.get("locker", 1)
            self._pub(T_Z1_LOCKER_CMD, {"action": "close", "locker": locker})

        elif action == "set_fan":
            speed = data.get("speed", 0)
            self._pub(T_Z2_FAN_CMD, {"speed": speed})

        elif action == "add_pin":
            pin    = str(data.get("pin", ""))
            name   = data.get("name", "Unknown")
            locker = data.get("locker", 1)
            if pin and len(pin) >= 4:
                self.pins[pin] = {"name": name, "locker": locker, "expires": None}
                with open(PINS_FILE, "w") as f:
                    json.dump(self.pins, f, indent=2)
                self._pub(T_DASH_INFO, {"message": f"PIN added for {name}"})

        elif action == "get_events":
            self._pub(T_DASH_EVENTS, {"events": events_list[-50:]})

    # ── Broadcast Building State ──────────────────────────────────────────────
    def _broadcast_state(self):
        state = self.state_machine.get_state()
        if state != self._last_building_state:
            self._last_building_state = state
            self.client.publish(T_BUILDING_STATE, state, qos=1, retain=True)
            self._pub(T_DASH_BUILDING, {"state": state, "timestamp": datetime.now().isoformat()})
            log.info(f"BROADCAST building/state = {state}")

    # ── Schedule Checker ──────────────────────────────────────────────────────
    def _schedule_loop(self):
        """Check time-of-day schedule every 60 seconds."""
        while True:
            time.sleep(60)
            scheduled = self.state_machine.check_schedule()
            current   = self.state_machine.get_state()
            if scheduled == "night_locked" and current == "normal":
                log.info("Schedule: entering night mode")
                self.state_machine.try_set_state("night_locked", "schedule")
                self._broadcast_state()
            elif scheduled == "normal" and current == "night_locked":
                log.info("Schedule: leaving night mode")
                self.state_machine.admin_reset("normal")
                self._broadcast_state()

    # ── Heartbeat ─────────────────────────────────────────────────────────────
    def _heartbeat_loop(self):
        """Publish full status to dashboard every 10 seconds."""
        while True:
            time.sleep(10)
            self._pub(T_DASH_HEARTBEAT, {
                "state":     self.state_machine.get_state(),
                "timestamp": datetime.now().isoformat(),
                "uptime":    int(time.time()),
            })

    # ── Publish Helper ────────────────────────────────────────────────────────
    def _pub(self, topic: str, payload):
        msg = json.dumps(payload) if isinstance(payload, dict) else str(payload)
        self.client.publish(topic, msg)

    # ── Run ───────────────────────────────────────────────────────────────────
    def run(self):
        log.info("Hub Brain starting...")
        log.info(f"MY_PREFIX = {MY_PREFIX}  (your friend must use a different prefix)")
        self.client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)

        threading.Thread(target=self._schedule_loop,  daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

        time.sleep(1)
        self._broadcast_state()

        log.info("Hub Brain running. Press Ctrl+C to stop.")
        self.client.loop_forever()


if __name__ == "__main__":
    brain = HubBrain()
    brain.run()