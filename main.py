import asyncio
import json
import time
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, fields
from datetime import datetime
from typing import Dict, List, Optional, Any
import requests
import base64

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse, JSONResponse
from starlette.websockets import WebSocketState

from bleak import BleakScanner
from bleak.backends.device import BLEDevice
from bleak.backends.scanner import AdvertisementData


DEFAULT_CONFIG = {
    "MIKROTIK_COMPANY_ID": 0x094F,
    "KART_DATA_FILE": "kart_data.json",
    "DATABASE_FILE": "kart_rides.db",
    "CONFIG_FILE": "config.json",
    "LOG_DIRECTORY": "logs",
    "GLOBAL_ABSENCE_RSSI_THRESHOLD": -85,
    "RIDE_START_CONFIRMATION_SECONDS": 10,
    "DEVICE_EXPIRATION_SECONDS": 60,
    "LIVE_UI_UPDATE_SECONDS": 2,
    "PRUNE_KART_THRESHOLD_DAYS": 7,
    "PRICE_CATEGORIES": {
        "Standard": 1.5,
        "Premium": 2.5,
        "VIP": 5.0,
        "Implicit": 1.0
    },
    "MINIMUM_RIDE_DURATION_FOR_REVENUE": 5,
    "GITHUB_CONFIG_FILE": "github_config.json",
    "REVENUE_FILE": "revenue.json",
    "GITHUB_PUSH_INTERVAL_SECONDS": 300
}

def load_config():
    """Loads configuration from a JSON file, creating it with defaults if it doesn't exist."""
    try:
        with open(DEFAULT_CONFIG["CONFIG_FILE"], 'r', encoding='utf-8') as f: config = json.load(f)
        # Ensure all default keys are present in the loaded config
        for key, value in DEFAULT_CONFIG.items(): config.setdefault(key, value)
    except (FileNotFoundError, json.JSONDecodeError): config = DEFAULT_CONFIG
    with open(DEFAULT_CONFIG["CONFIG_FILE"], 'w', encoding='utf-8') as f: json.dump(config, f, indent=4)
    return config

CONFIG = load_config()

# --- GitHub Integration ---
def load_github_config():
    """Loads GitHub configuration from a JSON file."""
    try:
        with open(CONFIG["GITHUB_CONFIG_FILE"], 'r', encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return None

def push_to_github(file_path, repo_slug, branch, token, commit_message):
    """Pushes a file to a GitHub repository."""
    url = f"https://api.github.com/repos/{repo_slug}/contents/{file_path}"
    headers = {
        "Authorization": f"token {token}",
        "Accept": "application/vnd.github.v3+json"
    }

    try:
        # Get the file content
        with open(file_path, 'rb') as f:
            content = base64.b64encode(f.read()).decode('utf-8')

        # Check if the file already exists to get its SHA
        get_response = requests.get(url, headers=headers)
        sha = None
        if get_response.status_code == 200:
            sha = get_response.json().get('sha')

        # Create or update the file
        data = {
            "message": commit_message,
            "content": content,
            "branch": branch
        }
        if sha:
            data['sha'] = sha

        put_response = requests.put(url, headers=headers, json=data)
        put_response.raise_for_status()
        LOGGER.info(f"Successfully pushed {file_path} to GitHub.")

    except requests.exceptions.RequestException as e:
        LOGGER.error(f"Error pushing to GitHub: {e}")
    except Exception as e:
        LOGGER.error(f"An unexpected error occurred during GitHub push: {e}")

async def save_revenue_data_to_json():
    """Fetches revenue summary and saves it to a JSON file."""
    all_rides = db_get_all_rides()
    min_duration = CONFIG.get("MINIMUM_RIDE_DURATION_FOR_REVENUE", 0)
    valid_rides = [r for r in all_rides if r.duration_minutes is not None and r.duration_minutes >= min_duration]

    total_revenue = sum(r.revenue for r in valid_rides if r.revenue is not None)
    total_rides = len(valid_rides)
    total_minutes = sum(r.duration_minutes for r in valid_rides if r.duration_minutes is not None)
    average_ride_value = (total_revenue / total_rides) if total_rides > 0 else 0

    revenue_data = {
        "total_revenue": total_revenue,
        "total_rides": total_rides,
        "total_minutes": total_minutes,
        "average_ride_value": average_ride_value,
        "rides": [r.__dict__ for r in valid_rides]
    }

    with open(CONFIG["REVENUE_FILE"], 'w', encoding='utf-8') as f:
        json.dump(revenue_data, f, indent=4)
    LOGGER.info("Revenue data saved to JSON file.")

async def github_pusher_task():
    """Periodically saves revenue data and pushes it to GitHub."""
    while True:
        await save_revenue_data_to_json()
        github_config = load_github_config()
        if github_config:
            push_to_github(
                CONFIG["REVENUE_FILE"],
                github_config["REPO_SLUG"],
                github_config["BRANCH"],
                github_config["GITHUB_TOKEN"],
                f"Automated revenue update - {datetime.now()}"
            )
        await asyncio.sleep(CONFIG["GITHUB_PUSH_INTERVAL_SECONDS"])

# --- Logging & Database Setup ---
class UILogHandler(logging.Handler):
    """A custom logging handler to broadcast log messages to the UI via WebSockets."""
    def __init__(self, manager): super().__init__(); self.manager = manager
    def emit(self, record):
        try:
            # Safely broadcast logs to the UI without blocking
            loop = asyncio.get_running_loop()
            if loop.is_running():
                loop.create_task(self.manager.broadcast({"type": "system_log", "data": self.format(record)}))
        except RuntimeError: pass # Ignore if no running loop

def setup_logging(manager):
    """Configures logging to file, console, and the UI."""
    logger = logging.getLogger('KartTrackerWeb')
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        formatter = logging.Formatter('%(asctime)s - %(message)s', '%H:%M:%S')
        log_dir = CONFIG['LOG_DIRECTORY']
        os.makedirs(log_dir, exist_ok=True)
        # File handler for persistent logs
        file_handler = logging.FileHandler(os.path.join(log_dir, f"kart_tracker_{datetime.now().strftime('%Y-%m-%d')}.log"), encoding='utf-8')
        file_handler.setFormatter(formatter)
        # Stream handler for console output
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        # Custom UI handler
        ui_handler = UILogHandler(manager)
        ui_handler.setFormatter(formatter)
        logger.addHandler(file_handler); logger.addHandler(stream_handler); logger.addHandler(ui_handler)
    return logger

def setup_database():
    """Initializes the SQLite database and ensures the schema is up to date."""
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn:
        cursor = conn.cursor()
        cursor.execute('CREATE TABLE IF NOT EXISTS rides (id INTEGER PRIMARY KEY, mac_address TEXT, start_time TEXT, end_time TEXT, duration_minutes INTEGER, revenue REAL)')
        # Add 'revenue' column if it doesn't exist for backward compatibility
        cursor.execute("PRAGMA table_info(rides)")
        columns = [column[1] for column in cursor.fetchall()]
        if 'revenue' not in columns:
            cursor.execute('ALTER TABLE rides ADD COLUMN revenue REAL')
            LOGGER.info("Added 'revenue' column to 'rides' table.")
    print(f"Database '{CONFIG['DATABASE_FILE']}' is ready.")

# --- Data Classes & DB Operations ---
@dataclass
class Ride:
    id: Optional[int] = None; mac_address: str = ""; start_time: str = ""; end_time: Optional[str] = None; duration_minutes: Optional[int] = None; revenue: Optional[float] = None

@dataclass
class Kart:
    mac_address: str; name: str = "Unnamed Kart"; status: str = "STATIONARY"; last_seen: float = 0.0
    last_known_rssi: int = -100; is_virtual: bool = False; notes: str = ""; time_entered_await: float = 0.0; category: str = "Implicit"

    def to_dict(self):
        """Serializes the Kart object to a dictionary, including its online status."""
        base_dict = {f.name: getattr(self, f.name) for f in fields(self)}
        base_dict['is_online'] = self.is_online()
        return base_dict

    def is_online(self) -> bool:
        """Determines if the kart is considered online based on the last seen time."""
        if self.is_virtual: return True
        return (time.time() - self.last_seen) < CONFIG["DEVICE_EXPIRATION_SECONDS"]

    def process_signal(self, rssi: int):
        """Updates kart status based on a new BLE signal."""
        self.last_seen = time.time()
        self.last_known_rssi = rssi
        is_strong_signal = self.last_known_rssi >= CONFIG["GLOBAL_ABSENCE_RSSI_THRESHOLD"]
        if self.status in ["IN_USE", "AWAITING_RIDE"] and is_strong_signal: self.transition_to("STATIONARY")
        elif self.status == "STATIONARY" and not is_strong_signal: self.transition_to("AWAITING_RIDE")

    def check_ride_confirmation(self):
        """Confirms a ride start if the kart has been awaiting for a configured duration."""
        if self.status == "AWAITING_RIDE" and (time.time() - self.time_entered_await) > CONFIG["RIDE_START_CONFIRMATION_SECONDS"]: self.transition_to("IN_USE")

    def check_for_disappearance(self):
        """Transitions a stationary kart to awaiting if it goes offline."""
        if self.status == "STATIONARY" and not self.is_online(): self.transition_to("AWAITING_RIDE")

    def transition_to(self, new_status: str):
        """Handles the logic for changing a kart's status and logging rides."""
        if self.status == new_status: return
        LOGGER.info(f"STARE: '{self.name}' se schimbă de la {self.status} -> {new_status}")
        self.status = new_status
        if new_status == "AWAITING_RIDE": self.time_entered_await = time.time()
        elif new_status == "IN_USE": db_log_ride_start(Ride(mac_address=self.mac_address, start_time=datetime.now().isoformat()))
        elif new_status == "STATIONARY": self.end_ride_if_active()

    def end_ride_if_active(self):
        """Ends the current ride, calculates duration and revenue, and updates the database."""
        last_ride = db_get_last_ride(self.mac_address)
        if last_ride and last_ride.end_time is None:
            end_dt = datetime.now()
            start_dt = datetime.fromisoformat(last_ride.start_time)
            duration = round((end_dt - start_dt).total_seconds() / 60)

            revenue = 0.0
            if duration >= CONFIG["MINIMUM_RIDE_DURATION_FOR_REVENUE"]:
                price_per_minute = CONFIG["PRICE_CATEGORIES"].get(self.category, 0)
                revenue = duration * price_per_minute

            last_ride.end_time = end_dt.isoformat()
            last_ride.duration_minutes = duration
            last_ride.revenue = revenue
            db_log_ride_end(last_ride)
            LOGGER.info(f"CURSĂ TERMINATĂ: '{self.name}'. Durată: {duration} min. Venit: {revenue:.2f} RON")

def db_log_ride_start(ride: Ride):
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn: conn.execute("INSERT INTO rides (mac_address, start_time) VALUES (?, ?)", (ride.mac_address, ride.start_time))
def db_log_ride_end(ride: Ride):
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn: conn.execute("UPDATE rides SET end_time = ?, duration_minutes = ?, revenue = ? WHERE id = ?", (ride.end_time, ride.duration_minutes, ride.revenue, ride.id))
def db_get_last_ride(mac_address: str) -> Optional[Ride]:
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM rides WHERE mac_address = ? ORDER BY start_time DESC LIMIT 1", (mac_address,)).fetchone()
    return Ride(**row) if row else None
def db_get_all_rides() -> List[Ride]:
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM rides WHERE end_time IS NOT NULL ORDER BY start_time DESC").fetchall()
    return [Ride(**row) for row in rows]
def db_get_ride_history(mac_address: str) -> List[Ride]:
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn: conn.row_factory = sqlite3.Row; rows = conn.execute("SELECT * FROM rides WHERE mac_address = ? ORDER BY start_time DESC", (mac_address,)).fetchall()
    return [Ride(**row) for row in rows]
def db_delete_ride(ride_id: int):
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn: conn.execute("DELETE FROM rides WHERE id = ?", (ride_id,))
def db_clear_history(mac_address: str):
    with sqlite3.connect(CONFIG['DATABASE_FILE']) as conn: conn.execute("DELETE FROM rides WHERE mac_address = ?", (mac_address,))

# --- WebSocket & Tracker Core ---
class ConnectionManager:
    def __init__(self): self.active_connections: List[WebSocket] = []
    async def connect(self, ws: WebSocket): await ws.accept(); self.active_connections.append(ws)
    def disconnect(self, ws: WebSocket): self.active_connections.remove(ws)
    async def broadcast(self, msg: Dict[str, Any]):
        for conn in self.active_connections:
            if conn.client_state == WebSocketState.CONNECTED: await conn.send_json(msg)

WEBSOCKET_MANAGER = ConnectionManager()
LOGGER = setup_logging(WEBSOCKET_MANAGER)
setup_database()

class KartTracker:
    def __init__(self):
        self.karts: Dict[str, Kart] = self.load_karts_from_file()
        self.ble_queue = asyncio.Queue()
        self.signal_test_active = False
        self.signal_test_task: Optional[asyncio.Task] = None

    def load_karts_from_file(self):
        try:
            with open(CONFIG["KART_DATA_FILE"], 'r', encoding='utf-8') as f: data = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError): return {}
        loaded_karts = {}
        kart_fields = {f.name for f in fields(Kart)}
        for mac, kart_data in data.items():
            filtered_data = {k: v for k, v in kart_data.items() if k in kart_fields}
            loaded_karts[mac] = Kart(**filtered_data)
        if loaded_karts: LOGGER.info(f"Am încărcat {len(loaded_karts)} karturi.")
        return loaded_karts

    def save_karts_to_file(self):
        with open(CONFIG["KART_DATA_FILE"], 'w', encoding='utf-8') as f: json.dump({mac: kart.to_dict() for mac, kart in self.karts.items()}, f, indent=4)

    def _detection_callback(self, device: BLEDevice, ad: AdvertisementData):
        if ad.manufacturer_data.get(CONFIG["MIKROTIK_COMPANY_ID"]): self.ble_queue.put_nowait((device.address, ad.rssi))

    async def scanner_task(self):
        scanner = BleakScanner(self._detection_callback)
        while True:
            try:
                LOGGER.info("Scannerul pornește...")
                await scanner.start()
                await asyncio.sleep(3600) # Restart periodically
                await scanner.stop()
                LOGGER.info("Repornire programată a scannerului.")
            except Exception as e:
                LOGGER.error(f"Eroare scanner: {e}. Repornire în 10s.")
                await asyncio.sleep(10)

    async def processor_task(self):
        while True:
            try:
                if self.signal_test_active: await asyncio.sleep(1); continue
                while not self.ble_queue.empty():
                    mac, rssi = self.ble_queue.get_nowait()
                    if mac not in self.karts:
                        LOGGER.info(f"DESCOPERIRE: Kart nou '{mac}' detectat.")
                        self.karts[mac] = Kart(mac_address=mac, name=f"Kart-{mac.replace(':', '')[-4:]}")
                    self.karts[mac].process_signal(rssi)
                for kart in self.karts.values():
                    kart.check_ride_confirmation()
                    kart.check_for_disappearance()
                await self.broadcast_kart_updates()
                await asyncio.sleep(CONFIG["LIVE_UI_UPDATE_SECONDS"])
            except Exception as e:
                LOGGER.error(f"Eroare în procesor: {e}", exc_info=True)
                await asyncio.sleep(5)

    async def run_signal_test(self, mac_address: str):
        self.signal_test_active = True; LOGGER.info(f"Pornire test semnal pentru {mac_address}...")
        async def test_callback(device: BLEDevice, ad: AdvertisementData):
            if device.address == mac_address: await WEBSOCKET_MANAGER.broadcast({"type": "signal_test_update", "data": {"rssi": ad.rssi}})
        test_scanner = BleakScanner(test_callback)
        await test_scanner.start()
        while self.signal_test_active: await asyncio.sleep(0.5)
        await test_scanner.stop()
        LOGGER.info(f"Test semnal pentru {mac_address} oprit.")

    async def broadcast_kart_updates(self):
        await WEBSOCKET_MANAGER.broadcast({"type": "kart_update", "data": sorted([k.to_dict() for k in self.karts.values()], key=lambda x: x['name'])})

# --- FastAPI App & WebSocket ---
KART_TRACKER = KartTracker()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    LOGGER.info("Aplicația pornește...")
    asyncio.create_task(KART_TRACKER.scanner_task())
    asyncio.create_task(KART_TRACKER.processor_task())
    asyncio.create_task(github_pusher_task())
    yield
    # Shutdown
    LOGGER.info("Aplicația se oprește...")
    KART_TRACKER.save_karts_to_file()

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def get_root(): return FileResponse("index.html")

@app.get("/revenue")
async def get_revenue_page(): return FileResponse("revenue.html")

@app.get("/api/revenue/summary")
async def get_revenue_summary():
    """API endpoint to provide a summary of all revenue data for external apps."""
    all_rides = db_get_all_rides()
    min_duration = CONFIG.get("MINIMUM_RIDE_DURATION_FOR_REVENUE", 0)
    valid_rides = [r for r in all_rides if r.duration_minutes is not None and r.duration_minutes >= min_duration]

    total_revenue = sum(r.revenue for r in valid_rides if r.revenue is not None)
    total_rides = len(valid_rides)
    total_minutes = sum(r.duration_minutes for r in valid_rides if r.duration_minutes is not None)
    average_ride_value = (total_revenue / total_rides) if total_rides > 0 else 0

    return JSONResponse(content={
        "total_revenue": total_revenue,
        "total_rides": total_rides,
        "total_minutes": total_minutes,
        "average_ride_value": average_ride_value,
        "rides": [r.__dict__ for r in valid_rides]
    })

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await WEBSOCKET_MANAGER.connect(ws)
    try:
        await ws.send_json({"type": "config_update", "data": CONFIG})
        await KART_TRACKER.broadcast_kart_updates()
        LOGGER.info("Client nou conectat la interfață.")

        while True:
            data = await ws.receive_json()
            action = data.get("action")
            mac = data.get("mac_address")

            if action == "start_signal_test" and mac:
                if KART_TRACKER.signal_test_task: KART_TRACKER.signal_test_task.cancel()
                KART_TRACKER.signal_test_task = asyncio.create_task(KART_TRACKER.run_signal_test(mac))
            elif action == "stop_signal_test":
                if KART_TRACKER.signal_test_task: KART_TRACKER.signal_test_task.cancel()
            elif action == "update_settings":
                settings = data.get("settings", {})
                for key, value in settings.items():
                    if key in CONFIG: CONFIG[key] = value if isinstance(value, dict) else type(CONFIG[key])(value)
                with open(CONFIG["CONFIG_FILE"], 'w', encoding='utf-8') as f: json.dump(CONFIG, f, indent=4)
                await WEBSOCKET_MANAGER.broadcast({"type": "config_update", "data": CONFIG})
                LOGGER.info("Setările sistemului au fost actualizate de client.")
            elif action == "update_kart_data":
                if mac in KART_TRACKER.karts:
                    KART_TRACKER.karts[mac].name = data.get("name")
                    KART_TRACKER.karts[mac].notes = data.get("notes")
                    KART_TRACKER.karts[mac].category = data.get("category")
            elif action == "add_virtual_kart":
                v_mac = f"VIRTUAL:{len([k for k in KART_TRACKER.karts if k.startswith('VIRTUAL')]) + 1:04d}"
                KART_TRACKER.karts[v_mac] = Kart(mac_address=v_mac, name=f"Kart Virtual {v_mac[-4:]}", is_virtual=True)
                LOGGER.info(f"Kart virtual '{v_mac}' creat.")
            elif action == "toggle_virtual_ride" and mac in KART_TRACKER.karts and KART_TRACKER.karts[mac].is_virtual:
                if KART_TRACKER.karts[mac].status == "IN_USE": KART_TRACKER.karts[mac].transition_to("STATIONARY")
                else: KART_TRACKER.karts[mac].transition_to("IN_USE")
            elif action == "delete_kart" and mac in KART_TRACKER.karts:
                LOGGER.warning(f"Kartul '{KART_TRACKER.karts[mac].name}' a fost șters de client.")
                del KART_TRACKER.karts[mac]; db_clear_history(mac)
            elif action == "prune_karts":
                threshold = time.time() - (CONFIG['PRUNE_KART_THRESHOLD_DAYS'] * 86400)
                pruned_karts = [k for k, v in KART_TRACKER.karts.items() if not v.is_virtual and v.last_seen > 0 and v.last_seen < threshold]
                for k_mac in pruned_karts:
                    LOGGER.warning(f"Curățare kart inactiv: {KART_TRACKER.karts[k_mac].name}")
                    del KART_TRACKER.karts[k_mac]
                LOGGER.info(f"Am curățat {len(pruned_karts)} karturi inactive.")
            elif action == "get_ride_history" and mac:
                history = db_get_ride_history(mac)
                await ws.send_json({"type": "ride_history", "mac": mac, "data": [h.__dict__ for h in history]})
            elif action == "delete_ride":
                db_delete_ride(data.get("ride_id"))
                history = db_get_ride_history(mac)
                await ws.send_json({"type": "ride_history", "mac": mac, "data": [h.__dict__ for h in history]})
            elif action == "get_revenue_data":
                await ws.send_json({
                    "type": "revenue_data",
                    "data": {
                        "rides": [r.__dict__ for r in db_get_all_rides()],
                        "karts": [k.to_dict() for k in KART_TRACKER.karts.values()]
                    }
                })

            KART_TRACKER.save_karts_to_file()
            await KART_TRACKER.broadcast_kart_updates()

    except WebSocketDisconnect:
        LOGGER.info("Clientul interfeței s-a deconectat.")
        WEBSOCKET_MANAGER.disconnect(ws)
    except Exception as e:
        LOGGER.error(f"Eroare WebSocket: {e}", exc_info=True)

if __name__ == "__main__":
    import uvicorn
    # Run on 0.0.0.0 to make it accessible on the local network
    uvicorn.run(app, host="localhost", port=8000)