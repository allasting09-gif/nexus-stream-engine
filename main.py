import os
import asyncio
import time
import sqlite3
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="NexusStream Engine", description="High-Throughput Real-Time Stream Processing Pipeline")

# CORS защита, чтобы браузер не ругался на асинхронные запросы
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Очередь в оперативной памяти (In-Memory Buffer)
data_queue = asyncio.Queue(maxsize=50000)

metrics = {
    "total_received": 0,
    "total_processed": 0,
    "current_rps": 0,
    "queue_size": 0
}

stress_test_task = None

class StressControl(BaseModel):
    rps: int

def init_db():
    conn = sqlite3.connect("telemetry.db")
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp REAL,
            service_name TEXT,
            event_type TEXT,
            execution_time_ms REAL
        )
    """)
    conn.commit()
    conn.close()

init_db()

# Воркер, который пишет в БД пачками (снижает нагрузку на диск в 1000 раз)
async def db_batch_worker():
    while True:
        batch = []
        start_time = time.time()
        while len(batch) < 500 and (time.time() - start_time) < 0.1:
            if not data_queue.empty():
                item = await data_queue.get()
                batch.append(item)
                data_queue.task_done()
            else:
                await asyncio.sleep(0.01)

        if batch:
            try:
                conn = sqlite3.connect("telemetry.db")
                cursor = conn.cursor()
                cursor.execute("PRAGMA synchronous = OFF")
                cursor.execute("PRAGMA journal_mode = WAL")
                cursor.executemany(
                    "INSERT INTO logs (timestamp, service_name, event_type, execution_time_ms) VALUES (?, ?, ?, ?)",
                    batch
                )
                conn.commit()
                conn.close()
                metrics["total_processed"] += len(batch)
            except Exception as e:
                print(f"Database batch write error: {e}")

# Считаем точный RPS каждую секунду
async def rps_calculator():
    last_received = 0
    while True:
        await asyncio.sleep(1.0)
        current_received = metrics["total_received"]
        metrics["current_rps"] = current_received - last_received
        last_received = current_received
        metrics["queue_size"] = data_queue.qsize()

# Асинхронный пакетный генератор логов (пробивает лимиты планировщика Windows)
async def load_generator_loop(target_rps: int):
    global metrics
    if target_rps <= 0:
        return
        
    # Генерируем пачки данных 20 раз в секунду
    ticks_per_second = 20
    batch_size = max(1, target_rps // ticks_per_second)
    delay = 1.0 / ticks_per_second
    
    while True:
        metrics["total_received"] += batch_size
        for _ in range(batch_size):
            if not data_queue.full():
                await data_queue.put((time.time(), "auth_service", "user_login", 22.5))
                
        await asyncio.sleep(delay)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(db_batch_worker())
    asyncio.create_task(rps_calculator())

# Фронтенд запрашивает этот эндпоинт раз в секунду
@app.get("/api/v1/metrics")
async def get_metrics():
    return metrics

@app.post("/api/v1/stress/start")
async def start_stress(control: StressControl):
    global stress_test_task
    if stress_test_task:
        stress_test_task.cancel()
    stress_test_task = asyncio.create_task(load_generator_loop(control.rps))
    return {"status": "started", "rps": control.rps}

@app.post("/api/v1/stress/stop")
async def stop_stress():
    global stress_test_task
    if stress_test_task:
        stress_test_task.cancel()
        stress_test_task = None
    metrics["current_rps"] = 0
    metrics["queue_size"] = 0
    return {"status": "stopped"}

@app.get("/", response_class=HTMLResponse)
async def read_dashboard():
    if not os.path.exists("index.html"):
        return "<h1>Ошибка: Файл index.html не найден!</h1>"
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()
