import websocket
import json
import threading
import time
import requests
from collections import defaultdict
from datetime import datetime

# =========================
# НИК КАНАЛА
# =========================
CHANNEL_NAME = "mokrivskiy622"

WS_URL = "wss://ws-us2.pusher.com/app/32cbd69e4b950bf97679?protocol=7&client=js&version=7.0.3"

message_count = defaultdict(int)
total_messages = 0
stream_start = None
CHATROOM_ID = None
ws_instance = None
stream_active = False


# =========================
# ПРОВЕРКА СТРИМА
# =========================
def check_stream_status():
    try:
        url = f"https://kick.com/api/v2/channels/{CHANNEL_NAME}"
        data = requests.get(url, timeout=10).json()
        livestream = data.get("livestream")

        if livestream:
            start_time = datetime.strptime(livestream["start_time"], "%Y-%m-%d %H:%M:%S")
            return True, start_time
        return False, None
    except:
        return False, None


def get_chatroom_id():
    try:
        url = f"https://kick.com/api/v2/channels/{CHANNEL_NAME}"
        data = requests.get(url, timeout=10).json()
        return data["chatroom"]["id"]
    except:
        return None


# =========================
# ТОП 25
# =========================
def print_top():
    print("\n🔥 ТОП 25 ЗА СТРИМ")
    top = sorted(message_count.items(), key=lambda x: x[1], reverse=True)

    for i, (user, count) in enumerate(top[:25], 1):
        print(f"{i}. {user} — {count}")

    uptime = datetime.now() - stream_start
    uptime_str = str(uptime).split(".")[0]

    print(f"\nВсего сообщений: {total_messages}")
    print(f"Стрим идёт: {uptime_str}")
    print("-" * 50)


def reset_stats():
    global message_count, total_messages
    message_count = defaultdict(int)
    total_messages = 0


# =========================
# HEARTBEAT (чтобы сокет не умирал)
# =========================
def heartbeat(ws):
    while stream_active:
        time.sleep(20)
        try:
            ws.send(json.dumps({"event": "pusher:ping", "data": {}}))
        except:
            break


# =========================
# ПОЛУЧЕНИЕ СООБЩЕНИЙ
# =========================
def on_message(ws, message):
    global total_messages

    try:
        data = json.loads(message)

        if data.get("event") == "App\\Events\\ChatMessageEvent":
            msg = data["data"]

            if isinstance(msg, str):
                msg = json.loads(msg)

            username = msg["sender"]["username"]
            text = msg["content"]

            message_count[username] += 1
            total_messages += 1

            print(f"{username}: {text}")

            # каждые 100 сообщений показываем топ
            if total_messages % 100 == 0:
                print_top()
    except:
        pass


# =========================
# ПОДКЛЮЧЕНИЕ К ЧАТУ
# =========================
def connect_to_chat():
    global ws_instance

    def on_open(ws):
        print("✅ Стрим начался — подключено к чату")

        ws.send(json.dumps({
            "event": "pusher:subscribe",
            "data": {"channel": f"chatrooms.{CHATROOM_ID}.v2"}
        }))

        threading.Thread(target=heartbeat, args=(ws,), daemon=True).start()

    ws_instance = websocket.WebSocketApp(
        WS_URL,
        on_open=on_open,
        on_message=on_message
    )

    ws_instance.run_forever()


# =========================
# МОНИТОРИНГ СТРИМА
# =========================
def monitor_stream():
    global stream_active, stream_start, CHATROOM_ID

    print("⏳ Бот запущен. Жду стрим...")

    while True:
        is_live, start_time = check_stream_status()

        if is_live and not stream_active:
            print("🚀 Стрим обнаружен!")
            stream_active = True
            stream_start = start_time
            reset_stats()
            CHATROOM_ID = get_chatroom_id()

            threading.Thread(target=connect_to_chat, daemon=True).start()

        elif not is_live and stream_active:
            print("🔴 Стрим закончился. Жду следующий...")
            stream_active = False
            if ws_instance:
                try:
                    ws_instance.close()
                except:
                    pass

        time.sleep(60)


# =========================
# СТАРТ
# =========================
monitor_stream()