import asyncio
import os
import pymongo
import certifi
from datetime import datetime
from threading import Thread
from http.server import BaseHTTPRequestHandler, HTTPServer
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from dotenv import load_dotenv

load_dotenv()

# ====================== CONFIG ======================
MONGO_URI = os.environ.get('MONGO_URI')
MONGO_DB = os.environ.get('MONGO_DB', 'telegram_sessions')
API_ID = int(os.environ.get('API_ID'))
API_HASH = os.environ.get('API_HASH')

# Connect to MongoDB
mongo_client = pymongo.MongoClient(MONGO_URI, tls=True, tlsCAFile=certifi.where())
db = mongo_client[MONGO_DB]
sessions_collection = db['sessions']
messages_collection = db['messages_to_forward']

current_listener = {
    "phone": None,
    "client": None
}

async def start_listener(phone_number, session_string, session_id):
    print(f"🎧 [LISTENER] Starting for {phone_number}")
    
    client = TelegramClient(StringSession(session_string), API_ID, API_HASH)
    await client.connect()

    if not await client.is_user_authorized():
        print(f"❌ [LISTENER] Session {phone_number} is NOT authorized.")
        return

    @client.on(events.NewMessage(incoming=True))
    async def handler(event):
        try:
            sender = await event.get_sender()
            sender_name = getattr(sender, 'first_name', 'Unknown')
            sender_username = getattr(sender, 'username', None)
            chat_title = getattr(event.chat, 'title', 'Direct Message')

            # Save message to MongoDB so the Cloudflare Worker can forward it
            payload = {
                "sessionId": str(session_id),
                "phoneNumber": phone_number,
                "messageText": event.raw_text,
                "fromUsername": sender_username,
                "fromName": sender_name,
                "chatId": event.chat_id,
                "chatTitle": chat_title,
                "isOutgoing": False,
                "timestamp": int(event.date.timestamp()),
                "messageId": event.id,
                "delivered": False,
                "savedAt": datetime.utcnow().isoformat()
            }

            messages_collection.insert_one(payload)
            print(f"💾 [LISTENER] Saved message from {sender_name} to MongoDB (ID: {event.id})")

        except Exception as e:
            print(f"❌ [LISTENER] Error handling message: {e}")

    print(f"✅ [LISTENER] Active and running for {phone_number}")
    
    current_listener["phone"] = phone_number
    current_listener["client"] = client
    
    await client.run_until_disconnected()

async def stop_current_listener():
    if current_listener["client"]:
        print(f"🛑 [LISTENER] Stopping listener for {current_listener['phone']}")
        try:
            await current_listener["client"].disconnect()
        except:
            pass
        current_listener["phone"] = None
        current_listener["client"] = None

async def main():
    print("🚀 [MAIN] Starting Telegram Message Listener...")
    
    while True:
        try:
            active_session = sessions_collection.find_one({"Active": "Yes"})
            
            if active_session and active_session.get('session_string'):
                phone = active_session['phone_number']
                session_id = active_session.get('_id')
                
                if current_listener["phone"] != phone:
                    await stop_current_listener()
                    print(f"🔄 [MAIN] Switching to {phone}")
                    asyncio.create_task(start_listener(phone, active_session['session_string'], session_id))
            else:
                if current_listener["phone"]:
                    print("🛑 [MAIN] No active session in DB. Stopping listener.")
                    await stop_current_listener()

        except Exception as e:
            print(f"❌ [MAIN] Error in main loop: {e}")

        await asyncio.sleep(1) # Reduced to 1 second for faster switching

class HealthCheckHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-type', 'text/plain')
        self.end_headers()
        self.wfile.write(b"Listener is running!")
    def log_message(self, format, *args):
        pass

def run_web_server():
    port = int(os.environ.get('PORT', 8080))
    server = HTTPServer(('0.0.0.0', port), HealthCheckHandler)
    print(f"🌐 [MAIN] Fake Web Server running on port {port}")
    server.serve_forever()

if __name__ == '__main__':
    web_thread = Thread(target=run_web_server, daemon=True)
    web_thread.start()
    asyncio.run(main())
