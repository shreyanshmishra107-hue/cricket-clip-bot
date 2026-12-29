
import os
import threading
from flask import Flask, jsonify
from werkzeug.serving import make_server

app = Flask(__name__)

@app.route("/")
def home():
    return jsonify({
        "status": "online",
        "service": "Cricket Clip Bot"
    })

@app.route("/health")
def health():
    return jsonify({
        "status": "healthy"
    })

def run_bot():
    import willow_crex_clipbot
    willow_crex_clipbot.main()

if __name__ == "__main__":
    bot_thread = threading.Thread(
        target=run_bot,
        daemon=True
    )
    bot_thread.start()

    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
