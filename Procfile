
web: gunicorn app:app --bind 0.0.0.0:$PORT --workers 4 --timeout 120
worker: python -c "from app import start_streamer; start_streamer()"