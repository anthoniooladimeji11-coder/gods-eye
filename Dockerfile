FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py live_extra.json sats_cache.json ./
COPY pulse ./pulse
ENV PULSE_PUBLIC=1 PORT=8765 PYTHONUNBUFFERED=1
EXPOSE 8765
CMD ["python3", "server.py"]
