FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN python3 -m pip install --no-cache-dir -r requirements.txt
COPY bot.py adapters.py store.py ./
CMD ["python3", "-u", "bot.py"]
