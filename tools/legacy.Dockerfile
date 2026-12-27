FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./
COPY bot/requirements.txt ./bot/
RUN python -m pip install --no-cache-dir -r requirements.txt -r bot/requirements.txt httpx==0.27.2
COPY . ./
ENV PYTHONDONTWRITEBYTECODE=1 COMMANDS_FILE=/app/bot/commands.yml BOT_MESSAGES_PATH=/app/bot/messages.yml
USER 65534:65534
CMD ["python", "-m", "unittest", "discover", "-s", "tests", "-v"]
