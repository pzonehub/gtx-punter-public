FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PUNTER_HOME=/app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY punter ./punter
COPY schema ./schema
COPY strategy ./strategy
RUN useradd -m punter && mkdir -p logs && chown punter logs /app
USER punter
