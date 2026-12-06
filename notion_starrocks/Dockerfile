FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /app/notion_starrocks/requirements.txt
RUN pip install --no-cache-dir -r /app/notion_starrocks/requirements.txt
COPY . /app/notion_starrocks
ENV NS_HOST=0.0.0.0 NS_PORT=8000
EXPOSE 8000
CMD ["python", "-m", "notion_starrocks"]
