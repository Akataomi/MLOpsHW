FROM python:3.12.10-slim
WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir -r requirements.lock && pip check
COPY data data
COPY conf conf
COPY prompts prompts
COPY nimbus nimbus
COPY tests tests
COPY tools tools
ENV PYTHONUNBUFFERED=1
CMD ["uvicorn","nimbus.api:factory","--factory","--host","0.0.0.0","--port","8000"]
