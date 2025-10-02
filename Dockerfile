# Simple, small image
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# System deps (certs)
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*

# Copy code and install deps
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Make folders for runtime mounts (auth, schemas)
# Make folders for runtime mounts (auth, schemas)
# Make folders for runtime mounts (auth, schemas)
RUN mkdir -p /app/auth /app/schemas
COPY service.py ./service.py
COPY schemas ./schemas

EXPOSE 3003
CMD ["python", "service.py"]
