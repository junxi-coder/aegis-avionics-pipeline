# Stage 1: Build dependencies in a full environment
FROM python:3.11-slim-bookworm AS builder
WORKDIR /build
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# Stage 2: Production Distroless image (NO shell, NO package manager, non-root)
FROM gcr.io/distroless/python3-debian12:nonroot
WORKDIR /app

COPY --from=builder /install /usr/local
COPY gateway.py /app/gateway.py
COPY ew_processor.py /app/ew_processor.py
COPY index.html /app/index.html

ENV PYTHONPATH=/usr/local/lib/python3.11/site-packages
EXPOSE 8000

# Distroless has no shell, so we must use JSON exec-form CMD
CMD ["-m", "uvicorn", "gateway:app", "--host", "0.0.0.0", "--port", "8000"]
