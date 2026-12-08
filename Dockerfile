FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml ./
COPY minitemporal ./minitemporal
RUN pip install --no-cache-dir .

COPY examples ./examples
COPY scripts ./scripts

EXPOSE 8000
CMD ["python", "-m", "minitemporal", "api", "--host", "0.0.0.0", "--port", "8000"]
