FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt scripts/install.sh ./
RUN sh install.sh && useradd --create-home --uid 10001 moderation
COPY --chown=moderation:moderation . .
RUN mkdir -p logs /fixtures && chown moderation:moderation logs load /fixtures
USER moderation
CMD ["python", "-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
