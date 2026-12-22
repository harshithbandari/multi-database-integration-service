FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir '.[databases]' && useradd --create-home --uid 10001 integration
RUN mkdir -p /app/.run && chown -R integration:integration /app/.run
USER integration
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "integration"]
