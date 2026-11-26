# kimi-reservoir: gateway + Playwright Chromium (+ optional noVNC desktop for first-time logins)
ARG PLAYWRIGHT_VERSION=1.65.2
FROM mcr.microsoft.com/playwright/python:v${PLAYWRIGHT_VERSION}-noble

# Headed-login desktop (only used by the `login` compose service): Xvfb + fluxbox + x11vnc + noVNC
RUN apt-get update \
 && apt-get install -y --no-install-recommends xvfb x11vnc fluxbox novnc websockify tini \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md alembic.ini ./
COPY src ./src
COPY migrations ./migrations
COPY config ./config
COPY docker ./docker

# Editable install keeps alembic.ini / migrations / config next to the code.
RUN pip install --no-cache-dir -e ".[postgres]" \
 && chmod +x docker/*.sh \
 && mkdir -p /data && chown -R pwuser:pwuser /data /app

USER pwuser
ENV RESERVOIR_DATA_DIR=/data \
    RESERVOIR_HOST=0.0.0.0 \
    RESERVOIR_SELECTORS_FILE=/app/config/selectors.yaml \
    PYTHONUNBUFFERED=1

EXPOSE 8787
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["pool", "serve"]
