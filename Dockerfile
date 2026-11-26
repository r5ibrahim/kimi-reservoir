# kimi-reservoir: gateway + Playwright Chromium (+ optional noVNC desktop for first-time logins)
ARG PLAYWRIGHT_VERSION=1.65.2
FROM mcr.microsoft.com/playwright/python:v${PLAYWRIGHT_VERSION}-noble
ARG PLAYWRIGHT_VERSION

# Headed-login desktop (only used by the `login` compose service): Xvfb + fluxbox + x11vnc + noVNC
RUN apt-get update \
 && apt-get install -y --no-install-recommends xvfb x11vnc fluxbox novnc websockify tini python3-venv \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md alembic.ini ./
COPY src ./src
COPY migrations ./migrations
COPY config ./config
COPY docker ./docker

# Own virtualenv, so pip never touches Debian-managed Python packages (e.g. typing_extensions
# pulled in by websockify). Playwright is pinned to the version whose Chromium build ships in the
# base image. Editable install keeps alembic.ini / migrations / config next to the code.
RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir "playwright==${PLAYWRIGHT_VERSION}" -e ".[postgres]" \
 && chmod +x docker/*.sh \
 && mkdir -p /data && chown -R pwuser:pwuser /data /app

USER pwuser
ENV PATH=/opt/venv/bin:$PATH \
    RESERVOIR_DATA_DIR=/data \
    RESERVOIR_HOST=0.0.0.0 \
    RESERVOIR_SELECTORS_FILE=/app/config/selectors.yaml \
    PYTHONUNBUFFERED=1

EXPOSE 8787
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["pool", "serve"]
