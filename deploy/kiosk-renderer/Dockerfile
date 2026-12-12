FROM python:3.13-slim-trixie

ENV PLAYWRIGHT_BROWSERS_PATH=/opt/playwright \
    PATH="/opt/preview/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN --mount=from=ghcr.io/astral-sh/uv:0.13.14,source=/uv,target=/bin/uv \
    uv venv --python /usr/local/bin/python /opt/preview \
    && uv pip install --python /opt/preview/bin/python --no-cache --only-binary :all: playwright==1.66.0 Pillow==13.0.0 \
    && python -m playwright install --with-deps --only-shell chromium \
    && chmod -R a+rX /opt/playwright \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 preview \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /tmp preview

WORKDIR /app
COPY tools/__init__.py tools/kiosk_preview.py tools/kiosk_renderer.py tools/kiosk_demo.html tools/
COPY src/brilliant_kiosk_client/*.py src/brilliant_kiosk_client/

ENV PYTHONPATH=src HOME=/tmp
USER 10001:10001
RUN --network=none python -m tools.kiosk_preview
ENTRYPOINT ["python", "-m", "tools.kiosk_preview"]
