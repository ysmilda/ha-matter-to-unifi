FROM python:3.14-alpine
RUN pip install --no-cache-dir aiohttp==3.14.5
COPY sync.py /
LABEL io.hass.version="0.1.0" io.hass.type="app" io.hass.arch="aarch64|amd64"
CMD ["python", "-u", "/sync.py"]
