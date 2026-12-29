FROM python:3.14-alpine
RUN pip install --no-cache-dir aiohttp==3.14.5
COPY sync.py /
CMD ["python", "-u", "/sync.py"]
