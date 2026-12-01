FROM python:3.13-slim
WORKDIR /app
COPY reticulum/ ./reticulum/
RUN pip install --no-cache-dir ./reticulum \
    && useradd --uid 10001 --create-home rns \
    && mkdir -p /data/rns && chown -R rns:rns /data
USER rns
VOLUME ["/data"]
ENTRYPOINT ["huginn-core", "--state", "/data"]
CMD ["run"]
