FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party/reticulum-go ./third_party/reticulum-go
RUN go mod download
COPY . .
RUN mkdir /out && CGO_ENABLED=0 go build -trimpath -o /out/huginn-core .
RUN go build -trimpath -buildmode=c-shared -o /out/libhuginn_messenger.so .
FROM scratch AS library
COPY --from=build /out/libhuginn_messenger.so /out/libhuginn_messenger.h /
FROM debian:bookworm-slim AS runtime
RUN useradd --uid 10001 --create-home rns && mkdir -p /data/rns && chown -R rns:rns /data
COPY --from=build /out/huginn-core /usr/local/bin/huginn-core
COPY --chown=rns:rns thick-conf.conf /data/config.conf
USER rns
WORKDIR /data
VOLUME ["/data"]
ENTRYPOINT ["huginn-core", "--db", "/data/core.db", "--rns-config", "/data/rns/config"]
