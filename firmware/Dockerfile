FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    netcat-openbsd \
    tar \
    && rm -rf /var/lib/apt/lists/*

ARG TARGETARCH
RUN case "$TARGETARCH" in \
      amd64) archive_arch=64bit ;; \
      arm64) archive_arch=ARM64 ;; \
      *) exit 1 ;; \
    esac \
    && curl -fsSL "https://github.com/arduino/arduino-cli/releases/download/v1.5.1/arduino-cli_1.5.1_Linux_${archive_arch}.tar.gz" \
    | tar xz -C /usr/local/bin

RUN arduino-cli core install arduino:avr
RUN arduino-cli lib install "DHT sensor library"
COPY dht11-ldr /firmware/dht11-ldr
COPY flash.sh /flash.sh
CMD ["/flash.sh"]
