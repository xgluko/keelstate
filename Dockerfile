# Keelstate container image.
# ZeroFS is not bundled: the image runs scripts/install-keelstate.sh, which downloads the pinned
# upstream ZeroFS 2.3.7 release and verifies its SHA-256.
#
# Build:  docker build -t keelstate .
# Demo:   docker run --rm --device /dev/fuse --cap-add SYS_ADMIN --security-opt apparmor=unconfined keelstate
# FUSE is required to mount datasets.
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      bash ca-certificates curl git fuse3 python3 unzip util-linux procps coreutils \
 && rm -rf /var/lib/apt/lists/*

# Pinned upstream rclone 1.76.0 (Debian's package lacks `rclone serve s3`).
RUN curl -sSfLO https://github.com/rclone/rclone/releases/download/v1.76.0/rclone-v1.76.0-linux-amd64.zip  && echo "b00f00b3266c3764413afe599d3ec316f6f43b3e0ea8a0bc1d186d2133e46df7  rclone-v1.76.0-linux-amd64.zip" | sha256sum -c -  && unzip -q rclone-v1.76.0-linux-amd64.zip  && install -m 0755 rclone-v1.76.0-linux-amd64/rclone /usr/local/bin/rclone  && rm -rf rclone-v1.76.0-linux-amd64 rclone-v1.76.0-linux-amd64.zip

WORKDIR /opt/keelstate
COPY . /opt/keelstate

RUN scripts/install-keelstate.sh --prefix /opt/keelstate-install --bin-dir /usr/local/bin \
 && ln -sfn /opt/keelstate-install/bin/zerofs /opt/keelstate/bin/zerofs

ENV GRAIL_PREFIX=/opt/keelstate-install
CMD ["demo/takeover-failback-demo.sh", "--fast"]
