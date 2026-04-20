# ── Stage 1: Build FreeSWITCH with required modules ───────────────────────────
FROM debian:bookworm-slim AS builder

ARG FREESWITCH_VERSION=1.10.11

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential autoconf automake libtool pkg-config git wget ca-certificates \
    libssl-dev libpcre3-dev libspeexdsp-dev libldns-dev libedit-dev \
    libavformat-dev libswscale-dev liblua5.2-dev libopus-dev \
    libsndfile1-dev libtiff-dev libcurl4-openssl-dev \
    yasm nasm unzip python3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

RUN wget -q https://files.freeswitch.org/releases/freeswitch/freeswitch-${FREESWITCH_VERSION}.-release.tar.gz \
    -O freeswitch.tar.gz \
    && tar xzf freeswitch.tar.gz \
    && mv freeswitch-${FREESWITCH_VERSION}.* freeswitch

WORKDIR /src/freeswitch

# Enable only the modules we need; disable everything else
COPY modules.conf modules.conf

RUN ./configure \
    --prefix=/usr/local/freeswitch \
    --enable-core-pgsql-support \
    --disable-silent-rules \
    && make -j"$(nproc)" \
    && make install \
    && make cd-sounds-install cd-moh-install

# ── Stage 2: Runtime image ────────────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    libssl3 libpcre3 libspeexdsp1 libedit2 libopus0 \
    libsndfile1 libtiff6 libcurl4 libavformat59 libswscale6 \
    ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/freeswitch /usr/local/freeswitch

# Copy our configuration overlays (dialplan, SIP profiles, etc.)
COPY conf/ /usr/local/freeswitch/conf/

RUN groupadd -r freeswitch && useradd -r -g freeswitch freeswitch \
    && chown -R freeswitch:freeswitch /usr/local/freeswitch

USER freeswitch

ENV PATH="/usr/local/freeswitch/bin:$PATH"

EXPOSE 5060/udp 5080/udp 5060/tcp 5080/tcp 8021/tcp 16384-32768/udp

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["/usr/local/freeswitch/bin/freeswitch", "-nobackground", "-nf", "-nc"]
