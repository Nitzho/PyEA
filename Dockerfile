# ---- Stage 1: install the CURRENT MetaTrader 5 using Wine *staging* (stable trips the installer's anti-debug check) ----
FROM ubuntu:22.04 AS mt5install
ENV DEBIAN_FRONTEND=noninteractive DISPLAY=:99 WINEARCH=win64 WINEPREFIX=/root/.wine WINEDLLOVERRIDES="mscoree,mshtml="
RUN dpkg --add-architecture i386 && apt-get update && apt-get install -y --no-install-recommends ca-certificates curl gnupg wget xvfb x11-utils procps && \
    mkdir -pm755 /etc/apt/keyrings && \
    wget -O /etc/apt/keyrings/winehq-archive.key https://dl.winehq.org/wine-builds/winehq.key && \
    wget -NP /etc/apt/sources.list.d/ https://dl.winehq.org/wine-builds/ubuntu/dists/jammy/winehq-jammy.sources && \
    apt-get update && apt-get install -y --install-recommends winehq-staging && rm -rf /var/lib/apt/lists/*
COPY install_mt5.sh /install_mt5.sh
RUN wget -q -O /tmp/mt5setup.exe https://download.mql5.com/cdn/web/metaquotes.software.corp/mt5/mt5setup.exe && \
    xvfb-run -a bash /install_mt5.sh && \
    test "$(stat -c %s "/root/.wine/drive_c/Program Files/MetaTrader 5/terminal64.exe")" -gt 100000000

# ---- Stage 2: runtime (Wine stable, as before) ----
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
ENV DISPLAY=:99
ENV WINEPREFIX=/root/.wine
ENV WINEARCH=win64
ENV WINEDLLOVERRIDES="mscoree,mshtml="
ENV PORT=8080

# 1. Install base tools + WineHQ stable
RUN dpkg --add-architecture i386 && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        gnupg \
        wget \
        unzip \
        xvfb \
        x11-utils \
        imagemagick \
        python3 \
        python3-pip && \
    mkdir -pm755 /etc/apt/keyrings

COPY winehq.key* /tmp/
COPY winehq-jammy.sources* /tmp/
RUN if [ -f /tmp/winehq.key ]; then \
        mv /tmp/winehq.key /etc/apt/keyrings/winehq-archive.key; \
    else \
        wget -O /etc/apt/keyrings/winehq-archive.key https://dl.winehq.org/wine-builds/winehq.key; \
    fi && \
    if [ -f /tmp/winehq-jammy.sources ]; then \
        mv /tmp/winehq-jammy.sources /etc/apt/sources.list.d/winehq-jammy.sources; \
    else \
        wget -NP /etc/apt/sources.list.d/ https://dl.winehq.org/wine-builds/ubuntu/dists/jammy/winehq-jammy.sources; \
    fi && \
    apt-get update && \
    apt-get install -y --install-recommends winehq-stable && \
    rm -rf /var/lib/apt/lists/*

# 2. Install Windows embedded Python 3.10 + numpy==1.26.4 + MetaTrader5 + rpyc==5.0.1 wheels (single install; never overlay a second numpy) into Wine drive_c
RUN mkdir -p /root/.wine/drive_c/Python310/Lib/site-packages
COPY python-3.10.11-embed-amd64.zip* /tmp/
RUN if [ -f /tmp/python-3.10.11-embed-amd64.zip ]; then \
        mv /tmp/python-3.10.11-embed-amd64.zip /tmp/python-embed.zip; \
    else \
        wget --tries=10 --retry-connrefused --waitretry=3 --continue \
            https://www.python.org/ftp/python/3.10.11/python-3.10.11-embed-amd64.zip \
            -O /tmp/python-embed.zip; \
    fi && \
    unzip -q /tmp/python-embed.zip -d /root/.wine/drive_c/Python310 && \
    rm -f /tmp/python-embed.zip && \
    printf "python310.zip\n.\nLib\\site-packages\nimport site\n" > /root/.wine/drive_c/Python310/python310._pth && \
    pip3 download --only-binary=:all: --platform win_amd64 --python-version 3.10 \
        -d /tmp/win_wheels "numpy==1.26.4" MetaTrader5 rpyc==5.0.1 && \
    for whl in /tmp/win_wheels/*.whl; do \
        unzip -q -o "$whl" -d /root/.wine/drive_c/Python310/Lib/site-packages; \
    done && \
    rm -rf /tmp/win_wheels

WORKDIR /app

# 3. Install Linux Python dependencies
COPY requirements.txt /app/requirements.txt
RUN pip3 install --no-cache-dir -r /app/requirements.txt && \
    pip3 install --no-cache-dir --no-deps mt5linux==0.1.9

# 4. Copy app files and unpack MT5 terminal + servers.dat
COPY . /app

COPY --from=mt5install ["/root/.wine/drive_c/Program Files/MetaTrader 5", "/root/.wine/drive_c/Program Files/MetaTrader 5"]
RUN mkdir -p "/root/.wine/drive_c/Program Files/MetaTrader 5/Config" && \
    if [ -f /app/servers.dat ]; then cp /app/servers.dat "/root/.wine/drive_c/Program Files/MetaTrader 5/Config/servers.dat"; fi && \
    rm -f /app/terminal64.zip.* /app/terminal64.zip && \
    ls -la "/root/.wine/drive_c/Program Files/MetaTrader 5/"

RUN chmod +x /app/start.sh

EXPOSE 8080

CMD ["/app/start.sh"]
