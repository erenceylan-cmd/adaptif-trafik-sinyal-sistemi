FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
# SUMO ikili dosyası X11/GL kütüphanelerine bağlı (GUI kullanılmasa da yüklenmeli)
RUN apt-get update \
 && apt-get install -y --no-install-recommends libx11-6 libxext6 libxrender1 libgl1 libatomic1 libexpat1 \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir -r requirements.txt
# SUMO gerçekten çalışabiliyor mu? (çalışmazsa build burada hata verir)
RUN set -e; sumo --version > /tmp/v.txt; head -1 /tmp/v.txt

COPY . .
