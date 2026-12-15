# Ring Of The Middle Earth

İki oyuncunun tarayıcıdan birbirine karşı oynadığı, sıra tabanlı bir strateji oyunudur.

## 🗺️ Genel bakış
- Light Side ve Dark Side oyuncuları aynı haritada karşılıklı oynar; Dark Side Ring Bearer'ın (Light Side'ın taşıdığı yüzük birimi) gerçek konumunu göremez.
- Oyun durumu bir mesaj kuyruğu kümesinde tutulur; üç Go sunucusu ve iki Java akış uygulaması bu küme üzerinde çalışır.
- Harita ve birim özellikleri yapılandırma dosyalarından okunur.
- Light Side rota risk analizi, Dark Side müdahale analizi isteyebilir.
- Olaylar tarayıcıya canlı akar.

## 📑 İçindekiler
- [Gereksinimler](#-gereksinimler)
- [Kurulum](#-kurulum)
- [Çalıştırma](#-çalıştırma)
- [Yapılandırma](#-yapılandırma)
- [Test](#-test)
- [Proje yapısı](#-proje-yapısı)

## 📋 Gereksinimler
- Docker ve Docker Compose ile çalıştırmak için: Docker (Compose eklentisiyle) ve make.
- Testler için: Go 1.22 ve make.
- Yarış denetimi testi için: Docker ve make.

## 📦 Kurulum
```sh
git clone <depo-adresi>
cd ring-of-the-middle-earth
```

## 🚀 Çalıştırma
### 🐳 Docker ile
```sh
make up    # tüm sistemi derleyip arka planda başlatır
```
- Tarayıcıdan `http://localhost` adresini aç; iki oyuncu için iki sekme aç, birinde LIGHT, ötekinde DARK seç ve "Start Game" düğmesine bas.
- `docker compose up --build` komutu aynı sistemi ön planda başlatır.
- `make down` komutu tüm kapları ve birimleri kaldırır.
- İlk başlatma Kafka kümesini, şemaları ve konuları kurduğu için birkaç dakika sürebilir.

## 🔧 Yapılandırma
- Go sunucusu: `KAFKA_BROKERS` (varsayılan `kafka-1:29092,kafka-2:29093,kafka-3:29094`), `SCHEMA_REGISTRY_URL` (varsayılan `http://schema-registry:8081`), `INSTANCE_ID` (varsayılan `go-1`), `HTTP_ADDR` (varsayılan `:8080`), `CONFIG_DIR` (varsayılan `/app/config`).
- Akış uygulamaları: `KAFKA_BROKERS`, `SCHEMA_REGISTRY_URL`, `STREAMS_APP_ID`, `MAP_CONFIG_PATH` (varsayılan `/app/config/map.conf`), `STREAMS_STATE_DIR`.
- Docker ile çalıştırırken bu değişkenler Compose dosyasında hazır gelir; değiştirmen gerekmez.
- Oyun kuralı ayarları (azami tur, tespitin kapalı olduğu tur sayısı) ve harita ile birim tanımları yapılandırma klasöründeki dosyalardadır.

## 🧪 Test
```sh
make test        # Go birim testleri; Docker ve Kafka gerekmez
make test-race   # yarış denetimiyle testler; kapsayıcıda çalışır
```

## 📁 Proje yapısı
- `option-b/`: Go oyun sunucusu (giriş noktası, oyun kuralları, API, Kafka bağlantısı, testler).
- `kafka/`: Avro şemaları, şema kayıt betiği ve iki Java akış uygulaması.
- `ui/`: Tarayıcı arayüzü (HTML, CSS, JavaScript, SVG harita).
- `config/`: Harita ve birim yapılandırma dosyaları.
- `docker-compose.yml`, `nginx.conf`: Tüm sistemin kapları ve arayüz sunucusu ayarı.
