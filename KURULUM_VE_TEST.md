# Real-Time Fraud Detection Platform - Proje Dosyaları ve Çalıştırma Kılavuzu

## 📁 Proje Dosya Yapısı

```
fraud-detection-platform/
├── README.md                           # Kapsamlı dokümantasyon
├── docker-compose.yml                  # Ana orkestrasyon dosyası
├── .env                               # Environment variables
│
├── prometheus/
│   └── prometheus.yml                 # Prometheus konfigürasyonu
│
├── grafana/
│   └── provisioning/
│       ├── datasources/
│       │   └── datasource.yml        # Prometheus datasource
│       └── dashboards/
│           ├── dashboard.yml         # Dashboard provisioning config
│           └── fraud-detection.json  # Ana dashboard tanımı
│
├── schemas/                           # Avro schema dosyaları
│   ├── transaction.avsc              # Transaction schema
│   ├── fraud_score.avsc              # Fraud score schema
│   └── dlq_message.avsc              # DLQ message schema
│
└── services/
    ├── transaction-producer/          # Transaction üretici servis
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── config.py
    │   └── app.py
    │
    ├── fraud-detector/                # Fraud detection servisi
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── config.py
    │   ├── detector.py
    │   └── app.py
    │
    ├── sink-service/                  # Logging ve istatistik servisi
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── config.py
    │   └── app.py
    │
    └── dlq-handler/                   # Dead Letter Queue handler
        ├── Dockerfile
        ├── requirements.txt
        ├── config.py
        └── app.py
```

## 🚀 Hızlı Başlangıç

### Önkoşullar
- Docker 20.10+ 
- Docker Compose 2.0+
- 4GB RAM (minimum)
- 10GB disk alanı

### Adım 1: Projeyi İndirme
```bash
cd fraud-detection-platform
```

### Adım 2: Tüm Servisleri Başlatma
```bash
docker compose up --build
```

Bu komut:
- Kafka, Zookeeper, Schema Registry'yi başlatır
- 4 microservice'i build edip başlatır
- Prometheus ve Grafana'yı başlatır
- Tüm bağlantıları ve healthcheck'leri yapar

### Adım 3: Servislerin Hazır Olmasını Bekleme (30-60 saniye)
```bash
# Tüm servislerin durumunu kontrol et
docker compose ps

# Tüm servislerin "healthy" olmasını bekleyin
```

### Adım 4: Doğrulama
```bash
# Producer health check
curl http://localhost:8001/health
curl http://localhost:8001/ready

# Detector health check
curl http://localhost:8002/health

# Sink health check
curl http://localhost:8003/health

# DLQ Handler health check
curl http://localhost:8004/health

# Prometheus metrics (herhangi bir servisten)
curl http://localhost:8001/metrics
```

## 📊 İzleme Araçları

### Prometheus
- **URL**: http://localhost:9090
- **Kullanım**: Metrikleri sorgulamak için Prometheus UI'yi kullanın

**Örnek Sorgular**:
```promql
# Mesaj üretim hızı
rate(messages_produced_total[1m])

# Mesaj tüketim hızı  
rate(messages_consumed_total[1m])

# Hata oranı
rate(messages_error_total[1m])

# Kuyruk boyutu
queue_size

# Processing latency (P95)
histogram_quantile(0.95, rate(processing_latency_seconds_bucket[5m]))
```

### Grafana
- **URL**: http://localhost:3000
- **Kullanıcı Adı**: `admin`
- **Şifre**: `admin`
- **Dashboard**: "Fraud Detection Platform" (otomatik yüklenir)

Dashboard şunları içerir:
1. Message Throughput (üretilen/tüketilen msg/sn)
2. Error Rates (servis bazında)
3. Queue Metrics (kuyruk boyutları)
4. Processing Latency (P50, P95, P99)
5. Fraud Score Distribution (risk skorları)
6. DLQ Activity (son 5 dakika)

## 🧪 Test Senaryoları

### Test 1: Normal Akış
```bash
# Producer loglarını izle
docker compose logs -f transaction-producer

# Detector loglarını izle
docker compose logs -f fraud-detector

# Sink loglarını izle
docker compose logs -f sink-service
```

Beklenen: Transaction'lar üretilir, fraud skorları hesaplanır ve loglara yazılır.

### Test 2: İstatistikleri Görüntüleme
```bash
# Sink service istatistikleri
curl http://localhost:8003/stats

# Örnek çıktı:
# {
#   "total_processed": 150,
#   "flagged_transactions": 12,
#   "total_amount": 45230.50,
#   "risk_distribution": {
#     "low": 110,
#     "medium": 25,
#     "high": 12,
#     "critical": 3
#   }
# }
```

### Test 3: DLQ İzleme
```bash
# DLQ handler loglarını izle
docker compose logs -f dlq-handler

# DLQ istatistikleri
curl http://localhost:8004/stats

# Örnek çıktı:
# {
#   "total_errors": 5,
#   "errors_by_type": {
#     "DESERIALIZATION_ERROR": 2,
#     "PROCESSING_ERROR": 3
#   },
#   "errors_by_topic": {
#     "tx.transactions": 2,
#     "tx.fraud_scores": 3
#   }
# }
```

### Test 4: Kafka Topic'lerini İnceleme
```bash
# Topic listesini görüntüle
docker compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Topic detaylarını görüntüle
docker compose exec kafka kafka-topics \
  --describe \
  --topic tx.transactions \
  --bootstrap-server localhost:9092

# Mesajları console'da görüntüle (ilk 10)
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic tx.transactions \
  --from-beginning \
  --max-messages 10

# Consumer group durumunu kontrol et
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe \
  --group fraud-detector-group
```

### Test 5: Schema Registry Kontrolü
```bash
# Kayıtlı tüm schemaları listele
curl http://localhost:8081/subjects

# Specific schema'yı görüntüle
curl http://localhost:8081/subjects/tx.transactions-value/versions/1
```

### Test 6: Backpressure Testi
```bash
# Detector servisini geçici olarak durdur (kuyruk dolacak)
docker compose stop fraud-detector

# Producer loglarını izle (backpressure mesajları görmeli)
docker compose logs -f transaction-producer

# Detector'ı tekrar başlat
docker compose start fraud-detector
```

### Test 7: Graceful Shutdown Testi
```bash
# Bir servisi graceful olarak durdur
docker compose stop transaction-producer

# Logları kontrol et - "Service shut down complete" mesajı görmeli
docker compose logs transaction-producer --tail=20

# Tekrar başlat
docker compose start transaction-producer
```

## 🔧 Operasyonel Komutlar

### Servisleri Yönetme
```bash
# Tüm servisleri başlat
docker compose up -d

# Tüm servisleri durdur
docker compose down

# Tek bir servisi yeniden başlat
docker compose restart fraud-detector

# Tek bir servisi ölçeklendir
docker compose up -d --scale fraud-detector=3

# Belirli servisleri başlat
docker compose up -d kafka schema-registry
```

### Log İzleme
```bash
# Tüm servislerin logları
docker compose logs -f

# Belirli bir servisin logları
docker compose logs -f fraud-detector

# Son 100 satır
docker compose logs --tail=100 fraud-detector

# Timestamp'li loglar
docker compose logs -f -t fraud-detector
```

### Temizlik ve Bakım
```bash
# Sadece container'ları durdur ve kaldır
docker compose down

# Volume'ları da sil (data loss!)
docker compose down -v

# Tüm build cache'i temizle
docker system prune -a

# Sadece kullanılmayan volume'ları temizle
docker volume prune
```

### Performans İzleme
```bash
# Container resource kullanımı
docker stats

# Belirli container'ın resource kullanımı
docker stats fraud-detector

# Disk kullanımı
docker system df
```

## 🐛 Sorun Giderme

### Sorun: Servisler başlamıyor
```bash
# Docker kaynaklarını kontrol et (en az 4GB RAM)
docker info

# Servis durumlarını kontrol et
docker compose ps

# Kafka loglarını incele
docker compose logs kafka

# Schema Registry loglarını incele
docker compose logs schema-registry
```

### Sorun: Schema Registry'ye bağlanılamıyor
```bash
# Schema Registry health check
curl http://localhost:8081/

# Kayıtlı schemaları listele
curl http://localhost:8081/subjects

# Container network'ü kontrol et
docker network inspect fraud-detection-platform_fraud-network
```

### Sorun: Kafka topic'leri oluşmuyor
```bash
# Kafka'nın hazır olup olmadığını kontrol et
docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Topic'leri manuel oluştur
docker compose exec kafka kafka-topics \
  --create \
  --topic tx.transactions \
  --bootstrap-server localhost:9092 \
  --replication-factor 1 \
  --partitions 1
```

### Sorun: Yüksek memory kullanımı
Çözümler:
1. `MAX_QUEUE_SIZE` değerini azalt (örn: 50 → 25)
2. `NUM_WORKERS` değerini azalt (örn: 3 → 2)
3. Producer `PRODUCE_INTERVAL_MS` değerini artır (örn: 1000 → 2000)

Environment variable'ları docker-compose.yml içinde değiştir.

### Sorun: DLQ çalışmıyor
```bash
# DLQ topic'inin varlığını kontrol et
docker compose exec kafka kafka-topics \
  --list \
  --bootstrap-server localhost:9092 | grep dlq

# DLQ handler loglarını kontrol et
docker compose logs -f dlq-handler

# DLQ mesajlarını manuel oku
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic tx.dlq \
  --from-beginning
```

## 📈 Performans Tuning

### Producer Optimizasyonu
```yaml
# docker-compose.yml içinde
environment:
  - PRODUCE_INTERVAL_MS=500  # Daha hızlı üretim
```

### Consumer Optimizasyonu
```yaml
# docker-compose.yml içinde
environment:
  - NUM_WORKERS=4           # Daha fazla worker
  - MAX_QUEUE_SIZE=200      # Daha büyük queue
```

### Detector Window Optimizasyonu
```yaml
# docker-compose.yml içinde
environment:
  - WINDOW_SIZE_SECONDS=30  # Daha kısa window (daha az memory)
```

## 🔒 Güvenlik Notları

⚠️ **Bu bir development kurulumudur. Production için:**

1. SSL/TLS'i Kafka için etkinleştirin
2. Authentication ekleyin (SASL)
3. Schema Registry authentication kullanın
4. Secrets management (Vault, AWS Secrets Manager)
5. Network policies uygulayın
6. Read-only volume'lar kullanın
7. API'larda rate limiting ekleyin
8. Grafana/Prometheus'u authentication ile koruyun

## 📝 Önemli Notlar

### Topic İsimleri
- **Transactions**: `tx.transactions`
- **Fraud Scores**: `tx.fraud_scores`
- **Dead Letter Queue**: `tx.dlq`

### Servis Portları
- **Transaction Producer**: 8001
- **Fraud Detector**: 8002
- **Sink Service**: 8003
- **DLQ Handler**: 8004
- **Kafka**: 9092
- **Schema Registry**: 8081
- **Prometheus**: 9090
- **Grafana**: 3000

### Mimari Özellikler

✅ **Avro Serileştirme**: Tüm mesajlar Avro ile Schema Registry kullanır
✅ **Dead Letter Queue**: Kapsamlı hata yönetimi
✅ **Backpressure**: Bounded queue'lar ile kontrollü işleme
✅ **Graceful Shutdown**: SIGTERM/SIGINT ile temiz kapanma
✅ **Health Checks**: `/health` ve `/ready` endpoint'leri
✅ **Observability**: Prometheus metrikleri + Grafana dashboard'ları
✅ **Sliding Window**: 60 saniyelik aggregation window
✅ **Concurrent Processing**: Asyncio tabanlı worker pool'lar
✅ **Schema Evolution**: Schema Registry ile version yönetimi

### Fraud Detection Kriterleri

Risk skoru şu faktörlere göre hesaplanır:
1. **Yüksek Miktar**: >$2000 = +30 puan, >$1000 = +15 puan
2. **Hızlı İşlemler**: >5 tx/dakika = +25 puan, >3 tx/dakika = +10 puan
3. **Olağandışı Miktar**: Kullanıcı ortalamasının 3x üzeri = +20 puan
4. **Yüksek Toplam**: Window'da >$5000 = +15 puan
5. **Mikro İşlemler**: <$1.00 = +10 puan (test kartı)

Risk kategorileri:
- **Low**: 0-24
- **Medium**: 25-49
- **High**: 50-74
- **Critical**: 75-100

## 🎯 Sonuç

Proje tamamen hazır ve çalışır durumda! Tek komutla başlatabilir ve tüm özellikleri test edebilirsiniz:

```bash
docker compose up --build
```

Yaklaşık 30-60 saniye sonra tüm servisler hazır olacak ve fraud detection pipeline'ı çalışmaya başlayacaktır.

**Başarılar!** 🚀
