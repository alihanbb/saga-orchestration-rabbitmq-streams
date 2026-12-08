# Saga Orkestrasyonu ve RabbitMQ Streams

Bu proje iki şeyi göstermek için yazıldı:

1. **Saga orkestrasyonu:** Birden çok servise yayılan bir sipariş işleminin merkezi bir orkestratör tarafından adım adım yürütülmesi ve bir adım başarısız olunca önceki adımların geri alınması (telafi).
2. **RabbitMQ Streams:** Servisler arasındaki bütün mesajların klasik kuyruklar yerine stream'ler üzerinden akması. Okunan yer (offset) broker'da saklanır, tek aktif tüketici vardır, mesajlar okunduktan sonra da silinmez.

Geri kalan her şey (endpoint'ler, veritabanı kodu, Gateway) bu iki konuyu göstermeye yetecek kadar sade tutuldu.

## İçindekiler

- [Teknolojiler](#teknolojiler)
- [Mimari](#mimari)
- [Servisler ve veritabanları](#servisler-ve-veritabanları)
- [Proje yapısı](#proje-yapısı)
- [Gateway rotaları](#gateway-rotaları)
- [Mesajlaşma: RabbitMQ Streams ve MassTransit](#mesajlaşma-rabbitmq-streams-ve-masstransit)
- [Saga](#saga)
- [Teslim garantileri](#teslim-garantileri)
- [Çalıştırma](#çalıştırma)
- [Test senaryoları](#test-senaryoları)
- [Bilinen sınırlamalar](#bilinen-sınırlamalar)
- [Yeni bir şey eklemek](#yeni-bir-şey-eklemek)

## Teknolojiler

| Konu | Kullanılan |
|---|---|
| Platform | .NET 10 |
| Yerel ortam | Aspire 17 (AppHost tüm servisleri ve container'ları birlikte başlatır) |
| Mesajlaşma | RabbitMQ 4 + stream eklentisi, MassTransit 9.3.1 (`MassTransit.RabbitMQ.Stream`) |
| Saga | MassTransit state machine, durum Postgres'te (EF Core) |
| Gateway | YARP (yalnızca yönlendirme) |
| Veritabanları | SQL Server, MongoDB, Cosmos DB (emülatör), PostgreSQL |
| İzleme | OpenTelemetry, Aspire paneli |

## Mimari

İstemci yalnızca Gateway'i görür. Saga'yı Order servisi başlatır, orkestratör yönetir. Servisler birbirini doğrudan çağırmaz; aralarındaki her şey RabbitMQ'daki stream'lerden geçer ve her servisin kendine ait bir stream'i vardır.

```mermaid
flowchart TB
    client["İstemci"] -->|HTTP| gateway["YARP Gateway<br/>:5202"]
    gateway -->|"/api/orders"| order["Order servisi<br/>Cosmos DB"]
    gateway -.->|"/api/customers, /api/products, /api/payments"| steps

    subgraph rabbit["RabbitMQ: her servise bir stream (5552)"]
        direction LR
        s1[["orchestrator"]] ~~~ s2[["customer-service"]] ~~~ s3[["product-service"]]
        s4[["order-service"]] ~~~ s5[["payment-service"]] ~~~ s6[["notification-service"]]
    end

    subgraph steps["Saga adımları"]
        direction LR
        customer["Customer<br/>SQL Server"]
        product["Product<br/>MongoDB"]
        payment["Payment<br/>Postgres"]
    end

    order -->|"SagaStarted"| rabbit
    order <-->|"onayla, tamamla, iptal et"| rabbit
    rabbit <-->|"komutlar ve olaylar"| orchestrator["Saga orkestratörü<br/>OrderSaga, Postgres"]
    rabbit <-->|"komutu al, olayı yayımla"| steps
    rabbit -->|"SagaCompleted, SagaFailed"| notification["Notification<br/>terminale yazar"]
```

Gateway'den saga adımlarına giden kesikli ok: rotalar hazır, ama o servislerde henüz HTTP endpoint'i yok (bkz. [Yeni bir şey eklemek](#yeni-bir-şey-eklemek)).

## Servisler ve veritabanları

| Servis | Veritabanı | Ne yapar | Okuduğu stream |
|---|---|---|---|
| **Order** | Cosmos DB | `POST /api/orders` ile siparişi "Pending" kaydeder ve saga'yı başlatır. Saga'da siparişi onaylar, tamamlar ya da iptal eder. | `order-service` |
| **Orkestratör** | Postgres (`sagadb`) | Saga'nın hangi adımda olduğunu tutar, her olayda sıradaki komutu yayımlar. HTTP'si yok. | `orchestrator` |
| **Customer** | SQL Server | Müşteri var ve aktif mi? | `customer-service` |
| **Product** | MongoDB | Stok ayırır, telafide iade eder. Fiyatı ve toplam tutarı hesaplar. | `product-service` |
| **Payment** | Postgres (`paymentdb`) | Ödemeyi alır; 10.000 TL üstünü reddeder. | `payment-service` |
| **Notification** | Yok | Saga'nın sonucunu terminale yazar. | `notification-service` |
| **Gateway** | Yok | `/api/*` isteklerini ilgili servise yönlendirir. | — |

Sipariş kimliği, saga kimliği ve mesajlardaki `CorrelationId` aynı değerdir. Bir siparişi tüm sistemde bu tek kimlikle izleyebilirsiniz.

Açılışta yüklenen test verisi:

| Tür | Kimlik | Bilgi |
|---|---|---|
| Müşteri | `11111111-1111-1111-1111-111111111111` | Ali, aktif |
| Müşteri | `22222222-2222-2222-2222-222222222222` | Ayşe, pasif |
| Ürün | `aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa` | Klavye, 100 TL, stok 10 |
| Ürün | `bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb` | Dizüstü bilgisayar, 20.000 TL, stok 5 |

## Proje yapısı

```
aspire/
  Microservice.AppHost/          Tüm servisleri ve container'ları tanımlar (AppHost.cs)
  MicroService_ServiceDefaults/  Sağlık kontrolleri, OpenTelemetry, servis keşfi
shared/
  SharedBus/
    Messages.cs                  Bütün mesaj sözleşmeleri (komutlar ve olaylar)
    SagaBus.cs                   Her servisin MassTransit + stream kurulumu
src/
  gateway/YarpGateway/           Rotalar appsettings.json içinde
  orchestrator/SagaOrchestrator/
    OrderSaga.cs                 Saga state machine (bütün akış burada)
    SagaState.cs, SagaStateMap.cs, SagaDb.cs
  services/
    OrderService/                OrderStep.cs + POST/GET /api/orders
    CustomerService/             CustomerStep.cs
    ProductService/              ProductStep.cs
    PaymentService/              PaymentStep.cs
    NotificationService/         NotificationStep.cs
saga.http                        Dört test senaryosu
```

Her serviste saga adımı `...Step.cs` adlı tek bir MassTransit consumer'ıdır. Her `.cs` dosyasında tek bir sınıf var; tek istisna, tüm akışı bir bakışta göstermek için bir arada tutulan `Messages.cs`.

## Gateway rotaları

Gateway yalnızca yönlendirme yapar: kimlik doğrulama ya da hız sınırı yoktur. Rotalar [appsettings.json](src/gateway/YarpGateway/appsettings.json) içindedir. Servis adresleri (`http://order-service` gibi) Aspire'ın servis keşfiyle çözülür.

| Yol | Hedef servis | Durum |
|---|---|---|
| `/api/orders/**` | order-service | `POST /api/orders`, `GET /api/orders/{id}` |
| `/api/customers/**` | customer-service | Rota hazır, endpoint yok (404) |
| `/api/products/**` | product-service | Rota hazır, endpoint yok (404) |
| `/api/payments/**` | payment-service | Rota hazır, endpoint yok (404) |

Orkestratörün ve Notification'ın rotası yok: orkestratör yalnızca stream'den çalışır, Notification ise sadece terminale yazar.

## Mesajlaşma: RabbitMQ Streams ve MassTransit

### Stream ile kuyruk arasındaki fark

| | Klasik kuyruk | Stream |
|---|---|---|
| Okunan mesaj | Silinir | Kalır (burada 7 gün) |
| Nerede kalındığı | Broker mesajı siler, iz tutmaz | Her okuyucunun offset'i broker'da saklanır |
| Yeniden okuma | Mümkün değil | Herhangi bir offset'ten okunabilir |
| Protokol | AMQP (5672) | Stream protokolü (5552) |

### Topoloji: bir mesaj stream'e nasıl ulaşır

MassTransit her mesaj türü için o türün adını taşıyan bir exchange açar (örneğin `SharedBus:ValidateCustomer`). Bir servis bir türü dinliyorsa, o servisin stream'i bu exchange'e bağlanır. Böylece yayımlayan taraf alıcının adını bilmez; yalnızca mesaj türünü bilir.

```mermaid
flowchart LR
    orc["Orkestratör"] -->|Publish ValidateCustomer| ex1{{"exchange<br/>SharedBus:ValidateCustomer"}}
    ex1 --> st1[["stream<br/>customer-service"]]
    st1 -->|stream protokolü, 5552| cus["CustomerStep"]
    cus -->|Publish CustomerValidated| ex2{{"exchange<br/>SharedBus:CustomerValidated"}}
    ex2 --> st2[["stream<br/>orchestrator"]]
    st2 --> orc
```

Yayımlama AMQP (5672) üzerinden, okuma ise stream protokolü (5552) üzerinden yapılır. MassTransit 9.3.1'de stream'ler yalnızca okuma tarafında yerel protokolü kullanır.

### Mesaj sözleşmeleri

Bütün mesajlar [Messages.cs](shared/SharedBus/Messages.cs) içinde. Komutları orkestratör yayımlar, olayları adımı işleyen servis.

| Komut | İşleyen | Olası olaylar |
|---|---|---|
| `SagaStarted` (olay, Order yayımlar) | Orkestratör | — |
| `ValidateCustomer` | Customer | `CustomerValidated`, `CustomerRejected` |
| `ReserveStock` | Product | `StockReserved` (fiyat ve toplamla), `StockRejected` |
| `ConfirmOrder` | Order | `OrderConfirmed` |
| `ProcessPayment` | Payment | `PaymentCompleted`, `PaymentFailed` |
| `CompleteOrder` | Order | `OrderCompleted` |
| `CancelOrder` (telafi) | Order | `OrderCancelled` |
| `ReleaseStock` (telafi) | Product | `StockReleased` |
| `SagaCompleted`, `SagaFailed` (olay, orkestratör yayımlar) | Notification | — |

Bir adım ilk denemeye ek olarak 3 yeniden denemeden sonra da hata verirse MassTransit kendiliğinden `Fault<komut>` olayını yayımlar (örneğin `Fault<ConfirmOrder>`). Orkestratör bunu da bir başarısızlık olarak işler.

## Saga

Bütün akış [OrderSaga.cs](src/orchestrator/SagaOrchestrator/OrderSaga.cs) içindeki `Initially(...)` ve `During(...)` bloklarındadır. Saga'nın durumu her olaydan sonra `sagadb`'deki tek tabloya yazılır.

### Durum diyagramı

```mermaid
stateDiagram-v2
    [*] --> ValidatingCustomer: SagaStarted / ValidateCustomer
    ValidatingCustomer --> ReservingStock: CustomerValidated / ReserveStock
    ReservingStock --> ConfirmingOrder: StockReserved / ConfirmOrder
    ConfirmingOrder --> ProcessingPayment: OrderConfirmed / ProcessPayment
    ProcessingPayment --> CompletingOrder: PaymentCompleted / CompleteOrder
    CompletingOrder --> Completed: OrderCompleted / SagaCompleted

    ValidatingCustomer --> CancellingOrder: CustomerRejected veya Fault
    ReservingStock --> CancellingOrder: StockRejected veya Fault
    ConfirmingOrder --> CancellingOrder: Fault
    ProcessingPayment --> CancellingOrder: PaymentFailed veya Fault

    CancellingOrder --> ReleasingStock: OrderCancelled, stok tutulduysa / ReleaseStock
    CancellingOrder --> Failed: OrderCancelled, stok tutulmadıysa / SagaFailed
    ReleasingStock --> Compensated: StockReleased / SagaFailed

    Completed --> [*]
    Failed --> [*]
    Compensated --> [*]
```

Okların etiketi "gelen olay / yayımlanan komut" biçimindedir.

**Telafi kuralı:** Hangi adımda olursa olsun önce sipariş iptal edilir, stok tutulmuşsa ardından iade edilir. Böylece hiçbir sipariş "Pending" ya da "Confirmed" durumunda asılı kalmaz; sebebiyle birlikte "Cancelled" olur.

**Uymayan olaylar:** Saga'nın o anki durumuna uymayan bir olay (aynı olayın ikinci kopyası ya da geç kalan bir olay) `OnUnhandledEvent(Ignore)` ile sessizce atlanır. Bu, tekrar gelen mesajlara karşı orkestratörün korumasıdır.

**Sonuç durumları:**

| Saga durumu | Anlamı | Siparişin durumu |
|---|---|---|
| `Completed` | Her şey başarılı | `Completed` |
| `Failed` | Stok tutulmadan başarısız (müşteri reddi, yetersiz stok) | `Cancelled` |
| `Compensated` | Stok tutulduktan sonra başarısız, stok iade edildi | `Cancelled` |

### Başarılı sipariş

```mermaid
sequenceDiagram
    autonumber
    actor C as İstemci
    participant G as Gateway
    participant O as Order
    participant S as Orkestratör
    participant Cu as Customer
    participant P as Product
    participant Pa as Payment
    participant N as Notification

    C->>G: POST /api/orders
    G->>O: POST /api/orders
    O->>O: Siparişi "Pending" kaydet
    O-)S: SagaStarted
    O-->>C: 202 Accepted { orderId }
    S-)Cu: ValidateCustomer
    Cu-)S: CustomerValidated
    S-)P: ReserveStock
    P->>P: Stoğu düş, saga'yı rezervasyona ekle
    P-)S: StockReserved (fiyatlar, toplam)
    S-)O: ConfirmOrder
    O->>O: "Confirmed"
    O-)S: OrderConfirmed
    S-)Pa: ProcessPayment
    Pa->>Pa: Ödeme kaydı (saga başına tek)
    Pa-)S: PaymentCompleted
    S-)O: CompleteOrder
    O->>O: "Completed"
    O-)S: OrderCompleted
    S-)N: SagaCompleted
    N->>N: [BİLDİRİM] Sipariş tamamlandı
    C->>G: GET /api/orders/{orderId}
    G->>O: GET /api/orders/{orderId}
    O-->>C: 200 { status: "Completed" }
```

POST isteği saga'nın bitmesini beklemez: sipariş kaydedilip `SagaStarted` yayımlandığı anda `202` döner. Saga arka planda ilerler; sonucu GET ile sorarsınız.

### Telafi: ödeme reddedildi

Dizüstü bilgisayar 20.000 TL olduğu için ödeme limiti (10.000 TL) aşılır. Bu noktada stok zaten ayrılmıştır, bu yüzden iptalden sonra iade edilir.

```mermaid
sequenceDiagram
    autonumber
    participant S as Orkestratör
    participant O as Order
    participant P as Product
    participant Pa as Payment
    participant N as Notification

    Note over S: Müşteri doğrulandı, stok ayrıldı, sipariş onaylandı
    S-)Pa: ProcessPayment (20.000 TL)
    Pa->>Pa: Limit aşıldı, ret kaydı
    Pa-)S: PaymentFailed ("Ödeme reddedildi ...")
    S->>S: Sebebi kaydet, CancellingOrder
    S-)O: CancelOrder (sebep)
    O->>O: "Cancelled" + sebep
    O-)S: OrderCancelled
    Note over S: Stok tutulmuş, iade gerekli
    S-)P: ReleaseStock
    P->>P: Stoğu geri ver, rezervasyonu sil
    P-)S: StockReleased
    S-)N: SagaFailed (sebep)
    N->>N: [BİLDİRİM] Sipariş başarısız
```

## Teslim garantileri

İstenen iki şey var: bir mesaj kaybolmamalı ve birden fazla kez işlenmemeli. Bir mesajın tek bir servisteki yolu şöyle:

```mermaid
flowchart LR
    pub["Yayımlayan servis"] -->|"publisher confirm:<br/>broker onaylayana kadar bekler"| stream[["Servisin stream'i<br/>offset 0, 1, 2 ...<br/>7 gün saklanır"]]
    stream -->|"tek aktif tüketici"| consumer["Consumer<br/>(Step sınıfı)"]
    consumer -->|"başarılı"| ok["Offset broker'da saklanır<br/>(en geç 1 sn'de bir)"]
    consumer -->|"hata: 1 sn arayla 3 yeniden deneme"| retry{"yeniden denemeler de<br/>başarısız mı?"}
    retry -->|"hayır"| ok
    retry -->|"evet"| err["Mesaj {servis}_error kuyruğuna<br/>+ Fault olayı yayımlanır"]
    err --> comp["Orkestratör telafiyi başlatır"]
```

| Garanti | Nasıl sağlanıyor |
|---|---|
| Yayımlanan mesaj kaybolmaz | MassTransit her mesajda broker onayını (publisher confirm) bekler. |
| Okunmuş ama işlenmemiş mesaj kaybolmaz | Offset ancak mesaj işlendikten sonra ilerler. Servis çökerse saklanan son offset'ten devam eder. |
| Aynı mesaj iki kopya tarafından paralel işlenmez | Tek aktif tüketici: aynı servisten birden çok kopya çalışsa da stream'i yalnızca biri okur. |
| Kalıcı hata saga'yı kilitlemez | 3 yeniden denemeden sonra mesaj `_error` kuyruğuna taşınır, `Fault<T>` yayımlanır ve saga iptal yoluna girer. |
| Tekrar gelen mesaj zarar vermez | Aşağıdaki tablo. |

Offset en geç 1 saniyede bir saklanır. Bu yüzden bir çökmeden sonra son birkaç mesaj yeniden gelebilir. Ayrıca yayımlama AMQP üzerinden yapıldığından broker tekrar yazılan bir mesajı kendisi ayıklamaz. Bu iki durumu her adımın kendisi karşılar:

| Adım | Tekrar gelirse neden zararsız |
|---|---|
| Customer | Yalnızca okuma yapar. |
| Product: stok ayırma | Tek atomik güncelleme: stok yalnızca bu saga henüz ayırmadıysa düşer (`Reservations` listesinde saga kimliği aranır). |
| Product: stok iadesi | Stok yalnızca bu saga hâlâ tutuyorsa geri verilir. |
| Payment | Saga kimliği birincil anahtar: aynı saga için ikinci ödeme alınmaz, kayıtlı sonuç tekrar yayımlanır. |
| Order | Her komut yalnızca beklenen durumdaki siparişi değiştirir; eski bir komut ileri bir durumu geri alamaz. |
| Orkestratör | O anki duruma uymayan olayı yok sayar. |

Bu kuralların hepsi tek bir yerde kurulur: [SagaBus.cs](shared/SharedBus/SagaBus.cs).

## Çalıştırma

### Gereksinimler

- .NET 10 SDK
- Docker Desktop (çalışır durumda)
- MassTransit v9 lisans anahtarı. v9 ücretli bir üründür ve anahtar geliştirme makinesinde de gereklidir; anahtar yoksa servisler açılışta durur. Ayrıntılar: [MassTransit lisans yapılandırması](https://masstransit.massient.com/configuration/license/).

### Lisans anahtarını girmek

AppHost, anahtarı gizli bir `masstransit-license` parametresi olarak alır ve MassTransit kullanan her servise `MT_LICENSE` ortam değişkeni olarak geçirir. Anahtarı AppHost'un user-secrets'ına bir kez girmeniz yeterli:

```powershell
dotnet user-secrets set "Parameters:masstransit-license" "<lisans-anahtarı>" --project aspire/Microservice.AppHost
```

Anahtar birden çok satırlıysa BEGIN/END satırlarını çıkarıp tek satır olarak girin. Girmezseniz Aspire paneli açılışta sorar.

### Başlatmak

```powershell
dotnet run --project aspire/Microservice.AppHost
```

İlk açılışta container imajları indirilir; Cosmos DB emülatörünün hazır olması birkaç dakika sürebilir. Bütün kaynaklar panelde "Running" olduğunda sistem hazırdır.

| Adres | Ne |
|---|---|
| https://localhost:17218 | Aspire paneli: kaynaklar, loglar, trace'ler (`--launch-profile http` ile http://localhost:15143) |
| http://localhost:5202 | Gateway (istekler buraya) |
| http://localhost:15672 | RabbitMQ yönetim paneli; kullanıcı adı ve şifre Aspire panelinde `rabbitmq` kaynağının ayrıntılarında |

### RabbitMQ stream eklentisi nasıl açılıyor

Stream eklentisi RabbitMQ imajında varsayılan olarak kapalıdır. AppHost onu iki ortam değişkeniyle açar:

```csharp
.WithEnvironment("RABBITMQ_ENABLED_PLUGINS", "rabbitmq_management,rabbitmq_stream,rabbitmq_stream_management")
.WithEnvironment("RABBITMQ_ENABLED_PLUGINS_FILE", "/var/lib/rabbitmq/enabled_plugins")
```

İkinci satır zorunludur: imajdaki varsayılan eklenti dosyası salt okunurdur ve yalnızca ilk satır verilirse RabbitMQ açılırken çöker. Stream portu 5552 sabit olarak dışarı açılır. Broker istemciye container'ın kendi adını bildirir ve bu ad bilgisayardan çözülemez; bu yüzden [SagaBus.cs](shared/SharedBus/SagaBus.cs) bağlantıyı her zaman aynı adres üzerinden kurar (`AddressResolver`).

### Rider ya da Visual Studio'da kırmızı hatalar

Paketler değiştikten sonra IDE projeleri eski hâlleriyle tutuyor olabilir (`IConsumer` ve `ConsumeContext` bulunamadı gibi). Çözüme sağ tıklayıp "Reload All Projects" deyin; geçmezse önbelleği temizleyin. `dotnet build` hatasız bitiyorsa kod doğrudur.

## Test senaryoları

İstekler [saga.http](saga.http) içinde (Rider, VS Code REST Client ve Visual Studio bu dosyayı çalıştırabilir). Her POST hemen `202` ve `orderId` döner. Birkaç saniye sonra altındaki GET ile siparişin son durumuna bakın.

| # | Senaryo | İstek | Sipariş sonucu | Saga sonucu | Bildirim |
|---|---|---|---|---|---|
| 1 | Başarılı | Ali, klavye × 2 | `Completed`, toplam 200 | `Completed` | Sipariş tamamlandı, 200,00 TL |
| 2 | Pasif müşteri | Ayşe, klavye × 1 | `Cancelled`, "Müşteri pasif" | `Failed` | Sipariş başarısız |
| 3 | Yetersiz stok | Ali, klavye × 50 | `Cancelled`, "Yetersiz stok: ..." | `Failed` | Sipariş başarısız |
| 4 | Ödeme reddi | Ali, dizüstü × 1 | `Cancelled`, "Ödeme reddedildi ..." | `Compensated` (stok iade edildi) | Sipariş başarısız |

Örnek istek:

```http
POST http://localhost:5202/api/orders
Content-Type: application/json

{ "customerId": "11111111-1111-1111-1111-111111111111",
  "items": [ { "productId": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "quantity": 2 } ] }
```

### Nerede ne görülür

| Nerede | Ne bakılır |
|---|---|
| Aspire paneli, **Traces** | Bir siparişin POST'tan bildirime kadar bütün adımları tek bir trace altında, servisten servise sırayla. |
| Aspire paneli, **Console** (notification-service) | Her sipariş için bir `[BİLDİRİM]` satırı. |
| RabbitMQ paneli, **Queues and Streams** | Altı servis kuyruğu "stream" tipinde. Mesajlar okunduktan sonra da stream'de durur. Kalıcı hata olursa `{servis}_error` kuyrukları dolar. |
| RabbitMQ paneli, **Exchanges** | Her mesaj türü için bir `SharedBus:...` exchange'i. |
| `sagadb`, saga tablosu | Her saga'nın `CurrentState`, tutar ve sebep bilgisi. |
| MongoDB, `products` | Senaryo 4'ten sonra dizüstü stoğunun yeniden 5 olduğu ve rezervasyonun silindiği. |

### Garantileri denemek

- **Kaldığı yerden devam:** Bir servisi (örneğin payment-service) Aspire panelinden durdurun, bir sipariş gönderin, sonra servisi yeniden başlatın. Servis, saklanan offset'ten devam edip bekleyen komutu işler ve saga tamamlanır.
- **Tek aktif tüketici:** Bir servisin ikinci bir kopyasını çalıştırırsanız RabbitMQ panelinde stream'in iki tüketicisi görünür, ama mesajları yalnızca biri işler. Aktif olan kapanınca diğeri devralır.

## Bilinen sınırlamalar

- **Ön sürüm paket:** Stream desteği MassTransit 9.3.1 ile geldi ve şu an yalnızca ön sürüm (`9.3.1-develop.256`) olarak yayımlanıyor. Belgeler bu özelliği "Early Access" olarak işaretliyor; kararlı sürüm çıkınca paket sürümü güncellenmeli.
- **Lisans:** MassTransit v9 ücretlidir. Ücretsiz v8 stream'i yalnızca AMQP üzerinden okuyabildiği için (broker'da offset ve tek aktif tüketici yok) bu projede v9 seçildi.
- **Broker'ın tekrar yazılan mesajı ayıklaması yok:** Yayımlama AMQP ile yapılır. Tekrarlar adımların kendisinde karşılanır (bkz. [Teslim garantileri](#teslim-garantileri)).
- **Sipariş kaydı ile saga başlangıcı atomik değil:** `POST /api/orders` siparişi kaydettikten sonra `SagaStarted` yayımlanamazsa (örneğin RabbitMQ o an kapalıysa) istek hata döner ve sipariş "Pending" kalır. Kalıcı çözümü outbox desenidir (Cosmos DB'de change feed ile yapılabilir); demo sade kalsın diye eklenmedi.
- **Azure'a dağıtım:** Ödeme veritabanı yerelde bir Postgres container'ıdır. Azure'da aynı bağlantı adresi PostgreSQL uyumlu bir veritabanını (örneğin Azure HorizonDB) gösterebilir; dağıtım yapılandırması bu projede yok.

## Yeni bir şey eklemek

**Yeni bir HTTP endpoint'i:** Customer, Product ve Payment servisleri web projesidir ve Gateway rotaları hazırdır. İlgili servisin `Program.cs` dosyasına `app.MapGet("/api/products", ...)` gibi bir endpoint eklemeniz yeterli; Gateway'den hemen erişilebilir olur.

**Saga'ya yeni bir adım:**

1. Komut ve olay kayıtlarını [Messages.cs](shared/SharedBus/Messages.cs) dosyasına ekleyin (`CorrelatedBy<Guid>` ile).
2. Adımı işleyecek serviste bir `IConsumer<YeniKomut>` yazın ve `AddSagaBus(...)` çağrısında kaydedin. Adımı, aynı mesaj ikinci kez gelirse zarar vermeyecek şekilde yazın.
3. [OrderSaga.cs](src/orchestrator/SagaOrchestrator/OrderSaga.cs) dosyasına yeni bir `State` ve olaylar ekleyip `During(...)` bloğunda geçişi tanımlayın. Başarısız olabiliyorsa `Cancel(...)` ile telafi yoluna bağlayın.

**Yeni bir servis:** AppHost'a `AddDotnetProject(...)` ile ekleyin, `WithReference(rabbitmq)` ve `WithEnvironment("MT_LICENSE", mtLicense)` verin. Servis kendi adını taşıyan bir stream'den okur: `builder.AddSagaBus("yeni-servis", x => x.AddConsumer<...>())`.
