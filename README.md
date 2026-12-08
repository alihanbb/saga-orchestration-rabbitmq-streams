<div align="center">

# Saga Orkestrasyonu · RabbitMQ Streams

Mikroservisler arasında dağıtık bir sipariş işleminin **merkezi bir saga orkestratörüyle** yürütüldüğü, bütün mesajların **RabbitMQ Streams** üzerinden aktığı, .NET Aspire tabanlı bir örnek uygulama.

![.NET 10](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet&logoColor=white)
![Aspire 17](https://img.shields.io/badge/Aspire-17-512BD4)
![RabbitMQ Streams](https://img.shields.io/badge/RabbitMQ-Streams-FF6600?logo=rabbitmq&logoColor=white)
![MassTransit 9.3.1](https://img.shields.io/badge/MassTransit-9.3.1-1E88E5)
![YARP](https://img.shields.io/badge/Gateway-YARP-0078D4)

[Hızlı başlangıç](#hızlı-başlangıç) · [Mimari](#mimari) · [Saga akışı](#saga-akışı) · [Teslim garantileri](#teslim-garantileri) · [Test senaryoları](#test-senaryoları)

</div>

---

## Genel bakış

Proje iki konuyu göstermek için tasarlandı; geri kalan her şey (endpoint'ler, veritabanı erişimi, Gateway) bu iki konuyu anlatmaya yetecek kadar sade tutuldu.

| | Konu | Bu projede |
|---|---|---|
| 🔁 | **Saga orkestrasyonu** | Sipariş; müşteri, stok, sipariş ve ödeme servislerine yayılan adımlarla ilerler. Bir adım başarısız olursa önceki adımlar geri alınır (telafi). |
| 🌊 | **RabbitMQ Streams** | Servisler arası bütün mesajlar stream'lerden akar. Okunan yer (offset) broker'da saklanır, tek aktif tüketici vardır, mesajlar okunduktan sonra silinmez. |

**Öne çıkanlar**

- Her servis kendi adını taşıyan **tek bir stream**'den okur; servisler birbirini doğrudan çağırmaz.
- Saga, MassTransit **state machine** olarak tek dosyada tanımlıdır ve durumu Postgres'te tutulur.
- Her adım, **aynı mesaj ikinci kez gelse bile** zarar vermeyecek şekilde yazılmıştır.
- Bir siparişin bütün yolculuğu Aspire panelinde **tek bir trace** olarak izlenebilir.

## İçindekiler

1. [Hızlı başlangıç](#hızlı-başlangıç)
2. [Mimari](#mimari)
3. [Servisler](#servisler)
4. [Saga akışı](#saga-akışı)
5. [Mesajlaşma](#mesajlaşma)
6. [Teslim garantileri](#teslim-garantileri)
7. [Test senaryoları](#test-senaryoları)
8. [Proje yapısı](#proje-yapısı)
9. [Geliştirme](#geliştirme)
10. [Sorun giderme](#sorun-giderme)
11. [Bilinen sınırlamalar](#bilinen-sınırlamalar)

---

## Hızlı başlangıç

### Gereksinimler

| Araç | Not |
|---|---|
| [.NET 10 SDK](https://dotnet.microsoft.com/download) | |
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) | Çalışır durumda olmalı |
| MassTransit v9 lisans anahtarı | Geliştirme ortamında da gerekli, bkz. [lisans](https://masstransit.massient.com/configuration/license/) |

> [!IMPORTANT]
> MassTransit v9 ticari bir üründür. Lisans anahtarı girilmeden MassTransit kullanan servisler başlamaz; Aspire panelinde `masstransit-license` parametresini bekler.

### Kurulum ve çalıştırma

**1. Lisans anahtarını tanımlayın.** Anahtar depoya değil, AppHost'un user-secrets'ına yazılır. Çok satırlı bir anahtarda BEGIN/END satırlarını çıkarıp tek satır olarak girin.

```powershell
dotnet user-secrets set "Parameters:masstransit-license" "<lisans-anahtarı>" --project aspire/Microservice.AppHost
```

**2. Uygulamayı başlatın.** Container'lar ilk açılışta indirilir; Cosmos DB emülatörünün hazırlanması birkaç dakika sürebilir.

```powershell
dotnet run --project aspire/Microservice.AppHost
```

**3. İlk siparişi gönderin.**

```http
POST http://localhost:5202/api/orders
Content-Type: application/json

{ "customerId": "11111111-1111-1111-1111-111111111111",
  "items": [ { "productId": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "quantity": 2 } ] }
```

İstek hemen `202 Accepted` ve bir `orderId` döner. Birkaç saniye sonra `GET http://localhost:5202/api/orders/{orderId}` ile siparişin `Completed` olduğunu görebilirsiniz. Hazır senaryoların tamamı [saga.http](saga.http) dosyasındadır.

### Adresler

| Adres | Açıklama |
|---|---|
| https://localhost:17218 | Aspire paneli: kaynaklar, loglar, trace'ler (`--launch-profile http` ile http://localhost:15143) |
| http://localhost:5202 | API Gateway: bütün istekler buraya |
| http://localhost:15672 | RabbitMQ yönetim paneli (kullanıcı bilgileri Aspire panelinde `rabbitmq` kaynağının ayrıntılarında) |

---

## Mimari

İstemci yalnızca Gateway'i görür. Saga'yı **Order servisi başlatır**, **orkestratör yönetir**. Servisler arasındaki her şey RabbitMQ'daki stream'lerden geçer.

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

> [!NOTE]
> Gateway'den saga adımlarına giden kesikli ok: rotalar hazır, ancak bu servislerde henüz HTTP endpoint'i yok. Bkz. [Geliştirme](#geliştirme).

### Teknoloji yığını

| Katman | Teknoloji |
|---|---|
| Platform | .NET 10 |
| Yerel ortam | .NET Aspire 17: bütün servisleri ve container'ları tek komutla başlatır |
| Mesajlaşma | RabbitMQ 4 + stream eklentisi, MassTransit 9.3.1 (`MassTransit.RabbitMQ.Stream`) |
| Saga | MassTransit state machine, EF Core ile PostgreSQL'de kalıcı |
| API Gateway | YARP, yalnızca yönlendirme |
| Veritabanları | SQL Server, MongoDB, Azure Cosmos DB (emülatör), PostgreSQL |
| Gözlemlenebilirlik | OpenTelemetry, Aspire paneli |

---

## Servisler

| Servis | Veritabanı | Sorumluluk | Stream |
|---|---|---|---|
| **Order** | Cosmos DB | Siparişi `Pending` olarak kaydeder ve saga'yı başlatır; saga içinde siparişi onaylar, tamamlar veya iptal eder. | `order-service` |
| **Orkestratör** | PostgreSQL (`sagadb`) | Saga'nın durumunu tutar ve her olayda sıradaki komutu yayımlar. HTTP arayüzü yoktur. | `orchestrator` |
| **Customer** | SQL Server | Müşterinin var ve aktif olduğunu doğrular. | `customer-service` |
| **Product** | MongoDB | Stok ayırır, fiyat ve toplamı hesaplar; telafide stoğu iade eder. | `product-service` |
| **Payment** | PostgreSQL (`paymentdb`) | Ödemeyi alır; 10.000 TL üzerini reddeder. | `payment-service` |
| **Notification** | — | Saga sonucunu terminale yazar. | `notification-service` |
| **Gateway** | — | `/api/*` isteklerini ilgili servise yönlendirir. | — |

> [!TIP]
> Sipariş kimliği, saga kimliği ve mesajlardaki `CorrelationId` **aynı değerdir**. Bir siparişi bütün sistemde bu tek kimlikle izleyebilirsiniz.

### API Gateway rotaları

Rotalar [appsettings.json](src/gateway/YarpGateway/appsettings.json) içinde tanımlıdır; servis adresleri Aspire servis keşfiyle çözülür. Kimlik doğrulama veya hız sınırlama uygulanmaz.

| Yol | Hedef | Endpoint'ler |
|---|---|---|
| `/api/orders/**` | order-service | `POST /api/orders` · `GET /api/orders/{id}` |
| `/api/customers/**` | customer-service | Henüz yok |
| `/api/products/**` | product-service | Henüz yok |
| `/api/payments/**` | payment-service | Henüz yok |

### Başlangıç verisi

| Tür | Kimlik | Açıklama |
|---|---|---|
| Müşteri | `11111111-1111-1111-1111-111111111111` | Ali, aktif |
| Müşteri | `22222222-2222-2222-2222-222222222222` | Ayşe, pasif |
| Ürün | `aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa` | Klavye, 100 TL, stok 10 |
| Ürün | `bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb` | Dizüstü bilgisayar, 20.000 TL, stok 5 |

---

## Saga akışı

Saga'nın tamamı [OrderSaga.cs](src/orchestrator/SagaOrchestrator/OrderSaga.cs) içindeki `Initially(...)` ve `During(...)` bloklarında tanımlıdır. Durum her olaydan sonra `sagadb`'ye yazılır.

### Durum makinesi

Ok etiketleri `gelen olay / yayımlanan komut` biçimindedir.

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

| Kural | Açıklama |
|---|---|
| **Telafi** | Hangi adımda olursa olsun önce sipariş iptal edilir, stok tutulmuşsa ardından iade edilir. Hiçbir sipariş yarım durumda kalmaz; sebebiyle birlikte `Cancelled` olur. |
| **Hata** | Bir adım yeniden denemelere rağmen başarısız olursa MassTransit `Fault<komut>` yayımlar; orkestratör bunu başarısızlık olarak işler. |
| **Uymayan olaylar** | Saga'nın o anki durumuna uymayan bir olay (tekrar gelen veya geç kalan) `OnUnhandledEvent(Ignore)` ile atlanır. |

| Sonuç | Anlamı | Sipariş |
|---|---|---|
| `Completed` | Bütün adımlar başarılı | `Completed` |
| `Failed` | Stok tutulmadan başarısız (müşteri reddi, yetersiz stok) | `Cancelled` |
| `Compensated` | Stok tutulduktan sonra başarısız; stok iade edildi | `Cancelled` |

### Başarılı sipariş

`POST` saga'nın bitmesini beklemez: sipariş kaydedilip `SagaStarted` yayımlandığı anda `202` döner, saga arka planda ilerler.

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

<details>
<summary><b>Telafi örneği: ödeme reddedildi</b></summary>

<br>

Dizüstü bilgisayar 20.000 TL olduğu için ödeme limiti (10.000 TL) aşılır. Stok bu noktada ayrılmış olduğundan, sipariş iptal edildikten sonra iade edilir.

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

</details>

---

## Mesajlaşma

### Stream ve klasik kuyruk

| | Klasik kuyruk | Stream |
|---|---|---|
| Okunan mesaj | Silinir | Saklanır (bu projede 7 gün) |
| Okuma konumu | Tutulmaz | Her okuyucunun offset'i broker'da saklanır |
| Yeniden okuma | Mümkün değil | Herhangi bir offset'ten |
| Protokol | AMQP (5672) | Stream protokolü (5552) |

### Topoloji

MassTransit her mesaj türü için o türün adını taşıyan bir exchange oluşturur (ör. `SharedBus:ValidateCustomer`). Bir türü dinleyen servisin stream'i bu exchange'e bağlanır; böylece yayımlayan taraf alıcıyı bilmez, yalnızca mesaj türünü bilir.

```mermaid
flowchart LR
    orc["Orkestratör"] -->|Publish ValidateCustomer| ex1{{"exchange<br/>SharedBus:ValidateCustomer"}}
    ex1 --> st1[["stream<br/>customer-service"]]
    st1 -->|stream protokolü, 5552| cus["CustomerStep"]
    cus -->|Publish CustomerValidated| ex2{{"exchange<br/>SharedBus:CustomerValidated"}}
    ex2 --> st2[["stream<br/>orchestrator"]]
    st2 --> orc
```

Yayımlama AMQP (5672), okuma ise yerel stream protokolü (5552) üzerinden yapılır.

### Mesaj sözleşmeleri

Bütün sözleşmeler [Messages.cs](shared/SharedBus/Messages.cs) dosyasındadır. Komutları orkestratör, olayları adımı işleyen servis yayımlar.

| Mesaj | İşleyen | Sonuç olayları |
|---|---|---|
| `SagaStarted` *(olay)* | Orkestratör | — |
| `ValidateCustomer` | Customer | `CustomerValidated` · `CustomerRejected` |
| `ReserveStock` | Product | `StockReserved` · `StockRejected` |
| `ConfirmOrder` | Order | `OrderConfirmed` |
| `ProcessPayment` | Payment | `PaymentCompleted` · `PaymentFailed` |
| `CompleteOrder` | Order | `OrderCompleted` |
| `CancelOrder` *(telafi)* | Order | `OrderCancelled` |
| `ReleaseStock` *(telafi)* | Product | `StockReleased` |
| `SagaCompleted` · `SagaFailed` *(olay)* | Notification | — |

---

## Teslim garantileri

Hedef: **bir mesaj kaybolmamalı ve birden fazla kez işlenmemeli.** Bir mesajın tek bir servisteki yolu:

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

| Garanti | Mekanizma |
|---|---|
| Yayımlanan mesaj kaybolmaz | Her mesajda broker onayı (publisher confirm) beklenir. |
| Okunan ama işlenmeyen mesaj kaybolmaz | Offset yalnızca mesaj işlendikten sonra ilerler; servis yeniden başlayınca kaldığı yerden devam eder. |
| Paralel tekrar işleme olmaz | Tek aktif tüketici: birden çok kopya çalışsa da stream'i yalnızca biri okur. |
| Kalıcı hata saga'yı kilitlemez | Yeniden denemelerden sonra mesaj `_error` kuyruğuna taşınır ve `Fault<T>` ile telafi başlar. |
| Tekrar gelen mesaj zarar vermez | Her adım idempotent yazılmıştır (aşağıda). |

> [!NOTE]
> Offset en geç saniyede bir saklandığından, bir çökmeden sonra son birkaç mesaj yeniden gelebilir. Yayımlama AMQP üzerinden yapıldığı için broker tekrar yazılan mesajları ayıklamaz. Bu durumları her adım kendisi karşılar:

| Adım | Tekrar gelen mesaj neden zararsız |
|---|---|
| Customer | Yalnızca okuma yapar. |
| Product · ayırma | Tek atomik güncelleme; stok yalnızca bu saga henüz ayırmadıysa düşer. |
| Product · iade | Stok yalnızca bu saga hâlâ tutuyorsa geri verilir. |
| Payment | Saga kimliği birincil anahtardır; ikinci ödeme alınmaz, kayıtlı sonuç tekrar yayımlanır. |
| Order | Her komut yalnızca beklenen durumdaki siparişi değiştirir. |
| Orkestratör | Mevcut duruma uymayan olayları yok sayar. |

Bu kuralların kurulumu tek bir dosyadadır: [SagaBus.cs](shared/SharedBus/SagaBus.cs).

---

## Test senaryoları

[saga.http](saga.http) dosyası Rider, Visual Studio ve VS Code (REST Client) ile çalıştırılabilir. Her `POST` hemen `202` ve `orderId` döner; birkaç saniye sonra altındaki `GET` ile sonucu kontrol edin.

| # | Senaryo | İstek | Sipariş | Saga | Bildirim |
|:-:|---|---|---|---|---|
| 1 | ✅ Başarılı | Ali · klavye × 2 | `Completed` · 200 TL | `Completed` | Sipariş tamamlandı |
| 2 | ⛔ Pasif müşteri | Ayşe · klavye × 1 | `Cancelled` · "Müşteri pasif" | `Failed` | Sipariş başarısız |
| 3 | 📦 Yetersiz stok | Ali · klavye × 50 | `Cancelled` · "Yetersiz stok" | `Failed` | Sipariş başarısız |
| 4 | 💳 Ödeme reddi | Ali · dizüstü × 1 | `Cancelled` · "Ödeme reddedildi" | `Compensated` | Sipariş başarısız |

### Gözlemleme

| Nerede | Ne görülür |
|---|---|
| Aspire · **Traces** | Bir siparişin POST'tan bildirime kadar bütün adımları tek bir trace altında. |
| Aspire · **Console** (`notification-service`) | Her sipariş için bir `[BİLDİRİM]` satırı. |
| RabbitMQ · **Queues and Streams** | Altı servis kuyruğu `stream` tipinde; kalıcı hatalarda `{servis}_error` kuyrukları. |
| RabbitMQ · **Exchanges** | Her mesaj türü için bir `SharedBus:...` exchange'i. |
| `sagadb` | Her saga'nın `CurrentState`, tutar ve sebep bilgisi. |
| MongoDB · `products` | Senaryo 4'ten sonra stoğun iade edildiği ve rezervasyonun silindiği. |

<details>
<summary><b>Garantileri elle denemek</b></summary>

<br>

- **Kaldığı yerden devam:** Aspire panelinden `payment-service`'i durdurun, bir sipariş gönderin, servisi yeniden başlatın. Servis saklanan offset'ten devam eder ve saga tamamlanır.
- **Tek aktif tüketici:** Bir servisin ikinci kopyasını çalıştırın. RabbitMQ panelinde iki tüketici görünür, ancak mesajları yalnızca biri işler; aktif olan kapanınca diğeri devralır.

</details>

---

## Proje yapısı

```text
.
├── aspire/
│   ├── Microservice.AppHost/          # Servis ve container tanımları (AppHost.cs)
│   └── MicroService_ServiceDefaults/  # Sağlık kontrolleri, OpenTelemetry, servis keşfi
├── shared/
│   └── SharedBus/
│       ├── Messages.cs                # Bütün mesaj sözleşmeleri
│       └── SagaBus.cs                 # MassTransit + stream kurulumu
├── src/
│   ├── gateway/YarpGateway/           # Rotalar: appsettings.json
│   ├── orchestrator/SagaOrchestrator/
│   │   ├── OrderSaga.cs               # Saga state machine
│   │   └── SagaState.cs, SagaStateMap.cs, SagaDb.cs
│   └── services/
│       ├── OrderService/              # OrderStep.cs + /api/orders
│       ├── CustomerService/           # CustomerStep.cs
│       ├── ProductService/            # ProductStep.cs
│       ├── PaymentService/            # PaymentStep.cs
│       └── NotificationService/       # NotificationStep.cs
└── saga.http                          # Test senaryoları
```

**Kod kuralları**

- Her serviste saga adımı, `...Step.cs` adlı tek bir MassTransit consumer'ıdır.
- Her `.cs` dosyasında tek bir sınıf bulunur. İstisna: akışın bir bakışta görülebilmesi için birlikte tutulan `Messages.cs`.
- Kod içi açıklamalar ve loglar Türkçe, tanımlayıcılar İngilizcedir.

---

## Geliştirme

### Yeni bir HTTP endpoint'i

Customer, Product ve Payment servisleri web projesidir ve Gateway rotaları hazırdır. İlgili servisin `Program.cs` dosyasına endpoint eklemeniz yeterlidir:

```csharp
app.MapGet("/api/products", async (IMongoDatabase db) => /* ... */);
```

### Saga'ya yeni bir adım

1. Komut ve olay kayıtlarını [Messages.cs](shared/SharedBus/Messages.cs) dosyasına `CorrelatedBy<Guid>` ile ekleyin.
2. İlgili serviste bir `IConsumer<YeniKomut>` yazın ve `AddSagaBus(...)` çağrısında kaydedin. Adım, aynı mesaj tekrar gelse bile güvenli olmalıdır.
3. [OrderSaga.cs](src/orchestrator/SagaOrchestrator/OrderSaga.cs) dosyasına yeni `State` ve `Event`'leri ekleyip `During(...)` içinde geçişi tanımlayın. Başarısız olabilen adımları `Cancel(...)` ile telafi yoluna bağlayın.

### Yeni bir servis

AppHost'a ekleyip RabbitMQ'ya ve lisansa bağlayın; servis kendi adını taşıyan stream'den okur:

```csharp
// AppHost.cs
builder.AddDotnetProject("yeni-servis", "../../src/services/YeniServis/YeniServis.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense);

// YeniServis/Program.cs
builder.AddSagaBus("yeni-servis", x => x.AddConsumer<YeniStep>());
```

---

## Sorun giderme

<details>
<summary><b>Servisler "Waiting" durumunda kalıyor</b></summary>

<br>

Aspire logunda `Waiting for value from resource 'masstransit-license'` görünüyorsa lisans anahtarı girilmemiştir. [Hızlı başlangıç](#kurulum-ve-çalıştırma) adımını uygulayın veya Aspire panelindeki **Parameters** bölümünden değeri girin.

</details>

<details>
<summary><b>RabbitMQ stream eklentisi</b></summary>

<br>

Stream eklentisi RabbitMQ imajında varsayılan olarak kapalıdır. AppHost onu iki ortam değişkeniyle açar:

```csharp
.WithEnvironment("RABBITMQ_ENABLED_PLUGINS", "rabbitmq_management,rabbitmq_stream,rabbitmq_stream_management")
.WithEnvironment("RABBITMQ_ENABLED_PLUGINS_FILE", "/var/lib/rabbitmq/enabled_plugins")
```

İkinci satır zorunludur: imajdaki varsayılan eklenti dosyası salt okunurdur ve yalnızca ilk satır verilirse RabbitMQ açılırken çöker. Broker istemciye container'ın kendi adını bildirdiği için [SagaBus.cs](shared/SharedBus/SagaBus.cs) bağlantıyı her zaman aynı adres üzerinden kurar (`AddressResolver`).

</details>

<details>
<summary><b>IDE'de derleme hataları (<code>IConsumer</code> bulunamadı vb.)</b></summary>

<br>

Paketler değiştikten sonra IDE projeleri eski hâlleriyle tutuyor olabilir. Çözüme sağ tıklayıp **Reload All Projects** seçin; sorun sürerse önbelleği temizleyin. `dotnet build` hatasız tamamlanıyorsa kod doğrudur.

</details>

---

## Bilinen sınırlamalar

| Konu | Açıklama |
|---|---|
| **Ön sürüm paket** | Stream desteği MassTransit 9.3.1 ile geldi ve şu an yalnızca ön sürüm (`9.3.1-develop.256`) olarak yayımlanıyor; özellik "Early Access" durumundadır. |
| **Lisans** | MassTransit v9 ücretlidir. Ücretsiz v8, stream'i yalnızca AMQP üzerinden okuyabildiği için (broker'da offset ve tek aktif tüketici yok) tercih edilmedi. |
| **Yayında tekrar ayıklama** | Yayımlama AMQP ile yapıldığından broker tekrar yazılan mesajı ayıklamaz; tekrarlar adımlarda karşılanır. |
| **Atomik olmayan başlangıç** | `POST /api/orders` siparişi kaydettikten sonra `SagaStarted` yayımlanamazsa sipariş `Pending` kalır. Kalıcı çözüm outbox desenidir (ör. Cosmos DB change feed); demo sadeliği için eklenmedi. |
| **Bulut dağıtımı** | Ödeme veritabanı yerelde bir PostgreSQL container'ıdır; Azure'da PostgreSQL uyumlu bir hizmet (ör. Azure HorizonDB) kullanılabilir. Dağıtım yapılandırması bu projede yer almaz. |
