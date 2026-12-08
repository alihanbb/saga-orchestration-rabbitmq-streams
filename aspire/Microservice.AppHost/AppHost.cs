var builder = DistributedApplication.CreateBuilder(args);

var rabbitmq = builder.AddRabbitMQ("rabbitmq")
    .WithManagementPlugin(port: 15672)
    // Stream eklentisi dosya bağlamadan, ortam değişkeniyle açılır. İmajdaki eklenti dosyası salt-okunur
    // olduğu için liste yazılabilir bir yola (veri klasörü) yönlendirilir; aksi halde RabbitMQ açılışta çöker.
    .WithEnvironment("RABBITMQ_ENABLED_PLUGINS", "rabbitmq_management,rabbitmq_stream,rabbitmq_stream_management")
    .WithEnvironment("RABBITMQ_ENABLED_PLUGINS_FILE", "/var/lib/rabbitmq/enabled_plugins")
    .WithEndpoint(port: 5552, targetPort: 5552, scheme: "tcp", name: "stream", isProxied: false);

var mtLicense = builder.AddParameter("masstransit-license", secret: true);

var customerDb = builder.AddSqlServer("sql").AddDatabase("customerdb");
var productDb = builder.AddMongoDB("mongo").AddDatabase("productdb");

var orders = builder.AddAzureCosmosDB("cosmos")
    .RunAsEmulator()
    .AddCosmosDatabase("ordersdb")
    .AddContainer("orders", "/id");

var postgres = builder.AddPostgres("postgres");
var paymentDb = postgres.AddDatabase("paymentdb");
var sagaDb = postgres.AddDatabase("sagadb");

builder.AddDotnetProject("orchestrator", "../../src/orchestrator/SagaOrchestrator/SagaOrchestrator.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense)
    .WithReference(sagaDb).WaitFor(sagaDb);

var customerService = builder.AddDotnetProject("customer-service", "../../src/services/CustomerService/CustomerService.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense)
    .WithReference(customerDb).WaitFor(customerDb);

var productService = builder.AddDotnetProject("product-service", "../../src/services/ProductService/ProductService.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense)
    .WithReference(productDb).WaitFor(productDb);

var orderService = builder.AddDotnetProject("order-service", "../../src/services/OrderService/OrderService.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense)
    .WithReference(orders).WaitFor(orders);

var paymentService = builder.AddDotnetProject("payment-service", "../../src/services/PaymentService/PaymentService.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense)
    .WithReference(paymentDb).WaitFor(paymentDb);

builder.AddDotnetProject("notification-service", "../../src/services/NotificationService/NotificationService.csproj")
    .WithReference(rabbitmq).WaitFor(rabbitmq)
    .WithEnvironment("MT_LICENSE", mtLicense);

builder.AddDotnetProject("gateway", "../../src/gateway/YarpGateway/YarpGateway.csproj")
    .WithReference(orderService).WaitFor(orderService)
    .WithReference(customerService).WaitFor(customerService)
    .WithReference(productService).WaitFor(productService)
    .WithReference(paymentService).WaitFor(paymentService)
    .WithExternalHttpEndpoints();

builder.Build().Run();
