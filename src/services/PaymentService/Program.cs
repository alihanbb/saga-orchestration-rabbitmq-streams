using PaymentService;
using SharedBus;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddNpgsqlDbContext<PaymentDb>("paymentdb");
builder.AddSagaBus("payment-service", x => x.AddConsumer<PaymentStep>());

var app = builder.Build();

using (var scope = app.Services.CreateScope())
    await scope.ServiceProvider.GetRequiredService<PaymentDb>().Database.EnsureCreatedAsync();

// Gateway /api/payments isteklerini buraya yönlendirir; ileride eklenecek endpoint'ler burada tanımlanır.
app.MapDefaultEndpoints();
app.Run();
