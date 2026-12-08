using ProductService;
using SharedBus;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddMongoDBClient("productdb");
builder.AddSagaBus("product-service", x => x.AddConsumer<ProductStep>());

var app = builder.Build();
await Product.SeedAsync(app.Services);

app.MapDefaultEndpoints();
app.Run();
