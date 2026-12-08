using CustomerService;
using SharedBus;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddSqlServerDbContext<CustomerDb>("customerdb");
builder.AddSagaBus("customer-service", x => x.AddConsumer<CustomerStep>());

var app = builder.Build();
await CustomerDb.SeedAsync(app.Services);

app.MapDefaultEndpoints();
app.Run();
