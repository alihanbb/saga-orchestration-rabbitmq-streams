using System.Text.Json;
using MassTransit;
using Microsoft.Azure.Cosmos;
using OrderService;
using SharedBus;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddAzureCosmosContainer("orders", configureClientOptions: (_, options) =>
    options.UseSystemTextJsonSerializerWithOptions = JsonSerializerOptions.Web); 
builder.AddSagaBus("order-service", x => x.AddConsumer<OrderStep>());

var app = builder.Build();

app.MapDefaultEndpoints();

app.MapPost("/api/orders", async (CreateOrderRequest request, Container orders, IPublishEndpoint bus) =>
{
    var order = new OrderDocument(Guid.NewGuid().ToString(), request.CustomerId, request.Items, 0, "Pending");
    await orders.CreateItemAsync(order, new PartitionKey(order.Id));
    await bus.Publish(new SagaStarted(Guid.Parse(order.Id), request.CustomerId, request.Items));
    return Results.Accepted($"/api/orders/{order.Id}", new { orderId = order.Id });
});

app.MapGet("/api/orders/{orderId:guid}", async (Guid orderId, Container orders) =>
    await OrderDocument.FindAsync(orders, orderId.ToString()) is { } order
        ? Results.Ok(order)
        : Results.NotFound());

app.Run();
