using MassTransit;
using Microsoft.Azure.Cosmos;
using SharedBus;

namespace OrderService;


public sealed class OrderStep(Container orders) : IConsumer<ConfirmOrder>, IConsumer<CompleteOrder>, IConsumer<CancelOrder>
{
    public async Task Consume(ConsumeContext<ConfirmOrder> context)
    {
        var cmd = context.Message;
        // Sipariş yoksa hata fırlatılır; yeniden denemeler de başarısız olursa Fault<ConfirmOrder> saga'yı iptal yoluna sokar.
        var order = await OrderDocument.FindAsync(orders, cmd.CorrelationId.ToString())
            ?? throw new InvalidOperationException($"Sipariş bulunamadı: {cmd.CorrelationId}");

        if (order.Status == "Pending")
            await Save(order with { Items = cmd.Items, Total = cmd.Total, Status = "Confirmed" });
        await context.Publish(new OrderConfirmed(cmd.CorrelationId));
    }

    public async Task Consume(ConsumeContext<CompleteOrder> context)
    {
        var order = await OrderDocument.FindAsync(orders, context.Message.CorrelationId.ToString());
        if (order?.Status == "Confirmed")
            await Save(order with { Status = "Completed" });
        await context.Publish(new OrderCompleted(context.Message.CorrelationId));
    }

    public async Task Consume(ConsumeContext<CancelOrder> context)
    {
        var order = await OrderDocument.FindAsync(orders, context.Message.CorrelationId.ToString());
        if (order is { Status: "Pending" or "Confirmed" })
            await Save(order with { Status = "Cancelled", Reason = context.Message.Reason });
        await context.Publish(new OrderCancelled(context.Message.CorrelationId));
    }

    private Task Save(OrderDocument changed) => orders.ReplaceItemAsync(changed, changed.Id, new PartitionKey(changed.Id));
}
