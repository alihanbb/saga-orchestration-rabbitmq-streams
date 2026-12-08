using MassTransit;
using MongoDB.Driver;
using SharedBus;

namespace ProductService;

public sealed class ProductStep(IServiceProvider services) : IConsumer<ReserveStock>, IConsumer<ReleaseStock>
{
    private readonly IMongoCollection<Product> _products = Product.Collection(services);

    public async Task Consume(ConsumeContext<ReserveStock> context)
    {
        var cmd = context.Message;
        var sagaId = cmd.CorrelationId.ToString();
        var reserved = new List<OrderLine>();

        foreach (var line in cmd.Items)
        {
            var productId = line.ProductId.ToString();

            var product = await _products.FindOneAndUpdateAsync(
                    p => p.Id == productId && p.Stock >= line.Quantity && !p.Reservations.Contains(sagaId),
                    Builders<Product>.Update.Inc(p => p.Stock, -line.Quantity).Push(p => p.Reservations, sagaId))
                // Komut tekrar teslim edildi: ayırma zaten var, stoğu ikinci kez düşürme.
                ?? await _products.Find(p => p.Id == productId && p.Reservations.Contains(sagaId)).FirstOrDefaultAsync();

            if (product is null)
            {
                await Release(sagaId, reserved);
                await context.Publish(new StockRejected(cmd.CorrelationId, $"Yetersiz stok: {productId}"));
                return;
            }

            reserved.Add(line with { UnitPrice = product.Price });
        }

        await context.Publish(new StockReserved(cmd.CorrelationId, reserved, reserved.Sum(l => l.UnitPrice * l.Quantity)));
    }

    public async Task Consume(ConsumeContext<ReleaseStock> context)
    {
        await Release(context.Message.CorrelationId.ToString(), context.Message.Items);
        await context.Publish(new StockReleased(context.Message.CorrelationId));
    }

    private async Task Release(string sagaId, List<OrderLine> lines)
    {
        foreach (var line in lines)
        {
            var productId = line.ProductId.ToString();
            // Stoğu yalnızca bu saga hâlâ tutuyorsa geri verir; iki kez iade etmek hiçbir şeyi değiştirmez.
            await _products.UpdateOneAsync(
                p => p.Id == productId && p.Reservations.Contains(sagaId),
                Builders<Product>.Update.Inc(p => p.Stock, line.Quantity).Pull(p => p.Reservations, sagaId));
        }
    }
}
