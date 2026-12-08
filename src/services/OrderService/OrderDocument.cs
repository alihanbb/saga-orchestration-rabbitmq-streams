using System.Net;
using Microsoft.Azure.Cosmos;
using SharedBus;

namespace OrderService;

/// <summary>
/// Sipariş dokümanı. Kimliği saga kimliğidir: bir saga asla iki sipariş oluşturamaz.
/// Durumlar: Pending -> Confirmed -> Completed, ya da herhangi bir anda Cancelled.
/// </summary>
public sealed record OrderDocument(
    string Id,
    Guid CustomerId,
    List<OrderLine> Items,
    decimal Total,
    string Status,
    string? Reason = null)
{
    public static async Task<OrderDocument?> FindAsync(Container orders, string id)
    {
        try
        {
            return (await orders.ReadItemAsync<OrderDocument>(id, new PartitionKey(id))).Resource;
        }
        catch (CosmosException e) when (e.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }
    }
}
