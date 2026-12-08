using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Driver;

namespace ProductService;

public class Product
{
    [BsonId] public string Id { get; set; } = "";
    public string Name { get; set; } = "";
    [BsonRepresentation(BsonType.Decimal128)] public decimal Price { get; set; }
    public int Stock { get; set; }
    public List<string> Reservations { get; set; } = [];

    public static async Task SeedAsync(IServiceProvider services)
    {
        var products = Collection(services);
        if (await products.CountDocumentsAsync(FilterDefinition<Product>.Empty) > 0) return;

        await products.InsertManyAsync(
        [
            new Product { Id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", Name = "Klavye", Price = 100, Stock = 10 },
            new Product { Id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", Name = "Dizüstü bilgisayar", Price = 20_000, Stock = 5 },
        ]);
    }

    public static IMongoCollection<Product> Collection(IServiceProvider services)
        => services.GetRequiredService<IMongoDatabase>().GetCollection<Product>("products");
}
