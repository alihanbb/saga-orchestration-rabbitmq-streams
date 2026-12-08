using Microsoft.EntityFrameworkCore;

namespace CustomerService;

public class CustomerDb(DbContextOptions<CustomerDb> options) : DbContext(options)
{
    public DbSet<Customer> Customers => Set<Customer>();

    public static async Task SeedAsync(IServiceProvider services)
    {
        using var scope = services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<CustomerDb>();
        await db.Database.EnsureCreatedAsync();
        if (await db.Customers.AnyAsync()) return;

        db.Customers.AddRange(
            new Customer { Id = Guid.Parse("11111111-1111-1111-1111-111111111111"), Name = "Ali", IsActive = true },
            new Customer { Id = Guid.Parse("22222222-2222-2222-2222-222222222222"), Name = "Ayşe", IsActive = false });
        await db.SaveChangesAsync();
    }
}
