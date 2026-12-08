using Microsoft.EntityFrameworkCore;

namespace PaymentService;

public class PaymentDb(DbContextOptions<PaymentDb> options) : DbContext(options)
{
    public DbSet<Payment> Payments => Set<Payment>();
}
