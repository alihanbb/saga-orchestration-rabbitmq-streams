using MassTransit;
using SharedBus;

namespace CustomerService;

public sealed class CustomerStep(CustomerDb db) : IConsumer<ValidateCustomer>
{
    public async Task Consume(ConsumeContext<ValidateCustomer> context)
    {
        var cmd = context.Message;
        var customer = await db.Customers.FindAsync(cmd.CustomerId);

        object result = customer switch
        {
            null => new CustomerRejected(cmd.CorrelationId, "Müşteri bulunamadı"),
            { IsActive: false } => new CustomerRejected(cmd.CorrelationId, "Müşteri pasif"),
            _ => new CustomerValidated(cmd.CorrelationId),
        };
        await context.Publish(result);
    }
}
