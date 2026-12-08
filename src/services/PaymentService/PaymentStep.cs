using MassTransit;
using SharedBus;

namespace PaymentService;

public sealed class PaymentStep(PaymentDb db) : IConsumer<ProcessPayment>
{
    private const decimal Limit = 10_000;

    public async Task Consume(ConsumeContext<ProcessPayment> context)
    {
        var cmd = context.Message;
        var payment = await db.Payments.FindAsync(cmd.CorrelationId);
        if (payment is null)
        {
            var approved = cmd.Amount <= Limit;
            payment = new Payment
            {
                SagaId = cmd.CorrelationId,
                Amount = cmd.Amount,
                Succeeded = approved,
                Reason = approved ? null : $"Ödeme reddedildi: tutar {Limit:N0} TL limitini aşıyor",
                CreatedAt = DateTime.UtcNow,
            };
            db.Payments.Add(payment);
            await db.SaveChangesAsync();
        }

        object result = payment.Succeeded
            ? new PaymentCompleted(cmd.CorrelationId)
            : new PaymentFailed(cmd.CorrelationId, payment.Reason!);
        await context.Publish(result);
    }
}
