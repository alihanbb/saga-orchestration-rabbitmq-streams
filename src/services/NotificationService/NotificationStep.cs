using MassTransit;
using SharedBus;

namespace NotificationService;

public sealed class NotificationStep : IConsumer<SagaCompleted>, IConsumer<SagaFailed>
{
    public Task Consume(ConsumeContext<SagaCompleted> context)
    {
        Console.WriteLine($"[BİLDİRİM] Sipariş tamamlandı. Saga {context.Message.CorrelationId}, tutar {context.Message.Amount:N2} TL");
        return Task.CompletedTask;
    }

    public Task Consume(ConsumeContext<SagaFailed> context)
    {
        Console.WriteLine($"[BİLDİRİM] Sipariş başarısız. Saga {context.Message.CorrelationId}, sebep: {context.Message.Reason}");
        return Task.CompletedTask;
    }
}
