using MassTransit;
using SharedBus;

namespace SagaOrchestrator;
>
public class SagaState : SagaStateMachineInstance
{
    public Guid CorrelationId { get; set; }
    public string CurrentState { get; set; } = null!;
    public Guid CustomerId { get; set; }
    public List<OrderLine> Items { get; set; } = [];
    public decimal Amount { get; set; }

    /// <summary>Stok ayrıldı mı? Telafide stoğun iade edilip edilmeyeceğine bu karar verir.</summary>
    public bool StockHeld { get; set; }

    public string? Reason { get; set; }
}
