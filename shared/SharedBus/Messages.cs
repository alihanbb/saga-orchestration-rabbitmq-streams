using MassTransit;

namespace SharedBus;
public sealed record OrderLine(Guid ProductId, int Quantity, decimal UnitPrice = 0);

public sealed record SagaStarted(Guid CorrelationId, Guid CustomerId, List<OrderLine> Items) : CorrelatedBy<Guid>;
public sealed record SagaCompleted(Guid CorrelationId, decimal Amount) : CorrelatedBy<Guid>;
public sealed record SagaFailed(Guid CorrelationId, string Reason) : CorrelatedBy<Guid>;

public sealed record ValidateCustomer(Guid CorrelationId, Guid CustomerId) : CorrelatedBy<Guid>;
public sealed record CustomerValidated(Guid CorrelationId) : CorrelatedBy<Guid>;
public sealed record CustomerRejected(Guid CorrelationId, string Reason) : CorrelatedBy<Guid>;

public sealed record ReserveStock(Guid CorrelationId, List<OrderLine> Items) : CorrelatedBy<Guid>;
public sealed record StockReserved(Guid CorrelationId, List<OrderLine> Items, decimal Total) : CorrelatedBy<Guid>;
public sealed record StockRejected(Guid CorrelationId, string Reason) : CorrelatedBy<Guid>;
public sealed record ReleaseStock(Guid CorrelationId, List<OrderLine> Items) : CorrelatedBy<Guid>;
public sealed record StockReleased(Guid CorrelationId) : CorrelatedBy<Guid>;

public sealed record ConfirmOrder(Guid CorrelationId, List<OrderLine> Items, decimal Total) : CorrelatedBy<Guid>;
public sealed record OrderConfirmed(Guid CorrelationId) : CorrelatedBy<Guid>;
public sealed record CompleteOrder(Guid CorrelationId) : CorrelatedBy<Guid>;
public sealed record OrderCompleted(Guid CorrelationId) : CorrelatedBy<Guid>;
public sealed record CancelOrder(Guid CorrelationId, string Reason) : CorrelatedBy<Guid>;
public sealed record OrderCancelled(Guid CorrelationId) : CorrelatedBy<Guid>;

public sealed record ProcessPayment(Guid CorrelationId, Guid CustomerId, decimal Amount) : CorrelatedBy<Guid>;
public sealed record PaymentCompleted(Guid CorrelationId) : CorrelatedBy<Guid>;
public sealed record PaymentFailed(Guid CorrelationId, string Reason) : CorrelatedBy<Guid>;
