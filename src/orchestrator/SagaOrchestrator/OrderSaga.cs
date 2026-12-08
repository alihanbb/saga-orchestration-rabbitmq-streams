using MassTransit;
using SharedBus;

namespace SagaOrchestrator;

public class OrderSaga : MassTransitStateMachine<SagaState>
{
    public State ValidatingCustomer { get; private set; } = null!;
    public State ReservingStock { get; private set; } = null!;
    public State ConfirmingOrder { get; private set; } = null!;
    public State ProcessingPayment { get; private set; } = null!;
    public State CompletingOrder { get; private set; } = null!;
    public State Completed { get; private set; } = null!;
    public State CancellingOrder { get; private set; } = null!;
    public State ReleasingStock { get; private set; } = null!;
    public State Compensated { get; private set; } = null!;
    public State Failed { get; private set; } = null!;

    public Event<SagaStarted> SagaStarted { get; private set; } = null!;
    public Event<CustomerValidated> CustomerValidated { get; private set; } = null!;
    public Event<CustomerRejected> CustomerRejected { get; private set; } = null!;
    public Event<StockReserved> StockReserved { get; private set; } = null!;
    public Event<StockRejected> StockRejected { get; private set; } = null!;
    public Event<OrderConfirmed> OrderConfirmed { get; private set; } = null!;
    public Event<PaymentCompleted> PaymentCompleted { get; private set; } = null!;
    public Event<PaymentFailed> PaymentFailed { get; private set; } = null!;
    public Event<OrderCompleted> OrderCompleted { get; private set; } = null!;
    public Event<OrderCancelled> OrderCancelled { get; private set; } = null!;
    public Event<StockReleased> StockReleased { get; private set; } = null!;

    public Event<Fault<ValidateCustomer>> ValidateCustomerFaulted { get; private set; } = null!;
    public Event<Fault<ReserveStock>> ReserveStockFaulted { get; private set; } = null!;
    public Event<Fault<ConfirmOrder>> ConfirmOrderFaulted { get; private set; } = null!;
    public Event<Fault<ProcessPayment>> ProcessPaymentFaulted { get; private set; } = null!;

    public OrderSaga()
    {
        InstanceState(s => s.CurrentState);

        // Fault<T> CorrelatedBy olmadığından saga'ya içindeki komutun kimliğiyle bağlanır.
        Event(() => ValidateCustomerFaulted, e => e.CorrelateById(c => c.Message.Message.CorrelationId));
        Event(() => ReserveStockFaulted, e => e.CorrelateById(c => c.Message.Message.CorrelationId));
        Event(() => ConfirmOrderFaulted, e => e.CorrelateById(c => c.Message.Message.CorrelationId));
        Event(() => ProcessPaymentFaulted, e => e.CorrelateById(c => c.Message.Message.CorrelationId));

  
        Initially(
            When(SagaStarted)
                .Then(c => { c.Saga.CustomerId = c.Message.CustomerId; c.Saga.Items = c.Message.Items; })
                .Publish(c => new ValidateCustomer(c.Saga.CorrelationId, c.Saga.CustomerId))
                .TransitionTo(ValidatingCustomer));

        During(ValidatingCustomer,
            When(CustomerValidated)
                .Publish(c => new ReserveStock(c.Saga.CorrelationId, c.Saga.Items))
                .TransitionTo(ReservingStock),
            Cancel(When(CustomerRejected), c => c.Message.Reason),
            Cancel(When(ValidateCustomerFaulted), FaultReason));

        During(ReservingStock,
            When(StockReserved)
                .Then(c => { c.Saga.Items = c.Message.Items; c.Saga.Amount = c.Message.Total; c.Saga.StockHeld = true; })
                .Publish(c => new ConfirmOrder(c.Saga.CorrelationId, c.Saga.Items, c.Saga.Amount))
                .TransitionTo(ConfirmingOrder),
            Cancel(When(StockRejected), c => c.Message.Reason),
            Cancel(When(ReserveStockFaulted), FaultReason));

        During(ConfirmingOrder,
            When(OrderConfirmed)
                .Publish(c => new ProcessPayment(c.Saga.CorrelationId, c.Saga.CustomerId, c.Saga.Amount))
                .TransitionTo(ProcessingPayment),
            Cancel(When(ConfirmOrderFaulted), FaultReason));

        During(ProcessingPayment,
            When(PaymentCompleted)
                .Publish(c => new CompleteOrder(c.Saga.CorrelationId))
                .TransitionTo(CompletingOrder),
            Cancel(When(PaymentFailed), c => c.Message.Reason),
            Cancel(When(ProcessPaymentFaulted), FaultReason));

        During(CompletingOrder,
            When(OrderCompleted)
                .Publish(c => new SagaCompleted(c.Saga.CorrelationId, c.Saga.Amount))
                .TransitionTo(Completed));

        // ---- telafi: sipariş iptal edildi, stok tutulduysa iade et ----
        During(CancellingOrder,
            When(OrderCancelled)
                .IfElse(c => c.Saga.StockHeld,
                    held => held
                        .Publish(c => new ReleaseStock(c.Saga.CorrelationId, c.Saga.Items))
                        .TransitionTo(ReleasingStock),
                    notHeld => notHeld
                        .Publish(c => new SagaFailed(c.Saga.CorrelationId, c.Saga.Reason!))
                        .TransitionTo(Failed)));

        During(ReleasingStock,
            When(StockReleased)
                .Publish(c => new SagaFailed(c.Saga.CorrelationId, c.Saga.Reason!))
                .TransitionTo(Compensated));

        // Tekrar gelen ya da geç kalan olaylar hata üretmez, sessizce atlanır.
        OnUnhandledEvent(c => c.Ignore());
    }

    /// <summary>Saga'yı iptal yoluna sokar: sebebi kaydeder ve siparişin iptal edilmesini ister.</summary>
    private EventActivityBinder<SagaState, T> Cancel<T>(
        EventActivityBinder<SagaState, T> binder, Func<BehaviorContext<SagaState, T>, string> reason) where T : class =>
        binder
            .Then(c => c.Saga.Reason = reason(c))
            .Publish(c => new CancelOrder(c.Saga.CorrelationId, c.Saga.Reason!))
            .TransitionTo(CancellingOrder);

    private static string FaultReason<T>(BehaviorContext<SagaState, Fault<T>> c) =>
        $"{typeof(T).Name} başarısız: {c.Message.Exceptions.FirstOrDefault()?.Message}";
}
