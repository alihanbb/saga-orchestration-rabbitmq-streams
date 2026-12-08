using SharedBus;

namespace OrderService;

public sealed record CreateOrderRequest(Guid CustomerId, List<OrderLine> Items);
