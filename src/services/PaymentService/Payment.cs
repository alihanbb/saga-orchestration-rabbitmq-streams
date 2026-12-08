using System.ComponentModel.DataAnnotations;

namespace PaymentService;

public class Payment
{
    [Key] public Guid SagaId { get; set; }
    public decimal Amount { get; set; }
    public bool Succeeded { get; set; }
    public string? Reason { get; set; }
    public DateTime CreatedAt { get; set; }
}
