using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace SagaOrchestrator;

public class SagaStateMap : SagaClassMap<SagaState>
{
    protected override void Configure(EntityTypeBuilder<SagaState> entity, ModelBuilder model)
    {
        entity.Property(s => s.CurrentState).HasMaxLength(64);
        entity.OwnsMany(s => s.Items, items => items.ToJson());
    }
}
