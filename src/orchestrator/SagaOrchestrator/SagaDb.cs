using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;

namespace SagaOrchestrator;

public class SagaDb(DbContextOptions<SagaDb> options) : SagaDbContext(options)
{
    protected override IEnumerable<ISagaClassMap> Configurations => [new SagaStateMap()];
}
