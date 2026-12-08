using MassTransit;
using SagaOrchestrator;
using SharedBus;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.AddNpgsqlDbContext<SagaDb>("sagadb");
builder.AddSagaBus("orchestrator", x =>
    x.AddSagaStateMachine<OrderSaga, SagaState>()
        .EntityFrameworkRepository(r =>
        {
            r.ExistingDbContext<SagaDb>();
            r.UsePostgres();
        }));

var host = builder.Build();

using (var scope = host.Services.CreateScope())
    await scope.ServiceProvider.GetRequiredService<SagaDb>().Database.EnsureCreatedAsync();

host.Run();
