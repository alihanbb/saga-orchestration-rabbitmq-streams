using NotificationService;
using SharedBus;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.AddSagaBus("notification-service", x => x.AddConsumer<NotificationStep>());

builder.Build().Run();
