using System.Net;
using MassTransit;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Stream.Client;

namespace SharedBus;

public static class SagaBus
{
    public static IHostApplicationBuilder AddSagaBus(
        this IHostApplicationBuilder builder, string endpointName, Action<IBusRegistrationConfigurator> register)
    {
        var rabbit = new Uri(builder.Configuration.GetConnectionString("rabbitmq")
            ?? throw new InvalidOperationException("'rabbitmq' bağlantı adresi tanımlı değil"));
        var credentials = rabbit.UserInfo.Split(':');

        var streamEndpoint = new DnsEndPoint(rabbit.Host, builder.Configuration.GetValue("RabbitMQ:StreamPort", 5552));

        builder.Services.AddMassTransit(x =>
        {
            register(x);

            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(rabbit.Host, (ushort)rabbit.Port, "/", h =>
                {
                    h.Username(Uri.UnescapeDataString(credentials[0]));
                    h.Password(Uri.UnescapeDataString(credentials[1]));
                });

                cfg.ReceiveEndpoint(endpointName, e =>
                {
                    e.Stream(endpointName, singleActiveConsumer: true, stream =>
                    {
                        stream.MaxAge = TimeSpan.FromDays(7);
                        stream.FromFirst(); 
                        stream.ConfigureStreamSystem(system =>
                        {
                            system.Endpoints = [streamEndpoint];
                            system.AddressResolver = new AddressResolver(streamEndpoint);
                        });
                    });

                    e.UseMessageRetry(r => r.Interval(3, TimeSpan.FromSeconds(1)));
                    e.ConfigureConsumers(context);
                    e.ConfigureSagas(context);
                });
            });
        });

        return builder;
    }
}
