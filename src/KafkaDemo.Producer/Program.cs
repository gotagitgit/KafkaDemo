using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Producer.Models;
using KafkaDemo.Producer.Services;
using KafkaDemo.ServiceDefaults;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();
builder.AddKafkaDefaults();

builder.Services.AddHostedService<TopicInitializer>();
builder.Services.AddHostedService<OrderProducerService>();

var app = builder.Build();

app.MapDefaultEndpoints();

app.MapPost("/orders", async (KafkaSettings settings) =>
{
    var order = OrderProducerService.GenerateRandomOrder();
    var json = JsonSerializer.Serialize(order);

    using var producer = new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = settings.BootstrapServers
    }).Build();

    var result = await producer.ProduceAsync(settings.Topic, new Message<string, string>
    {
        Key = order.OrderId,
        Value = json
    });

    return Results.Ok(new
    {
        order.OrderId,
        order.CustomerName,
        order.Items,
        order.Total,
        Partition = result.Partition.Value,
        Offset = result.Offset.Value
    });
});

app.MapGet("/", () => "KafkaDemo Producer - POST /orders to send a message");

app.Run();
