using KafkaDemo.ConsumerGroupA.Services;
using KafkaDemo.ServiceDefaults;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.AddKafkaDefaults();

builder.Services.AddHostedService<OrderProcessingConsumer>();

var host = builder.Build();
host.Run();
