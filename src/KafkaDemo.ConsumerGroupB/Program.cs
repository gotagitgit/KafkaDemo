using KafkaDemo.ConsumerGroupB.Services;
using KafkaDemo.ServiceDefaults;

var builder = Host.CreateApplicationBuilder(args);

builder.AddServiceDefaults();
builder.AddKafkaDefaults();

builder.Services.AddHostedService<AnalyticsConsumer>();

var host = builder.Build();
host.Run();
