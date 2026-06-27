var builder = DistributedApplication.CreateBuilder(args);

// Kafka is an external resource managed by docker-compose.
// The connection string is read from appsettings.json or environment variables.
var kafka = builder.AddConnectionString("kafka");

var producer = builder.AddProject<Projects.KafkaDemo_Producer>("producer")
    .WithReference(kafka);

var consumerGroupA = builder.AddProject<Projects.KafkaDemo_ConsumerGroupA>("consumer-group-a")
    .WithReference(kafka)
    .WithReplicas(2);

var consumerGroupB = builder.AddProject<Projects.KafkaDemo_ConsumerGroupB>("consumer-group-b")
    .WithReference(kafka)
    .WithReplicas(2);

builder.Build().Run();
