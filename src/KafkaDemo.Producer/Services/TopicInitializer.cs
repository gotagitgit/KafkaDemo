using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaDemo.ServiceDefaults;

namespace KafkaDemo.Producer.Services;

public class TopicInitializer : IHostedService
{
    private readonly KafkaSettings _settings;
    private readonly ILogger<TopicInitializer> _logger;

    public TopicInitializer(KafkaSettings settings, ILogger<TopicInitializer> logger)
    {
        _settings = settings;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        using var adminClient = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = _settings.BootstrapServers }
        ).Build();

        try
        {
            await adminClient.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = _settings.Topic,
                    NumPartitions = _settings.TopicPartitions,
                    ReplicationFactor = 1
                }
            ]);

            _logger.LogInformation(
                "Created topic '{Topic}' with {Partitions} partitions",
                _settings.Topic, _settings.TopicPartitions);
        }
        catch (CreateTopicsException ex) when (ex.Results[0].Error.Code == ErrorCode.TopicAlreadyExists)
        {
            _logger.LogInformation("Topic '{Topic}' already exists", _settings.Topic);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
