using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.ConsumerGroupA.Models;
using KafkaDemo.ServiceDefaults;

namespace KafkaDemo.ConsumerGroupA.Services;

public class OrderProcessingConsumer : BackgroundService
{
    private readonly KafkaSettings _settings;
    private readonly ILogger<OrderProcessingConsumer> _logger;
    private readonly string _instanceId;

    public OrderProcessingConsumer(KafkaSettings settings, ILogger<OrderProcessingConsumer> logger)
    {
        _settings = settings;
        _logger = logger;
        _instanceId = Environment.MachineName;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation(
            "[{Instance}] [order-processing] Consumer started. Subscribing to topic '{Topic}'",
            _instanceId, _settings.Topic);

        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = "order-processing",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,
            AutoCommitIntervalMs = 5000
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(_settings.Topic);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(TimeSpan.FromSeconds(1));
                    if (result is null) continue;

                    var order = JsonSerializer.Deserialize<OrderPlaced>(result.Message.Value);

                    _logger.LogInformation(
                        "[{Instance}] [order-processing] Partition={Partition} Offset={Offset} Key={Key} | " +
                        "Processing order: Customer={Customer} Items=[{Items}] Total={Total:C}",
                        _instanceId, result.Partition.Value, result.Offset.Value, result.Message.Key,
                        order?.CustomerName, string.Join(", ", order?.Items ?? []), order?.Total);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "[{Instance}] [order-processing] Consume error", _instanceId);
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }
}
