using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.ConsumerGroupB.Models;
using KafkaDemo.ServiceDefaults;

namespace KafkaDemo.ConsumerGroupB.Services;

public class AnalyticsConsumer : BackgroundService
{
    private readonly KafkaSettings _settings;
    private readonly ILogger<AnalyticsConsumer> _logger;
    private readonly string _instanceId;
    private int _orderCount;
    private decimal _runningTotal;

    public AnalyticsConsumer(KafkaSettings settings, ILogger<AnalyticsConsumer> logger)
    {
        _settings = settings;
        _logger = logger;
        _instanceId = Environment.MachineName;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation(
            "[{Instance}] [analytics] Consumer started. Subscribing to topic '{Topic}'",
            _instanceId, _settings.Topic);

        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = "analytics",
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

                    if (order is not null)
                    {
                        _orderCount++;
                        _runningTotal += order.Total;
                    }

                    _logger.LogInformation(
                        "[{Instance}] [analytics] Partition={Partition} Offset={Offset} Key={Key} | " +
                        "Orders processed: {Count} | Running total: {Total:C}",
                        _instanceId, result.Partition.Value, result.Offset.Value, result.Message.Key,
                        _orderCount, _runningTotal);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "[{Instance}] [analytics] Consume error", _instanceId);
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }
}
