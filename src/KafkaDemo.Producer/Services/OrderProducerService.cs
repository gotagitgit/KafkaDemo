using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Producer.Models;
using KafkaDemo.ServiceDefaults;

namespace KafkaDemo.Producer.Services;

public class OrderProducerService : BackgroundService
{
    private readonly KafkaSettings _settings;
    private readonly ILogger<OrderProducerService> _logger;
    private readonly IProducer<string, string> _producer;

    private static readonly string[] SampleCustomers =
        ["Alice Smith", "Bob Johnson", "Carol Williams", "Dave Brown", "Eve Davis"];

    private static readonly string[] SampleItems =
        ["Laptop", "Mouse", "Keyboard", "Monitor", "Headphones", "Webcam", "USB Hub", "Desk Lamp"];

    public OrderProducerService(KafkaSettings settings, ILogger<OrderProducerService> logger)
    {
        _settings = settings;
        _logger = logger;

        _producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true
        }).Build();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("OrderProducerService started. Publishing to topic '{Topic}' every 2 seconds",
            _settings.Topic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var order = GenerateRandomOrder();
                var json = JsonSerializer.Serialize(order);

                var result = await _producer.ProduceAsync(_settings.Topic, new Message<string, string>
                {
                    Key = order.OrderId,
                    Value = json
                }, stoppingToken);

                _logger.LogInformation(
                    "[Producer] Sent OrderId={OrderId} Customer={Customer} Total={Total:C} → Partition={Partition} Offset={Offset}",
                    order.OrderId, order.CustomerName, order.Total,
                    result.Partition.Value, result.Offset.Value);
            }
            catch (ProduceException<string, string> ex)
            {
                _logger.LogError(ex, "Failed to produce message");
            }

            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    public static OrderPlaced GenerateRandomOrder()
    {
        var random = Random.Shared;
        var itemCount = random.Next(1, 4);
        var items = Enumerable.Range(0, itemCount)
            .Select(_ => SampleItems[random.Next(SampleItems.Length)])
            .ToArray();

        return new OrderPlaced(
            OrderId: Guid.NewGuid().ToString("N")[..8],
            CustomerName: SampleCustomers[random.Next(SampleCustomers.Length)],
            Items: items,
            Total: Math.Round((decimal)(random.NextDouble() * 500 + 10), 2),
            Timestamp: DateTimeOffset.UtcNow
        );
    }

    public override void Dispose()
    {
        _producer.Dispose();
        base.Dispose();
    }
}
