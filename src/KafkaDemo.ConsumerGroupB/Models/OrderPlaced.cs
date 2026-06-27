namespace KafkaDemo.ConsumerGroupB.Models;

public record OrderPlaced(
    string OrderId,
    string CustomerName,
    string[] Items,
    decimal Total,
    DateTimeOffset Timestamp
);
