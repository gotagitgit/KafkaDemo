namespace KafkaDemo.ConsumerGroupA.Models;

public record OrderPlaced(
    string OrderId,
    string CustomerName,
    string[] Items,
    decimal Total,
    DateTimeOffset Timestamp
);
