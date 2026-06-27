namespace KafkaDemo.Producer.Models;

public record OrderPlaced(
    string OrderId,
    string CustomerName,
    string[] Items,
    decimal Total,
    DateTimeOffset Timestamp
);
