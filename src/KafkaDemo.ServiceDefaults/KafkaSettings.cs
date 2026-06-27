namespace KafkaDemo.ServiceDefaults;

public class KafkaSettings
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "orders";
    public int TopicPartitions { get; set; } = 3;
}
