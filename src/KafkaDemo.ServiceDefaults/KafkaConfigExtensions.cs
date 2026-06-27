using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace KafkaDemo.ServiceDefaults;

public static class KafkaConfigExtensions
{
    public static IHostApplicationBuilder AddKafkaDefaults(this IHostApplicationBuilder builder)
    {
        var settings = new KafkaSettings();

        var bootstrapServers = builder.Configuration["Kafka:BootstrapServers"];
        if (!string.IsNullOrWhiteSpace(bootstrapServers))
            settings.BootstrapServers = bootstrapServers;

        var topic = builder.Configuration["Kafka:Topic"];
        if (!string.IsNullOrWhiteSpace(topic))
            settings.Topic = topic;

        var partitions = builder.Configuration["Kafka:TopicPartitions"];
        if (int.TryParse(partitions, out var p))
            settings.TopicPartitions = p;

        builder.Services.AddSingleton(settings);

        return builder;
    }
}
