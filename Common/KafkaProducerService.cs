using Confluent.Kafka;
using Microsoft.Extensions.Options;

public class KafkaProducerService
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaSettings _settings;
    public KafkaProducerService(IOptions<KafkaSettings> options)
    {
        _settings = options.Value;

        var config = new ProducerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            Acks = _settings.Acks,
            EnableIdempotence = _settings.EnableIdempotence,
            MessageTimeoutMs = _settings.MessageTimeoutMs
        };

        _producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => Console.WriteLine($"Kafka producer error: {e.Reason}"))
            .Build();
    }
    public async Task<DeliveryResult<string,string>> PublishAsync(string topic, string key, string message)
    {
        var msg = new Message<string, string>
        {
            Key = key ?? Guid.NewGuid().ToString(),
            Value = message,
            Timestamp = Timestamp.Default
        };
        return await _producer.ProduceAsync(topic, msg);
    }
}
