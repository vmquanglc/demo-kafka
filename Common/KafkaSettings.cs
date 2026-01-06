using Confluent.Kafka;

public class KafkaSettings
{
    public string BootstrapServers { get; set; } = "";
    public Acks? Acks { get; set; }
    public bool EnableIdempotence { get; set; } = true;
    public int? MessageTimeoutMs { get; set; }
}
