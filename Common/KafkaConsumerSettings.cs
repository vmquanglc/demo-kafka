public class KafkaConsumerSettings
{
    public string BootstrapServers { get; set; } = "";
    public string GroupId { get; set; } = "";
    public string AutoOffsetReset { get; set; } = "Earliest";
    public bool EnableAutoCommit { get; set; }
}