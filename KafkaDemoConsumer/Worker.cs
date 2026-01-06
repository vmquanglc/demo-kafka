public class Worker : BackgroundService
{
    private readonly KafkaConsumerService _consumer;
    private readonly ILogger<Worker> _logger;

    public Worker(KafkaConsumerService consumer, ILogger<Worker> logger)
    {
        _consumer = consumer;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _consumer.Subscribe("topic-test");

        await _consumer.StartConsumeAsync(async (result) =>
        {
            _logger.LogInformation("Received: {value}", result.Message.Value);

            // TODO: xử lý message (gọi DB, logic, v.v…)
            await Task.CompletedTask;

        }, stoppingToken);
    }
}
