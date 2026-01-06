using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

public class KafkaConsumerService
{
    private readonly ILogger<KafkaConsumerService> _logger;
    private readonly KafkaConsumerSettings _settings;
    private readonly IConsumer<string, string> _consumer;

    public KafkaConsumerService(
        ILogger<KafkaConsumerService> logger,
        IOptions<KafkaConsumerSettings> options)
    {
        _logger = logger;
        _settings = options.Value;

        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = _settings.GroupId,
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(_settings.AutoOffsetReset),
            EnableAutoCommit = _settings.EnableAutoCommit,
            SessionTimeoutMs = 10000,
            MaxPollIntervalMs = 300000,
            EnablePartitionEof = false,
            Debug = "consumer,cgrp,topic,fetch",
            LogConnectionClose = true,
        };
        
        _logger.LogInformation("Creating Kafka consumer with config: BootstrapServers={servers}, GroupId={groupId}, AutoOffsetReset={reset}", 
            _settings.BootstrapServers, _settings.GroupId, _settings.AutoOffsetReset);

        _consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, e) =>
            {
                _logger.LogError("Kafka consumer error: {reason}", e.Reason);
            })
            .SetLogHandler((_, log) =>
            {
                _logger.LogInformation("Kafka log: {level} - {message}", log.Level, log.Message);
            })
            .SetPartitionsAssignedHandler((c, partitions) =>
            {
                _logger.LogInformation("Partitions assigned: {partitions}", string.Join(", ", partitions));
            })
            .SetPartitionsRevokedHandler((c, partitions) =>
            {
                _logger.LogInformation("Partitions revoked: {partitions}", string.Join(", ", partitions));
            })
            .Build();
            
        _logger.LogInformation("Kafka consumer created successfully");
    }

    public void Subscribe(string topic)
    {
        _consumer.Subscribe(topic);
        _logger.LogInformation("Subscribed to Kafka topic: {topic} with GroupId: {groupId}, BootstrapServers: {servers}", 
            topic, _settings.GroupId, _settings.BootstrapServers);
        
        // Trigger first poll to join group
        _logger.LogInformation("Waiting for partition assignment...");
    }

    /// <summary>
    /// Consume loop dùng callback khi nhận được message
    /// </summary>
    public Task StartConsumeAsync(Func<ConsumeResult<string, string>, Task> onMessage, CancellationToken token)
    {
        return Task.Run(async () =>
        {
            try
            {
                _logger.LogInformation("Starting consume loop...");
                
                int pollAttempts = 0;
                while (!token.IsCancellationRequested)
                {
                    try
                    {
                        // Use timeout instead of token to avoid indefinite blocking
                        var result = _consumer.Consume(TimeSpan.FromSeconds(5));
                        
                        pollAttempts++;
                        if (pollAttempts % 10 == 0)
                        {
                            _logger.LogInformation("Poll attempt {attempts}, Assignment: {assignment}", 
                                pollAttempts, 
                                string.Join(", ", _consumer.Assignment ?? new List<TopicPartition>()));
                        }
                        
                        if (result == null)
                        {
                            // No message within timeout, continue loop
                            continue;
                        }
                        
                        if (!result.IsPartitionEOF)
                        {
                            _logger.LogInformation("Consuming message from topic {topic}, partition {partition}, offset {offset}", 
                                result.Topic, result.Partition.Value, result.Offset.Value);
                            
                            await onMessage(result);
                            
                            // Manual commit if EnableAutoCommit is false
                            if (!_settings.EnableAutoCommit)
                            {
                                _consumer.Commit(result);
                                _logger.LogDebug("Manually committed offset {offset}", result.Offset.Value);
                            }
                        }
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError("Consume error: {msg}", ex.Error.Reason);
                    }
                    catch (OperationCanceledException)
                    {
                        _logger.LogInformation("Consumer operation was cancelled");
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Unexpected error while consuming message");
                        await Task.Delay(1000, token); // Delay before retry
                    }
                }
            }
            finally
            {
                _logger.LogInformation("Closing Kafka consumer");
                _consumer.Close();
            }
        }, token);
    }
}