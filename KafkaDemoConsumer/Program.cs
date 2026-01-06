
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<Worker>();
builder.Services.Configure<KafkaConsumerSettings>(
    builder.Configuration.GetSection("Kafka")
);

builder.Services.AddSingleton<KafkaConsumerService>();

var host = builder.Build();
host.Run();
