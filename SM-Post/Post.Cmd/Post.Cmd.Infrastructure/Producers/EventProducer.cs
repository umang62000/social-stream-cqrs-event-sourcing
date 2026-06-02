using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;
using CQRS.Core.Events;
using CQRS.Core.Producers;
using Microsoft.Extensions.Options;

namespace Post.Cmd.Infrastructure.Producers
{
    public class EventProducer : IEventProducer
    {
        private readonly ProducerConfig _config;

        public EventProducer(IOptions<ProducerConfig> config)
        {
            _config = config.Value;
        }

        public async Task ProduceAsync<T>(string topic, T @event) where T : BaseEvent
        {
            if (string.IsNullOrWhiteSpace(topic))
                throw new InvalidOperationException("KAFKA_TOPIC is not configured. Set the KAFKA_TOPIC environment variable or configuration.");

            if (string.IsNullOrWhiteSpace(_config?.BootstrapServers))
                throw new InvalidOperationException("ProducerConfig.BootstrapServers is not configured. Set ProducerConfig:BootstrapServers in appsettings or environment.");

            using var producer = new ProducerBuilder<string, string>(_config)
                    .SetKeySerializer(Serializers.Utf8)
                    .SetValueSerializer(Serializers.Utf8)
                    .Build();

            var eventMessage = new Message<string, string>
            {
                Key = Guid.NewGuid().ToString(),
                Value = JsonSerializer.Serialize(@event, @event.GetType())
            };

            // Protect against hanging when Kafka broker is unreachable by applying a timeout
            var produceTask = producer.ProduceAsync(topic, eventMessage);
            var timeoutTask = Task.Delay(TimeSpan.FromSeconds(10));

            var finished = await Task.WhenAny(produceTask, timeoutTask);
            if (finished != produceTask)
            {
                // Attempt to flush pending messages and dispose producer
                try { producer.Flush(TimeSpan.FromSeconds(1)); } catch { }
                throw new TimeoutException($"Timed out producing message to topic '{topic}'. Ensure Kafka is running at '{_config.BootstrapServers}'.");
            }

            var deliveryResult = await produceTask; // already completed

            if (deliveryResult.Status == PersistenceStatus.NotPersisted)
            {
                throw new Exception($"Could not produce {@event.GetType().Name} message to topic - {topic} due to the following reason: {deliveryResult.Message}!");
            }
        }
    }
}