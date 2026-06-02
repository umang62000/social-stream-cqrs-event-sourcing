using CQRS.Core.Consumers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;

namespace Post.Query.Infrastructure.Consumers
{
    public class ConsumerHostedService : IHostedService
    {
        private readonly ILogger<ConsumerHostedService> _logger;
        private readonly IServiceProvider _serviceProvider;
        private readonly string _topic;

        public ConsumerHostedService(ILogger<ConsumerHostedService> logger, IServiceProvider serviceProvider, IConfiguration configuration)
        {
            _logger = logger;
            _serviceProvider = serviceProvider;
            // prefer configuration but fall back to environment variable
            _topic = configuration["KAFKA_TOPIC"] ?? Environment.GetEnvironmentVariable("KAFKA_TOPIC");
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Event Consumer Service running.");

            if (string.IsNullOrWhiteSpace(_topic))
            {
                _logger.LogError("KAFKA_TOPIC is not configured. Set KAFKA_TOPIC in launchSettings, environment or appsettings.");
                throw new InvalidOperationException("KAFKA_TOPIC is not configured. Set KAFKA_TOPIC in launchSettings, environment or appsettings.");
            }

            using (IServiceScope scope = _serviceProvider.CreateScope())
            {
                var eventConsumer = scope.ServiceProvider.GetRequiredService<IEventConsumer>();

                Task.Run(() => eventConsumer.Consume(_topic), cancellationToken);
            }

            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Event Consumer Service Stopped");

            return Task.CompletedTask;
        }
    }
}