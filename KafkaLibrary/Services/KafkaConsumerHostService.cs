using Confluent.Kafka;
using KafkaLibrary.Options;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace KafkaLibrary.Services
{
    public abstract class KafkaConsumerHostService<K, M> : IHostedService
    {
        private readonly ILogger _logger;
        private readonly IGatewayMessageHandler<K, M> _handler;
        private CancellationTokenSource _cts;
        private ConsumerConfig _consumerConfig;
        private readonly KafkaSubscribeSection _subscribeSection;

        protected KafkaConsumerHostService(ILogger logger, KafkaSubscribeSection subscribeSection, IGatewayMessageHandler<K, M> handler)
        {
            _logger = logger;
            _handler = handler;
            _subscribeSection = subscribeSection;
            ConfigureConsumer(subscribeSection);
        }

        private void ConfigureConsumer(KafkaSubscribeSection subscribeSection)
        {
            _consumerConfig = new ConsumerConfig()
            {
                BootstrapServers = subscribeSection.BootstrapServers,
                GroupId = subscribeSection.GroupId,
                AutoOffsetReset = subscribeSection.AutoOffsetReset,
                EnableAutoCommit = subscribeSection.EnableAutoCommit,
                AutoCommitIntervalMs = subscribeSection.AutoCommitIntervalMs
            };
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _cts = new CancellationTokenSource();
            Task.Run(StartConsume, _cts.Token);
            _logger.LogInformation($"{GetType().Name} запущен.");
            return Task.CompletedTask;
        }

        private async void StartConsume()
        {
            using var consumer = new ConsumerBuilder<K, M>(_consumerConfig).Build();
            consumer.Subscribe(_subscribeSection.Topic);

            while (!_cts.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(_cts.Token);
                    _logger.LogInformation($"Получили сообзение из топика:{_subscribeSection.Topic}");
                    _logger.LogDebug($"Cообщение '{consumeResult.Message.Value}' at: '{consumeResult.TopicPartitionOffset}'.");

                    var sw = Stopwatch.StartNew();
                    await _handler.Handle(consumeResult.Message, _cts.Token);

                    if ((bool)!_consumerConfig.EnableAutoCommit /*&& consumeResult.Offset % commitPeriod == 0*/)
                    {
                        try
                        {
                            consumer.Commit(consumeResult);
                        }
                        catch (KafkaException e)
                        {
                            _logger.LogError(e, $"Commit error: {e.Error.Reason}");
                        }
                    }

                    sw.Stop();
                    _logger.LogInformation($"Сообщение обработано за {sw.ElapsedMilliseconds} мс.");
                }
                catch (ConsumeException e)
                {
                    _logger.LogError($"Error occured: {e.Error.Reason}");
                }
                catch (OperationCanceledException)
                {
                    consumer.Close();
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError($"Unhandled Exception: {ex.Message}");
                    consumer.Close();
                    break;
                }
            }
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _cts?.Cancel();
            _logger.LogWarning($"{GetType().Name} остановлен.");
            return Task.CompletedTask;
        }
    }
}
