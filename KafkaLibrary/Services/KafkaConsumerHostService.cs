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
        private Task _consumerTask;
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
            _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _consumerTask = StartConsume(_cts.Token);
            _logger.LogInformation($"{GetType().Name} запущен.");
            return Task.CompletedTask;
        }

        private async Task StartConsume(CancellationToken cancellationToken)
        {
            using var consumer = new ConsumerBuilder<K, M>(_consumerConfig).Build();
            consumer.Subscribe(_subscribeSection.Topics);

            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(cancellationToken);
                    //TODO: поправить на Join(,)
                    _logger.LogInformation($"Получили сообщение из топика: {_subscribeSection.Topics.First()}");
                    _logger.LogDebug($"Сообщение '{consumeResult.Message.Value}' at: '{consumeResult.TopicPartitionOffset}'.");

                    var sw = Stopwatch.StartNew();
                    await _handler.Handle(consumeResult.Message, cancellationToken).ConfigureAwait(false);

                    if (_consumerConfig.EnableAutoCommit == null || (bool)!_consumerConfig.EnableAutoCommit) //(!_consumerConfig.EnableAutoCommit)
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
                    _logger.LogError(e, $"Error occured: {e.Error.Reason}");
                }
                catch (OperationCanceledException)
                {
                    // Graceful shutdown
                    break;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, $"Unhandled Exception: {ex.Message}");
                    break;
                }
            }

            try
            {
                consumer.Close();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Ошибка при закрытии consumer");
            }
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_cts != null)
            {
                _cts.Cancel();
            }

            if (_consumerTask != null)
            {
                await Task.WhenAny(_consumerTask, Task.Delay(-1, cancellationToken));
            }

            _logger.LogWarning($"{GetType().Name} остановлен.");
        }
    }
}
