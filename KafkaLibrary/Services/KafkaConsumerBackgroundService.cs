using Confluent.Kafka;
using KafkaLibrary.Options;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace KafkaLibrary.Services
{
    public abstract class KafkaConsumerBackgroundService<K, M> : BackgroundService
    {
        private readonly ILogger _logger;
        private readonly IGatewayMessageHandler<K, M> _handler;
        private readonly ConsumerConfig _consumerConfig;
        private readonly KafkaSubscribeSection _subscribeSection;

        protected KafkaConsumerBackgroundService(
            ILogger logger,
            KafkaSubscribeSection subscribeSection,
            IGatewayMessageHandler<K, M> handler)
        {
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _handler = handler ?? throw new ArgumentNullException(nameof(handler));
            _subscribeSection = subscribeSection ?? throw new ArgumentNullException(nameof(subscribeSection));

            _consumerConfig = new ConsumerConfig
            {
                BootstrapServers = _subscribeSection.BootstrapServers,
                GroupId = _subscribeSection.GroupId,
                AutoOffsetReset = _subscribeSection.AutoOffsetReset,
                EnableAutoCommit = _subscribeSection.EnableAutoCommit,
                AutoCommitIntervalMs = _subscribeSection.AutoCommitIntervalMs
            };
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var consumer = new ConsumerBuilder<K, M>(_consumerConfig).Build();
            consumer.Subscribe(_subscribeSection.Topics);

            var topicsJoined = string.Join(", ", _subscribeSection.Topics);
            _logger.LogInformation("{Service} запущен и подписан на топики: {Topics}.", GetType().Name, topicsJoined);

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var consumeResult = consumer.Consume(stoppingToken);
                        if (consumeResult == null)
                            continue;

                        _logger.LogInformation(
                            "{Service} получено сообщение из топика {Topic} с оффсетом {Offset}.",
                            GetType().Name,
                            consumeResult.Topic,
                            consumeResult.Offset);

                        _logger.LogDebug(
                            "{Service} сообщение ключ: {Key}, значение: {Value}, partition: {Partition}, offset: {Offset}",
                            GetType().Name,
                            consumeResult.Message.Key,
                            consumeResult.Message.Value,
                            consumeResult.Partition,
                            consumeResult.Offset);

                        var sw = Stopwatch.StartNew();

                        await _handler.Handle(consumeResult.Message, stoppingToken).ConfigureAwait(false);

                        sw.Stop();
                        _logger.LogInformation(
                            "{Service} обработка сообщения из топика {Topic} заняла {ElapsedMilliseconds} мс.",
                            GetType().Name,
                            consumeResult.Topic,
                            sw.ElapsedMilliseconds);

                        if (_consumerConfig.EnableAutoCommit == false)
                        {
                            try
                            {
                                consumer.Commit(consumeResult);
                                _logger.LogDebug("{Service} коммит оффсета {Offset} выполнен успешно.", GetType().Name, consumeResult.Offset);
                            }
                            catch (KafkaException e)
                            {
                                _logger.LogError(e, "{Service} ошибка при коммите оффсета {Offset}: {ErrorReason}", GetType().Name, consumeResult.Offset, e.Error.Reason);
                            }
                        }
                    }
                    catch (ConsumeException e)
                    {
                        _logger.LogError(e, "{Service} ошибка при получении сообщения: {ErrorReason}", GetType().Name, e.Error.Reason);
                    }
                    catch (OperationCanceledException)
                    {
                        // Ожидаем корректного завершения
                        break;
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "{Service} необработанное исключение при обработке сообщения.", GetType().Name);
                        break;
                    }
                }
            }
            finally
            {
                try
                {
                    consumer.Close();
                    _logger.LogInformation("{Service} Kafka consumer корректно закрыт.", GetType().Name);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "{Service} ошибка при закрытии consumer.", GetType().Name);
                }
            }
        }
    }
}
