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
        private readonly IProducer<K, M>? _producerForDeadLetter;

        protected KafkaConsumerHostService(ILogger logger, KafkaSubscribeSection subscribeSection, IGatewayMessageHandler<K, M> handler)
        {
            _logger = logger;
            _handler = handler;
            _subscribeSection = subscribeSection;
            _consumerConfig = new ConsumerConfig()
            {
                BootstrapServers = subscribeSection.BootstrapServers,
                GroupId = subscribeSection.GroupId,
                AutoOffsetReset = subscribeSection.AutoOffsetReset,
                EnableAutoCommit = subscribeSection.EnableAutoCommit,
                AutoCommitIntervalMs = subscribeSection.AutoCommitIntervalMs
            };

            // Если DeadLetterTopic указан, создаём продюсера для отправки туда сообщений
            if (!string.IsNullOrWhiteSpace(_subscribeSection.DeadLetterTopic))
            {
                var producerConfig = new ProducerConfig
                {
                    BootstrapServers = _subscribeSection.BootstrapServers
                };
                _producerForDeadLetter = new ProducerBuilder<K, M>(producerConfig).Build();
            }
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

            var topicsJoined = string.Join(", ", _subscribeSection.Topics);
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = consumer.Consume(cancellationToken);
                    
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
                    bool processed = await TryProcessWithRetriesAsync(consumeResult.Message, cancellationToken);
                    sw.Stop();

                    if (processed)
                    {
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
                    else
                    {
                        _logger.LogError("{Service} сообщение из топика {Topic} с оффсетом {Offset} не обработано после {RetryCount} попыток.",
                            GetType().Name, consumeResult.Topic, consumeResult.Offset, _subscribeSection.RetryCount);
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

            try
            {
                consumer.Close();
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Ошибка при закрытии consumer");
            }
        }

        private async Task<bool> TryProcessWithRetriesAsync(Message<K, M> message, CancellationToken cancellationToken)
        {
            int attempt = 0;

            while (attempt <= _subscribeSection.RetryCount && !cancellationToken.IsCancellationRequested)
            {
                try
                {
                    attempt++;

                    _logger.LogDebug("{Service} попытка обработки сообщения, попытка {Attempt}.", GetType().Name, attempt);

                    await _handler.Handle(message, cancellationToken).ConfigureAwait(false);

                    return true; // успешно обработано
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "{Service} ошибка при обработке сообщения, попытка {Attempt}.", GetType().Name, attempt);

                    if (attempt > _subscribeSection.RetryCount)
                    {
                        // Все попытки исчерпаны
                        if (_producerForDeadLetter != null)
                        {
                            try
                            {
                                var deadLetterMessage = new Message<K, M>
                                {
                                    Key = message.Key,
                                    Value = message.Value,
                                    Headers = message.Headers
                                };

                                // Отправляем в DeadLetterTopic
                                var deliveryResult = await _producerForDeadLetter.ProduceAsync(
                                    _subscribeSection.DeadLetterTopic!,
                                    deadLetterMessage,
                                    cancellationToken);

                                _logger.LogWarning("{Service} сообщение отправлено в DeadLetterTopic {DeadLetterTopic} с оффсетом {Offset}.",
                                    GetType().Name, _subscribeSection.DeadLetterTopic, deliveryResult.Offset);
                            }
                            catch (Exception dlEx)
                            {
                                _logger.LogError(dlEx, "{Service} ошибка при отправке сообщения в DeadLetterTopic {DeadLetterTopic}.",
                                    GetType().Name, _subscribeSection.DeadLetterTopic);
                            }
                        }
                        else
                        {
                            _logger.LogError("{Service} сообщение не обработано, DeadLetterTopic не задан, повторов больше не будет.",
                                GetType().Name);
                        }

                        return false;
                    }

                    // Если DeadLetterTopic не задан, ждём RetryTimeOut перед следующей попыткой
                    if (string.IsNullOrWhiteSpace(_subscribeSection.DeadLetterTopic))
                    {
                        try
                        {
                            await Task.Delay(_subscribeSection.RetryTimeOut, cancellationToken);
                        }
                        catch (OperationCanceledException)
                        {
                            // Отмена задержки — прерываем попытки
                            break;
                        }
                    }
                    else
                    {
                        // Если DeadLetterTopic задан, сразу прекращаем попытки, т.к. отправим туда
                        break;
                    }
                }
            }

            return false;
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {

            _cts?.Cancel();
            
            if (_consumerTask != null)
            {
                await Task.WhenAny(_consumerTask, Task.Delay(-1, cancellationToken));
            }

            _logger.LogWarning($"{GetType().Name} остановлен.");
        }
    }
}