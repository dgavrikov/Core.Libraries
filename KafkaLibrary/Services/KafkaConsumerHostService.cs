using Confluent.Kafka;
using KafkaLibrary.Options;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace KafkaLibrary.Services
{
    public abstract class KafkaConsumerHostService<K, M> : IHostedService, IAsyncDisposable
    {
        private readonly ILogger _logger;
        private readonly IGatewayMessageHandler<K, M> _handler;
        private readonly ConsumerConfig _consumerConfig;
        private readonly KafkaSection.ConsumerSection _consumerSection;
        private readonly IProducer<K, M>? _producerForDeadLetter;

        private Task? _executingTask;
        private CancellationTokenSource? _cts;

        protected KafkaConsumerHostService(
            ILogger logger,
            KafkaSection kafkaSection,
            string consumerName,
            IGatewayMessageHandler<K, M> handler)
        {
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _handler = handler ?? throw new ArgumentNullException(nameof(handler));
            if (kafkaSection == null)
                throw new ArgumentNullException(nameof(kafkaSection));
            if (kafkaSection.Consumers == null)
                throw new ArgumentNullException("kafkaSection.Consumers");

            _consumerSection = (kafkaSection.Consumers?.FirstOrDefault(x => x.Key == consumerName).Value)
                ?? throw new ArgumentNullException($"Не найдена серкция подписки {nameof(consumerName)}");

            _consumerConfig = new ConsumerConfig
            {
                BootstrapServers = kafkaSection.BootstrapServers,
                GroupId = _consumerSection.GroupId,
                AutoOffsetReset = _consumerSection.AutoOffsetReset,
                EnableAutoCommit = _consumerSection.EnableAutoCommit,
                AutoCommitIntervalMs = _consumerSection.AutoCommitIntervalMs
            };

            if (!string.IsNullOrWhiteSpace(_consumerSection.DeadLetterTopic))
            {
                var producerConfig = new ProducerConfig
                {
                    BootstrapServers = kafkaSection.BootstrapServers
                };
                _producerForDeadLetter = new ProducerBuilder<K, M>(producerConfig).Build();
            }
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("{Service} начинает запуск.", GetType().Name);

            _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

            _executingTask = Task.Factory.StartNew(
                () => ExecuteAsync(_cts.Token),
                   _cts.Token,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default).Unwrap();

            return Task.CompletedTask;
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("{Service} начинает остановку.", GetType().Name);

            if (_executingTask != null)
            {
                try
                {
                    _cts?.Cancel();
                    await _executingTask.WaitAsync(cancellationToken);
                    _logger.LogInformation("{Service} успешно остановлен.", GetType().Name);
                }
                catch (OperationCanceledException)
                {
                    _logger.LogWarning("{Service} ожидание завершения задачи прервано из-за отмены токена.", GetType().Name);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "{Service} ошибка при остановке сервиса.", GetType().Name);
                }
            }

            await DisposeAsync();
        }

        protected async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            using var consumer = new ConsumerBuilder<K, M>(_consumerConfig).Build();
            consumer.Subscribe(_consumerSection.Topics);

            var topicsJoined = string.Join(", ", _consumerSection.Topics);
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

                        bool processed = await TryProcessWithRetriesAsync(consumeResult.Message, stoppingToken);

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
                                GetType().Name, consumeResult.Topic, consumeResult.Offset, _consumerSection.RetryCount);
                        }
                    }
                    catch (ConsumeException e)
                    {
                        _logger.LogError(e, "{Service} ошибка при получении сообщения: {ErrorReason}", GetType().Name, e.Error.Reason);
                    }
                    catch (OperationCanceledException)
                    {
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

        private async Task<bool> TryProcessWithRetriesAsync(Message<K, M> message, CancellationToken cancellationToken)
        {
            int attempt = 0;

            while (attempt <= _consumerSection.RetryCount && !cancellationToken.IsCancellationRequested)
            {
                try
                {
                    attempt++;

                    _logger.LogDebug("{Service} попытка обработки сообщения, попытка {Attempt}.", GetType().Name, attempt);

                    await _handler.HandleAsync(message, cancellationToken).ConfigureAwait(false);

                    return true; // успешно обработано
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "{Service} ошибка при обработке сообщения, попытка {Attempt}.", GetType().Name, attempt);

                    if (attempt > _consumerSection.RetryCount)
                    {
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

                                var deliveryResult = await _producerForDeadLetter.ProduceAsync(
                                    _consumerSection.DeadLetterTopic!,
                                    deadLetterMessage,
                                    cancellationToken);

                                _logger.LogWarning("{Service} сообщение отправлено в DeadLetterTopic {DeadLetterTopic} с оффсетом {Offset}.",
                                    GetType().Name, _consumerSection.DeadLetterTopic, deliveryResult.Offset);
                            }
                            catch (Exception dlEx)
                            {
                                _logger.LogError(dlEx, "{Service} ошибка при отправке сообщения в DeadLetterTopic {DeadLetterTopic}.",
                                    GetType().Name, _consumerSection.DeadLetterTopic);
                            }
                        }
                        else
                        {
                            _logger.LogError("{Service} сообщение не обработано, DeadLetterTopic не задан, повторов больше не будет.",
                                GetType().Name);
                        }

                        return false;
                    }

                    if (string.IsNullOrWhiteSpace(_consumerSection.DeadLetterTopic))
                    {
                        try
                        {
                            await Task.Delay(_consumerSection.RetryTimeOut, cancellationToken);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                    else
                    {
                        break;
                    }
                }
            }

            return false;
        }

        public async ValueTask DisposeAsync()
        {
            _cts?.Dispose();

            if (_producerForDeadLetter != null)
            {
                try
                {
                    // Оборачиваем синхронный вызов в задачу и ждем его завершения асинхронно
                    await Task.Run(() =>
                    {
                        _producerForDeadLetter.Flush(TimeSpan.FromSeconds(_consumerSection.KafkaFlushTimeoutSecond));
                    });
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "{Service} ошибка при Flush продюсера DeadLetterTopic.", GetType().Name);
                }

                _producerForDeadLetter.Dispose();
            }

            GC.SuppressFinalize(this);
        }
    }
}
