using Confluent.Kafka;
using KafkaLibrary.Options;
using Microsoft.Extensions.Logging;
namespace KafkaLibrary.Services
{
    public abstract class KafkaProducerClientBase<K, V>: IKafkaProducerClient<K, V>, IAsyncDisposable
    {
        private readonly IProducer<K, V> _producer;
        private readonly ILogger _logger;
        protected KafkaProducerClientBase(KafkaSection kafkaSection, ILogger logger) 
        { 
            if(kafkaSection?.Producer == null)
                throw new ArgumentNullException(nameof(kafkaSection));
           
            var producerConfig = new ProducerConfig
            {
                BootstrapServers = kafkaSection.BootstrapServers,
                MessageSendMaxRetries = kafkaSection.Producer.MessageSendMaxRetries,
                Acks = kafkaSection.Producer.Acks
            };

            _producer = new ProducerBuilder<K, V>(producerConfig).Build();
            _logger = logger;
        }

        public async ValueTask DisposeAsync()
        {
            if(_producer != null)
            {
                try
                {
                    await Task.Run(() =>
                    {
                        _producer.Flush();
                        _producer.Dispose();
                    });
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "{Service} ошибка при Flush продюсера DeadLetterTopic.", GetType().Name);
                }
               
            }

            GC.SuppressFinalize(this);
        }

        public virtual async Task<DeliveryResult<K,V>> SendMessageAsync(string topic, K recordKey, V messageSend, Headers headers, CancellationToken cancellationToken)
        {
            var message = new Message<K, V>
            {
                Headers = headers,
                Key = recordKey,
                Value = messageSend
            };

            return await _producer.ProduceAsync(topic, message, cancellationToken);
        }

        public virtual async Task<DeliveryResult<K, V>> SendMessageAsync(string topic, V messageSend, Headers headers, CancellationToken cancellationToken)
        {
            var message = new Message<K, V>
            {
                Headers = headers,
                Value = messageSend
            };

            return await _producer.ProduceAsync(topic, message, cancellationToken);
        }
    }
}
