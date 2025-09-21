using Confluent.Kafka;

namespace KafkaLibrary.Services
{
    public interface IKafkaProducerClient<K, V>
    {
        Task<DeliveryResult<K, V>> SendMessageAsync(string topic, K recordKey, V messageSend, Headers headers, CancellationToken cancellationToken);
        Task<DeliveryResult<K, V>> SendMessageAsync(string topic, V messageSend, Headers headers, CancellationToken cancellationToken);
    }
}
